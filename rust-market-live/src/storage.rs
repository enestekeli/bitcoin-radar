//! Cold-path byte-preserving V2 archive packing. Never delete the source.
use super::{Result,ARCHIVE_LIMIT,normalize::Source};
use parquet::{basic::{Compression,ZstdLevel},data_type::{ByteArray,ByteArrayType,Int64Type},
    file::{properties::WriterProperties,writer::SerializedFileWriter,reader::{FileReader,SerializedFileReader}},
    record::RowAccessor,schema::parser::parse_message_type};
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use std::{fs::{self,File,OpenOptions},io::{BufRead,BufReader,BufWriter,Read,Write},path::Path,sync::Arc};
const LINE_LIMIT:u64=8*1024*1024+1;
const GROUP_BYTES:usize=8*1024*1024;
const GROUP_ROWS:usize=2048;
const PACK_LIMIT:u64=2*ARCHIVE_LIMIT;
const SCHEMA:&str="message raw_archive { REQUIRED INT64 seq; REQUIRED INT64 session; REQUIRED INT64 receipt_wall_ms; REQUIRED INT64 receipt_mono_ns; REQUIRED BINARY kind (UTF8); REQUIRED BINARY raw_line; }";
fn u(v:&Value,k:&str)->Result<u64>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("invalid archive {k}").into())}
fn s<'a>(v:&'a Value,k:&str)->Result<&'a str>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("invalid archive {k}").into())}
#[derive(Debug)]
pub(super) struct Row{ints:[i64;4],kind:String,line:Vec<u8>}
#[derive(Default,Clone)]
pub(super) struct State{seq:u64,sid:u64,active:bool,ended:bool,mono:u64,bytes:u64,source:Value}
impl State{
    pub(super) fn parse(&mut self,line:Vec<u8>)->Result<Row>{
        if self.ended||line.len() as u64>LINE_LIMIT||!line.ends_with(b"\n"){return Err("invalid archive line/terminal".into());}
        self.bytes=self.bytes.checked_add(line.len() as u64).ok_or("archive size overflow")?;
        if self.bytes>ARCHIVE_LIMIT{return Err("archive exceeds byte cap".into());}
        let v:Value=serde_json::from_slice(&line)?;
        if v.as_object().is_none_or(|x|x.len()!=7)||u(&v,"version")?!=2||u(&v,"seq")?!=self.seq{return Err("archive sequence/schema mismatch".into());}
        let sid=u(&v,"session")?;let wall=u(&v,"receipt_wall_ms")?;let mono=u(&v,"receipt_mono_ns")?;
        let kind=s(&v,"kind")?;let raw=s(&v,"raw")?;
        if mono<self.mono{return Err("archive monotonic regression".into());}self.mono=mono;
        match kind{
            "run_begin" if self.seq==0&&sid==0=>{
                self.source=serde_json::from_str(raw)?;Source::parse(&self.source)?;
                if self.source.as_object().is_none_or(|m|m.len()!=4)||!(1..=3600).contains(&u(&self.source,"requested_seconds")?){return Err("invalid run metadata".into());}
            }
            "session_begin" if self.seq>0&&!self.active&&sid==self.sid+1&&raw.is_empty()=>{self.sid=sid;self.active=true;}
            "session_end"|"session_error" if self.active&&sid==self.sid=>{
                if raw!=if kind=="session_end"{"time limit"}else{"interrupted"}{return Err("invalid session terminal reason".into());}
                self.active=false;
            }
            "run_end" if self.seq>0&&!self.active&&sid==0=>{
                let summary:Value=serde_json::from_str(raw)?;
                if u(&summary,"sessions")?!=self.sid{return Err("archive summary session mismatch".into());}
                self.ended=true;
            }
            "event"|"snapshot"|"oi"|"oi_error"|"option_catalog"|"option_chain" if self.active&&sid==self.sid=>{}
            _=>return Err("invalid archive lifecycle".into()),
        }
        let ints=[i64::try_from(self.seq)?,i64::try_from(sid)?,i64::try_from(wall)?,i64::try_from(mono)?];
        self.seq+=1;Ok(Row{ints,kind:kind.to_owned(),line})
    }
    pub(super) fn prefix_report(&self)->Value{
        json!({"valid_records":self.seq,"valid_bytes":self.bytes,"has_run_end":self.ended,
            "open_session":if self.active{Some(self.sid)}else{None},"last_mono_ns":self.mono,"source":self.source})
    }
}
fn flush_group(writer:&mut SerializedFileWriter<File>,rows:&[Row])->Result<()>{
    if rows.is_empty(){return Ok(());}
    let mut rg=writer.next_row_group()?;
    for i in 0..6{
        let mut c=rg.next_column()?.ok_or("missing parquet column")?;
        if i<4{
            let values:Vec<i64>=rows.iter().map(|r|r.ints[i]).collect();
            c.typed::<Int64Type>().write_batch(&values,None,None)?;
        }else{
            let values:Vec<ByteArray>=rows.iter().map(|r|ByteArray::from(if i==4{r.kind.as_bytes().to_vec()}else{r.line.clone()})).collect();
            c.typed::<ByteArrayType>().write_batch(&values,None,None)?;
        }
        c.close()?;
    }
    if rg.next_column()?.is_some(){return Err("unexpected parquet column".into());}rg.close()?;Ok(())
}
fn digest(hash:Sha256)->String{format!("{:x}",hash.finalize())}
fn scan(path:&Path,mut output:Option<&mut dyn Write>)->Result<Value>{
    let file=File::open(path)?;
    if file.metadata()?.len()>PACK_LIMIT{return Err("packed file exceeds cap".into());}
    let reader=SerializedFileReader::new(file)?;
    let expected=parse_message_type(SCHEMA)?;
    let meta=reader.metadata();
    if meta.file_metadata().schema_descr().root_schema()!=&expected{return Err("packed schema mismatch".into());}
    let mut state=State::default();let mut hash=Sha256::new();
    for i in 0..reader.num_row_groups(){
        let group=reader.get_row_group(i)?;
        let m=group.metadata();
        if m.num_rows()<=0||m.num_rows() as usize>GROUP_ROWS||m.total_byte_size()<0||m.total_byte_size() as u64>64*1024*1024{return Err("packed row group bounds".into());}
        for c in m.columns(){
            if !matches!(c.compression(),Compression::ZSTD(_)){return Err("unexpected packed codec".into());}
        }
        for item in group.get_row_iter(None)?{
            let row=item?;
            let bytes=row.get_bytes(5)?.data();
            if bytes.len() as u64>LINE_LIMIT{return Err("packed raw line too large".into());}
            let r=state.parse(bytes.to_vec())?;
            for j in 0..4{if row.get_long(j)?!=r.ints[j]{return Err("packed index differs from raw line".into());}}
            if row.get_string(4)?!=&r.kind{return Err("packed kind differs from raw line".into());}
            hash.update(&r.line);
            if let Some(out)=output.as_deref_mut(){out.write_all(&r.line)?;}
        }
    }
    if !state.ended||meta.file_metadata().num_rows()!=i64::try_from(state.seq)?{return Err("packed archive incomplete".into());}
    Ok(json!({"rows":state.seq,"input_bytes":state.bytes,"sha256":digest(hash),"source":state.source}))
}
fn manifest(dir:&Path)->Result<Value>{
    let mut data=Vec::new();File::open(dir.join("manifest.json"))?.take(65537).read_to_end(&mut data)?;
    if data.len()>65536{return Err("manifest exceeds cap".into());}
    let v:Value=serde_json::from_slice(&data)?;
    if u(&v,"version")?!=1||s(&v,"codec")?!="parquet-zstd"||s(&v,"file")?!="raw.parquet"{return Err("invalid packed manifest".into());}Ok(v)
}
fn verified(dir:&Path,out:Option<&mut dyn Write>)->Result<Value>{
    let m=manifest(dir)?;
    let file=dir.join("raw.parquet");
    if fs::metadata(&file)?.len()!=u(&m,"packed_bytes")?{return Err("packed file length mismatch".into());}
    let got=scan(&file,out)?;
    if got!=m["original"]{return Err("packed original digest/count mismatch".into());}
    Ok(m)
}
pub(super) fn pack(input:&Path,dir:&Path)->Result<()>{
    let mut reader=BufReader::new(File::open(input)?);
    // New private directory; publish the manifest last. Incomplete dirs are
    // never considered committed, and are left for inspection.
    fs::create_dir(dir)?;
    let path=dir.join("raw.parquet");
    let file=OpenOptions::new().create_new(true).write(true).open(&path)?;
    let schema=Arc::new(parse_message_type(SCHEMA)?);
    let props=Arc::new(WriterProperties::builder().set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_dictionary_enabled(false).build());
    let mut writer=SerializedFileWriter::new(file,schema,props)?;
    let mut state=State::default();let mut hash=Sha256::new();
    let mut rows=Vec::new();let mut group_bytes=0usize;
    loop{
        let mut line=Vec::new();let n=reader.by_ref().take(LINE_LIMIT+1).read_until(b'\n',&mut line)?;
        if n==0{break;}
        let r=state.parse(line)?;hash.update(&r.line);
        if !rows.is_empty()&&(rows.len()>=GROUP_ROWS||group_bytes+n>GROUP_BYTES){
            flush_group(&mut writer,&rows)?;rows.clear();group_bytes=0;
        }
        group_bytes+=n;rows.push(r);
    }
    if !state.ended{return Err("missing raw run_end".into());}
    flush_group(&mut writer,&rows)?;writer.close()?;
    OpenOptions::new().write(true).open(&path)?.sync_all()?;
    let original=json!({"rows":state.seq,"input_bytes":state.bytes,"sha256":digest(hash),"source":state.source});
    if scan(&path,None)?!=original{return Err("roundtrip verification failed".into());}
    let packed=fs::metadata(&path)?.len();
    let m=json!({"version":1,"codec":"parquet-zstd","file":"raw.parquet","zstd_level":3,"packed_bytes":packed,
        "original":original,"scope":"byte-preserving raw archive; not accepted-event or market quality proof"});
    let temp=dir.join("manifest.json.tmp");let mut f=OpenOptions::new().create_new(true).write(true).open(&temp)?;
    serde_json::to_writer_pretty(&mut f,&m)?;f.write_all(b"\n")?;f.sync_all()?;drop(f);
    fs::rename(temp,dir.join("manifest.json"))?;
    println!("{}",serde_json::to_string_pretty(&m)?);Ok(())
}
pub(super) fn verify(dir:&Path)->Result<()>{
    let m=verified(dir,None)?;println!("{}",serde_json::to_string_pretty(&m)?);Ok(())
}
pub(super) fn unpack(dir:&Path,output:&Path)->Result<()>{
    // Validate before creating the destination, and validate again while
    // restoring. On error after creation retain the partial output.
    verified(dir,None)?;
    let mut out=BufWriter::new(OpenOptions::new().create_new(true).write(true).open(output)?);
    verified(dir,Some(&mut out))?;out.flush()?;out.get_ref().sync_all()?;Ok(())
}

#[cfg(test)]
mod tests{
    use super::*;
    fn temp()->std::path::PathBuf{
        let p=std::env::temp_dir().join(format!("radar-pack-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        fs::create_dir(&p).unwrap();p
    }
    fn fixture(path:&Path,complete:bool){
        let mut f=File::create(path).unwrap();
        let begin=json!({"venue":"binance","market":"spot","symbol":"BTCUSDT","requested_seconds":60}).to_string();
        let end=json!({"sessions":1,"interruptions":0,"depth":0,"trade":0,"old":0}).to_string();
        let mut records=vec![(0,"run_begin",begin),(1,"session_begin","".into())];
        for _ in 0..2050{records.push((1,"event",r#"{"price":"0.123456789123456789","bad":"\u20ac"}"#.into()));}
        records.push((1,"session_end","time limit".into()));
        if complete{records.push((0,"run_end",end));}
        for(i,(sid,k,raw))in records.into_iter().enumerate(){
            let v=json!({"version":2,"seq":i,"session":sid,"receipt_wall_ms":1000+i,"receipt_mono_ns":i*1000,"kind":k,"raw":raw});
            // Preserve whitespace and CRLF too.
            write!(f,"  {}  \r\n",v).unwrap();
        }
    }
    #[test]fn byte_exact_roundtrip_multiple_groups(){
        let d=temp();let src=d.join("raw.jsonl");let packdir=d.join("packed");let restored=d.join("restored.jsonl");
        fixture(&src,true);pack(&src,&packdir).unwrap();verify(&packdir).unwrap();unpack(&packdir,&restored).unwrap();
        assert_eq!(fs::read(&src).unwrap(),fs::read(&restored).unwrap());
        assert!(pack(&src,&packdir).is_err());assert!(unpack(&packdir,&restored).is_err());
        fs::remove_dir_all(d).unwrap();
    }
    #[test]fn incomplete_source_never_commits(){
        let d=temp();let src=d.join("raw.jsonl");let packdir=d.join("packed");
        fixture(&src,false);assert!(pack(&src,&packdir).is_err());assert!(!packdir.join("manifest.json").exists());assert!(verify(&packdir).is_err());
        fs::remove_dir_all(d).unwrap();
    }
    #[test]fn manifest_tamper_fails_before_restore(){
        let d=temp();let src=d.join("raw.jsonl");let packdir=d.join("packed");let restored=d.join("restored.jsonl");
        fixture(&src,true);pack(&src,&packdir).unwrap();
        let mut m=manifest(&packdir).unwrap();m["original"]["sha256"]=json!("bad");
        fs::write(packdir.join("manifest.json"),serde_json::to_vec(&m).unwrap()).unwrap();
        assert!(unpack(&packdir,&restored).is_err());assert!(!restored.exists());fs::remove_dir_all(d).unwrap();
    }
}
