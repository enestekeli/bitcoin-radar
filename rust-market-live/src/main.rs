//! Opt-in bounded multi-venue public market capture. No keys or orders.
#![forbid(unsafe_code)]
mod okx;
mod bybit;
mod coinbase;
mod kraken;
mod futures_binance;
mod futures_okx;
mod hyperliquid;
mod deribit;
mod supervisor;
mod normalize;
mod data_quality;
mod cross_venue;
mod instrument_meta;
mod fx;
mod storage;
mod telemetry;
mod live_quality;
mod rotation;
mod health;
mod stress;
mod clock_probe;
mod provenance;
use futures_util::{SinkExt, StreamExt};
use radar_market_core::{flow::{Trade, TradeApply, TradeFlow}, quality::TimedBook, Apply};
use serde::Deserialize;
use serde_json::json;
use std::{fs::OpenOptions, io::{BufWriter, Write}, path::Path, sync::{mpsc, Arc, atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering}}, thread, time::{Duration, Instant, SystemTime, UNIX_EPOCH}};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
const WS: &str = "wss://data-stream.binance.vision/stream?streams=btcusdt@depth@100ms/btcusdt@aggTrade";
const SNAP: &str = "https://data-api.binance.vision/api/v3/depth?symbol=BTCUSDT&limit=5000";
const MAX_FRAME: usize = 1024 * 1024;
const MAX_SNAPSHOT: usize = 4 * 1024 * 1024;
const MAX_BUFFER: usize = 2000;
const MAX_BUFFER_BYTES: usize = 16 * 1024 * 1024;
const ARCHIVE_LIMIT: u64 = 512 * 1024 * 1024;
const QUEUE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct Snapshot {
    #[serde(rename = "lastUpdateId")]
    id: u64,
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
}

#[derive(Debug, Deserialize)]
struct Envelope { stream: String, data: Event }

#[derive(Debug, Deserialize)]
#[serde(tag = "e")]
enum Event {
    #[serde(rename = "depthUpdate")]
    Depth {
        #[serde(rename = "s")] symbol: String,
        #[serde(rename = "U")] first: u64,
        #[serde(rename = "u")] last: u64,
        #[serde(rename = "E")] event_ms: u64,
        #[serde(rename = "b")] bids: Vec<[String; 2]>,
        #[serde(rename = "a")] asks: Vec<[String; 2]>,
    },
    #[serde(rename = "aggTrade")]
    Trade {
        #[serde(rename = "s")] symbol: String,
        #[serde(rename = "a")] id: u64,
        #[serde(rename = "E")] event_ms: u64,
        #[serde(rename = "T")] trade_ms: u64,
        #[serde(rename = "p")] price: String,
        #[serde(rename = "q")] qty: String,
        #[serde(rename = "m")] maker: bool,
    },
}

fn decode(raw: &str) -> Result<Event> {
    if raw.len() > MAX_FRAME { return Err("frame too large".into()); }
    let envelope: Envelope = serde_json::from_str(raw)?;
    match (&envelope.stream[..], &envelope.data) {
        ("btcusdt@depth@100ms", Event::Depth { symbol, .. })
        | ("btcusdt@aggTrade", Event::Trade { symbol, .. }) if symbol == "BTCUSDT" => Ok(envelope.data),
        _ => Err("unexpected stream or symbol".into()),
    }
}

fn wall_ms() -> Result<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis().try_into()?)
}
fn mono_ns(start: Instant) -> u64 {
    start.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}
fn rows(v: &[[String; 2]]) -> Vec<(&str, &str)> {
    v.iter().map(|r| (r[0].as_str(), r[1].as_str())).collect()
}

// Same acquire/release semantics as fetch_update, without its deprecated alias.
// A concurrent consumer may release bytes between load and CAS.
fn reserve_bytes(counter:&AtomicUsize,amount:usize,limit:usize)->Option<usize>{
    let mut previous=counter.load(Ordering::Acquire);
    loop{
        let next=previous.checked_add(amount).filter(|&v|v<=limit)?;
        match counter.compare_exchange_weak(previous,next,Ordering::AcqRel,Ordering::Acquire){
            Ok(_)=>return Some(previous),
            Err(actual)=>previous=actual,
        }
    }
}

struct Queued { line:String, enqueued:Instant, receipt_ns:u64 }
struct Archive {
    tx: mpsc::SyncSender<Queued>,
    telemetry: Arc<telemetry::Telemetry>,
    failed: Arc<AtomicBool>,
    next_seq: AtomicU64,
    queued_bytes: Arc<AtomicUsize>,
}
impl Archive {
    #[cfg(test)]
    fn open(path: &Path) -> Result<(Self, thread::JoinHandle<std::io::Result<u64>>)> {
        Self::open_inner(path,None,None)
    }
    fn open_inner(path: &Path,quality:Option<live_quality::Sink>,origin:Option<Instant>) -> Result<(Self, thread::JoinHandle<std::io::Result<u64>>)> {
        let file = OpenOptions::new().create_new(true).write(true).open(path)?;
        // Queue count and per-record size are bounded; never wait for disk.
        let (tx, rx) = mpsc::sync_channel::<Queued>(64);
        let telemetry=Arc::new(telemetry::Telemetry::new());
        let stats=telemetry.clone();
        let failed = Arc::new(AtomicBool::new(false));
        let flag = failed.clone();
        let queued_bytes = Arc::new(AtomicUsize::new(0));
        let queued = queued_bytes.clone();
        let writer = thread::spawn(move || {
            let result = (|| {
                let mut out = BufWriter::new(file);
                let mut written = 0u64;
                let mut checkpoint=Instant::now();
                let mut records=0u64;
                loop {
                    match rx.recv_timeout(Duration::from_secs(1).saturating_sub(checkpoint.elapsed())) {
                        Ok(item)=>{
                            stats.queue_wait.add(item.enqueued.elapsed());
                            let line=item.line;
                            let size=line.len() as u64+1;
                            if size>ARCHIVE_LIMIT-written{return Err(std::io::Error::other("archive byte limit reached"));}
                            let began=Instant::now();
                            out.write_all(line.as_bytes())?;out.write_all(b"\n")?;
                            stats.buffer_write.add(began.elapsed());
                            if let Some(start)=origin{stats.receipt_to_raw.add(start.elapsed().saturating_sub(Duration::from_nanos(item.receipt_ns)));}
                            written+=size;records+=1;
                            stats.written.store(records,Ordering::Release);
                            stats.written_bytes.store(written,Ordering::Release);
                            queued.fetch_sub(line.len(),Ordering::AcqRel);
                            if let Some(sink)=&quality{sink.offer(line);}
                        }
                        Err(mpsc::RecvTimeoutError::Timeout)=>{}
                        Err(mpsc::RecvTimeoutError::Disconnected)=>break,
                    }
                    if checkpoint.elapsed()>=Duration::from_secs(1){
                        if records>stats.synced.load(Ordering::Acquire){
                            let began=Instant::now();out.flush()?;out.get_ref().sync_all()?;
                            stats.sync.add(began.elapsed());stats.synced.store(records,Ordering::Release);
                        }
                        checkpoint=Instant::now();
                    }
                }
                let began=Instant::now();
                out.flush()?;out.get_ref().sync_all()?;
                stats.sync.add(began.elapsed());stats.synced.store(records,Ordering::Release);
                Ok(written)
            })();
            if result.is_err() { stats.writer_errors.fetch_add(1,Ordering::Relaxed); flag.store(true, Ordering::Release); }
            result
        });
        Ok((Self { tx, failed, next_seq: AtomicU64::new(0), queued_bytes, telemetry }, writer))
    }

    fn record(&self, kind: &str, session: u64, wall: u64, mono: u64, raw: &str) -> Result<()> {
        self.telemetry.attempted.fetch_add(1,Ordering::Relaxed);
        let mut attempt=self.telemetry.attempt();
        if self.failed.load(Ordering::Acquire) { return Err("archive writer failed".into()); }
        // Single collector producer; sequence only advances after successful enqueue.
        let seq = self.next_seq.load(Ordering::Relaxed);
        let line = serde_json::to_string(&json!({"version":2,"seq":seq,"kind":kind,"session":session,
            "receipt_wall_ms":wall,"receipt_mono_ns":mono,"raw":raw}))?;
        // Escaping can expand the original payload. Cap serialized records too.
        if line.len() > 8 * 1024 * 1024 { return Err("archive record too large".into()); }
        let len = line.len();
        let previous=reserve_bytes(&self.queued_bytes,len,QUEUE_BYTES)
            .ok_or("archive queue byte limit reached")?;
        self.telemetry.peak_bytes.fetch_max((previous+len) as u64,Ordering::Relaxed);
        if self.tx.try_send(Queued{line,enqueued:Instant::now(),receipt_ns:mono}).is_err() {
            self.queued_bytes.fetch_sub(len,Ordering::AcqRel);
            return Err("archive queue full or disconnected".into());
        }
        self.next_seq.store(seq + 1, Ordering::Relaxed);
        self.telemetry.enqueued.fetch_add(1,Ordering::Relaxed);
        attempt.success=true;
        Ok(())
    }
}

#[derive(Default, Debug)]
struct Counts {
    depth: u64, trade: u64, old: u64, sessions: u64, interruptions: u64,
    mark: u64, liquidation: u64, oi: u64, oi_errors: u64, option_catalog: u64, option_chain: u64, option_rows: u64, funding: u64, index: u64,
}

async fn snapshot(client: &reqwest::Client) -> Result<String> {
    let mut response = client.get(SNAP).send().await?.error_for_status()?;
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if chunk.len() > MAX_SNAPSHOT - bytes.len() { return Err("snapshot too large".into()); }
        bytes.extend_from_slice(&chunk);
    }
    Ok(String::from_utf8(bytes)?)
}

fn apply_depth(book: &mut TimedBook, event: Event, mono: u64, counts: &mut Counts) -> Result<()> {
    if let Event::Depth { symbol, first, last, event_ms: _, bids, asks } = event {
        match book.apply(&symbol, first, last, &rows(&bids), &rows(&asks), mono)
            .map_err(|e| format!("book rejected: {e:?}"))? {
            Apply::Accepted => counts.depth += 1,
            Apply::Old => counts.old += 1,
        }
        Ok(())
    } else { Err("not depth".into()) }
}

async fn binance_session(client: &reqwest::Client, archive: &Archive, start: Instant,
    session_id: u64, counts: &mut Counts) -> Result<()> {
    let (mut ws, _) = timeout(Duration::from_secs(10), connect_async(WS)).await??;
    let mut request = Box::pin(timeout(Duration::from_secs(15), snapshot(client)));
    let mut book = TimedBook::new(20_000);
    let mut flow = TradeFlow::new(100_000);
    let mut pending: Vec<(Event, u64)> = Vec::new();
    let mut pending_bytes = 0usize;
    let mut loaded = false;
    let mut last_wall = None;
    let mut report = Instant::now();
    loop {
        tokio::select! {
            response = &mut request, if !loaded => {
                let raw = response??;
                archive.record("snapshot",session_id,wall_ms()?,mono_ns(start),&raw)?;
                let snap: Snapshot = serde_json::from_str(&raw)?;
                book.snapshot(snap.id,&rows(&snap.bids),&rows(&snap.asks))
                    .map_err(|e| format!("snapshot rejected: {e:?}"))?;
                for (event, mono) in pending.drain(..) {
                    apply_depth(&mut book,event,mono,counts)?;
                }
                pending_bytes = 0;
                loaded = true;
            }
            message = timeout(Duration::from_secs(5),ws.next()) => {
                let message = message?.ok_or("stream ended")??;
                let mono = mono_ns(start);
                let wall = wall_ms()?;
                if last_wall.is_some_and(|prev| wall < prev) { return Err("wall clock backstep".into()); }
                last_wall = Some(wall);
                match message {
                    Message::Text(raw) => {
                        let _handling=archive.telemetry.handler(start,mono);
                        if raw.len() > MAX_FRAME { return Err("frame too large".into()); }
                        archive.record("event",session_id,wall,mono,raw.as_str())?;
                        let event = decode(raw.as_str())?;
                        match event {
                            Event::Depth { event_ms, .. } => {
                                // Exchange time is captured separately in the raw payload;
                                // this is a coarse clock/skew sanity gate, not network latency.
                                if event_ms > wall.saturating_add(5_000) || wall.saturating_sub(event_ms) > 30_000 {
                                    return Err("depth exchange timestamp out of range".into());
                                }
                                if loaded { apply_depth(&mut book,event,mono,counts)?; }
                                else {
                                    if pending.len() >= MAX_BUFFER || raw.len() > MAX_BUFFER_BYTES-pending_bytes {
                                        return Err("snapshot bootstrap buffer overflow".into());
                                    }
                                    pending_bytes += raw.len();
                                    pending.push((event,mono));
                                }
                            }
                            Event::Trade { symbol,id,event_ms,trade_ms,price,qty,maker } => {
                                if event_ms > wall.saturating_add(5_000) || wall.saturating_sub(event_ms) > 30_000 {
                                    return Err("trade event timestamp out of range".into());
                                }
                                let trade = Trade { symbol:&symbol,kind:"aggTrade",id,exchange_ms:trade_ms,
                                    price:&price,qty:&qty,buyer_is_maker:maker };
                                match flow.apply(trade,wall).map_err(|e| format!("trade rejected: {e:?}"))? {
                                    TradeApply::Accepted => counts.trade += 1,
                                    TradeApply::Old => counts.old += 1,
                                }
                            }
                        }
                        if report.elapsed() >= Duration::from_secs(1) {
                            let b = book.metrics(mono_ns(start),2_000_000_000,20).ok();
                            let f = flow.metrics(wall_ms()?).ok();
                            println!("session={session_id} depth={} trades={} book_fresh={} band_covered={} flow_fresh={}",
                                counts.depth,counts.trade,b.is_some(),b.is_some_and(|m|m.band_covered),f.is_some());
                            report = Instant::now();
                        }
                    }
                    Message::Ping(_) => { timeout(Duration::from_secs(2),ws.flush()).await??; }
                    Message::Pong(_) => {}
                    Message::Close(_) => return Err("peer closed".into()),
                    _ => return Err("unexpected websocket frame".into()),
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().ok_or("usage: radar-market-live NEW.jsonl [seconds] [source] OR --multi NEW_DIRECTORY [seconds] [comma-separated sources|all]")?;
    if path == "--clock-probe" {
        let output=args.next().ok_or("missing new clock report")?;
        let rounds=args.next().map(|s|s.parse::<u64>()).transpose()?.unwrap_or(5);
        if args.next().is_some()||!(3..=30).contains(&rounds){return Err("clock rounds must be 3..30".into());}
        return clock_probe::run(Path::new(&output),rounds).await;
    }
    if path == "--stress" || path == "--pipeline-bench" {
        let n=args.next().ok_or("missing event count")?.parse::<u64>()?;
        let output=args.next().ok_or("missing new benchmark output")?;
        if args.next().is_some(){return Err("unexpected benchmark argument".into());}
        return if path=="--stress"{stress::run(n,Path::new(&output))}
            else{stress::pipeline(n,Path::new(&output))};
    }
    if path == "--rotate" {
        let root=args.next().ok_or("missing new rotation root")?;
        let seconds=args.next().ok_or("missing segment seconds")?.parse::<u64>()?;
        let segments=args.next().ok_or("missing segment count")?.parse::<u64>()?;
        let selection=args.next().unwrap_or_else(||"all".into());
        let budget=args.next().map(|s|s.parse::<u64>()).transpose()?.unwrap_or(64);
        if args.next().is_some(){return Err("unexpected rotation argument".into());}
        return rotation::create(Path::new(&root),seconds,segments,&selection,budget).await;
    }
    if path == "--resume" {
        let root=args.next().ok_or("missing rotation root")?;
        let segments=args.next().ok_or("missing additional segment count")?.parse::<u64>()?;
        if args.next().is_some(){return Err("unexpected resume argument".into());}
        return rotation::resume(Path::new(&root),segments).await;
    }
    if path == "--recover-raw" {
        let input=args.next().ok_or("missing stopped raw archive")?;
        let output=args.next().ok_or("missing new recovery directory")?;
        if args.next().is_some(){return Err("unexpected recovery argument".into());}
        return rotation::recover(Path::new(&input),Path::new(&output));
    }
    if path == "--pack-raw" || path == "--unpack-raw" || path == "--verify-packed" {
        let input=args.next().ok_or("missing storage input")?;
        if path == "--verify-packed" {
            if args.next().is_some(){return Err("unexpected storage argument".into());}
            return storage::verify(Path::new(&input));
        }
        let output=args.next().ok_or("missing new storage output")?;
        if args.next().is_some(){return Err("unexpected storage argument".into());}
        return if path == "--pack-raw" {storage::pack(Path::new(&input),Path::new(&output))}
            else {storage::unpack(Path::new(&input),Path::new(&output))};
    }
    if path == "--fx-capture" {
        let output=args.next().ok_or("missing new FX archive")?;
        let rounds=args.next().map(|x|x.parse::<u64>()).transpose()?.unwrap_or(12);
        if args.next().is_some()||!(1..=360).contains(&rounds){return Err("invalid FX rounds".into());}
        return fx::capture(Path::new(&output),rounds).await;
    }
    if path == "--fx-quote" {
        let input=args.next().ok_or("missing FX archive")?;
        let asset=args.next().ok_or("missing USDT or USDC")?;
        let at=args.next().ok_or("missing receipt epoch milliseconds")?.parse::<u64>()?;
        let amount=args.next().ok_or("missing amount")?;
        if args.next().is_some(){return Err("unexpected FX argument".into());}
        return fx::quote(Path::new(&input),&asset,at,&amount);
    }
    if path == "--instrument-meta" {
        let output=args.next().ok_or("missing new metadata file")?;
        if args.next().is_some(){return Err("unexpected metadata argument".into());}
        return instrument_meta::fetch(Path::new(&output)).await;
    }
    if path == "--enrich" {
        let input=args.next().ok_or("missing normalized archive")?;
        let meta=args.next().ok_or("missing metadata snapshot")?;
        let output=args.next().ok_or("missing new enriched output")?;
        if args.next().is_some(){return Err("unexpected enrich argument".into());}
        return instrument_meta::enrich(Path::new(&input),Path::new(&meta),Path::new(&output));
    }
    if path == "--cross-venue" {
        let dir=args.next().ok_or("missing multi capture directory")?;
        let output=args.next().ok_or("missing new cross-venue report")?;
        if args.next().is_some(){return Err("unexpected cross-venue argument".into());}
        return cross_venue::run(Path::new(&dir),Path::new(&output));
    }
    if path == "--quality" {
        let input=args.next().ok_or("missing normalized input")?;
        let output=args.next().ok_or("missing new quality report")?;
        if args.next().is_some(){return Err("unexpected quality argument".into());}
        return data_quality::run(Path::new(&input),Path::new(&output));
    }
    if path == "--normalize" {
        let input=args.next().ok_or("missing input archive")?;
        let output=args.next().ok_or("missing new normalized output")?;
        if args.next().is_some(){return Err("unexpected normalize argument".into());}
        return normalize::run(Path::new(&input),Path::new(&output));
    }
    if path == "--multi" {
        let dir = args.next().ok_or("missing new multi capture directory")?;
        let seconds = args.next().map(|x|x.parse::<u64>()).transpose()?.unwrap_or(60);
        let selection = args.next().unwrap_or_else(||"all".into());
        if args.next().is_some() || !(1..=3600).contains(&seconds) {return Err("invalid duration/arguments".into());}
        return supervisor::run(Path::new(&dir),seconds,&selection).await;
    }
    let seconds = args.next().map(|x|x.parse::<u64>()).transpose()?.unwrap_or(60);
    let venue = args.next().unwrap_or_else(||"binance".into());
    if args.next().is_some() || !(1..=3600).contains(&seconds) {return Err("invalid duration/arguments".into());}
    let report = capture(Path::new(&path),seconds,venue,Instant::now()).await?;
    println!("{}",serde_json::to_string(&report)?);
    if report["ok"].as_bool()!=Some(true) {return Err("capture or live quality incomplete; see report".into());}
    Ok(())
}

async fn capture(path:&Path,seconds:u64,venue:String,start:Instant)->Result<serde_json::Value>{
    let symbol = match venue.as_str() { "binance" | "bybit" | "binance-futures" | "bybit-futures" => "BTCUSDT", "okx" => "BTC-USDT", "okx-futures" => "BTC-USDT-SWAP", "coinbase" => "BTC-USD", "kraken" => "BTC/USD", "hyperliquid" | "deribit-options" => "BTC", _ => return Err("unknown venue".into()) };
    let futures = matches!(venue.as_str(), "binance-futures" | "okx-futures" | "bybit-futures" | "hyperliquid");
    let options = venue == "deribit-options";
    let market = if options { "btc_settled_options" } else if venue == "hyperliquid" { "usdc_collateral_perpetual" } else if futures { "usdt_perpetual" } else { "spot" };
    let source = match venue.as_str() { "binance-futures" => "binance", "okx-futures" => "okx", "bybit-futures" => "bybit", "deribit-options" => "deribit", _ => venue.as_str() };
    let client = reqwest::Client::builder().timeout(Duration::from_secs(15)).build()?;
    if path.exists(){return Err("raw archive already exists".into());}
    let (quality_sink,quality_job,quality_stats)=live_quality::start_with_origin(path,Some(start))?;
    let (archive, writer) = Archive::open_inner(path,Some(quality_sink),Some(start))?;
    let duration = Duration::from_secs(seconds);
    let mut counts = Counts::default();
    let mut last_session_error=None::<String>;
    let stats=archive.telemetry.clone();
    let queued=archive.queued_bytes.clone();
    let health_monitor=health::start(path,start,stats.clone(),queued.clone(),quality_stats.clone(),options,futures);
    let started_mono_ns = mono_ns(start);
    let result: Result<serde_json::Value> = async {
        archive.record("run_begin",0,wall_ms()?,mono_ns(start),&json!({"venue":source,"market":market,"symbol":symbol,"requested_seconds":seconds}).to_string())?;
        let mut options_failure_streak=0u32;
        while start.elapsed() < duration {
            let chains_before=counts.option_chain;
            counts.sessions += 1;
            let id = counts.sessions;
            archive.record("session_begin",id,wall_ms()?,mono_ns(start),"")?;
            let remaining = duration.saturating_sub(start.elapsed());
            // Periodic resnapshot via new session; never carry state across sessions.
            let limit = remaining.min(Duration::from_secs(1800));
            let outcome = if venue == "okx" {
                timeout(limit,okx::session(&archive,start,id,&mut counts)).await
            } else if venue == "bybit" {
                timeout(limit,bybit::session(&archive,start,id,&mut counts,false)).await
            } else if venue == "coinbase" {
                timeout(limit,coinbase::session(&archive,start,id,&mut counts)).await
            } else if venue == "kraken" {
                timeout(limit,kraken::session(&archive,start,id,&mut counts)).await
            } else if venue == "okx-futures" {
                timeout(limit,futures_okx::session(&archive,start,id,&mut counts)).await
            } else if venue == "bybit-futures" {
                timeout(limit,bybit::session(&archive,start,id,&mut counts,true)).await
            } else if venue == "hyperliquid" {
                timeout(limit,hyperliquid::session(&archive,start,id,&mut counts)).await
            } else if options {
                timeout(limit,deribit::session(&client,&archive,start,id,&mut counts)).await
            } else if futures {
                timeout(limit,futures_binance::session(&client,&archive,start,id,&mut counts)).await
            } else {
                timeout(limit,binance_session(&client,&archive,start,id,&mut counts)).await
            };
            match outcome {
                Ok(Ok(())) => return Err("unexpected session completion".into()),
                Ok(Err(err)) => {
                    counts.interruptions += 1;
                    last_session_error=Some(err.to_string().chars().take(512).collect());
                    eprintln!("{venue} session {id} interrupted: {err}");
                    // Do not write a clean terminal marker after an archive failure.
                    if archive.failed.load(Ordering::Acquire) || err.to_string().starts_with("archive ") { return Err(err); }
                    archive.record("session_error",id,wall_ms()?,mono_ns(start),"interrupted")?;
                    let delay=if options {
                        if counts.option_chain>chains_before{options_failure_streak=0;}
                        options_failure_streak=options_failure_streak.saturating_add(1);
                        deribit::retry_delay(options_failure_streak)
                    }else{Duration::from_secs(2)};
                    sleep(delay.min(duration.saturating_sub(start.elapsed()))).await;
                }
                Err(_) => {
                    archive.record("session_end",id,wall_ms()?,mono_ns(start),"time limit")?;
                }
            }
        }
        let mut summary = json!({"depth":counts.depth,"trade":counts.trade,"old":counts.old,"sessions":counts.sessions,"interruptions":counts.interruptions});
        if futures { summary["mark"] = json!(counts.mark); summary["liquidation"] = json!(counts.liquidation); summary["oi"] = json!(counts.oi); summary["oi_errors"] = json!(counts.oi_errors); }
        if matches!(venue.as_str(), "okx-futures" | "bybit-futures" | "hyperliquid") { summary["funding"] = json!(counts.funding); summary["index"] = json!(counts.index); }
        if options { summary["option_catalog"] = json!(counts.option_catalog); summary["option_chain"] = json!(counts.option_chain); summary["option_rows"] = json!(counts.option_rows); summary["oi_delay_seconds"] = json!(28800); }
        archive.record("run_end",0,wall_ms()?,mono_ns(start),&summary.to_string())?;
        Ok(summary)
    }.await;
    drop(archive);
    // Joining/flushing a writer must not block another venue's async worker.
    let writer_outcome=tokio::task::spawn_blocking(move || writer.join().map_err(|_|"archive writer panicked"))
        .await;
    let writer_error=match writer_outcome{
        Ok(Ok(Ok(_)))=>None,
        Ok(Ok(Err(e)))=>Some(e.to_string()),
        Ok(Err(e))=>Some(e.to_owned()),
        Err(e)=>Some(e.to_string()),
    };
    let quality_report=match tokio::task::spawn_blocking(move || quality_job.join()).await{
        Ok(Ok(v))=>v,
        Ok(Err(_))=>quality_stats.failure("quality worker panicked"),
        Err(_)=>quality_stats.failure("quality join failed"),
    };
    let collector_error=result.as_ref().err().map(|e|e.to_string());
    let complete=result.is_ok()&&writer_error.is_none()&&stats.balanced()&&queued.load(Ordering::Acquire)==0;
    let samples=if options {counts.option_catalog>0&&counts.option_chain>0&&counts.option_rows>0}
        else{counts.depth>0&&counts.trade>0&&(!futures||counts.mark>0)};
    let health_report=tokio::task::spawn_blocking(move||health::finish(health_monitor)).await.unwrap_or_else(|e|json!({"ok":false,"error":e.to_string()}));
    let health_ok=health_report["ok"].as_bool()==Some(true);
    let quality_ok=quality_report["ok"].as_bool()==Some(true);
    let ok=complete&&samples&&quality_ok&&health_ok;
    Ok(json!({"mode":venue,"ok":ok,"bytes":stats.written_bytes.load(Ordering::Acquire),
        "archive_complete":complete,"accepted_samples_present":samples,
        "live_quality_ok":quality_ok,"live_quality":quality_report,"health_monitor":health_report,
        "collector_error":collector_error,"writer_error":writer_error,"last_session_error":last_session_error,
        "started_mono_ns":started_mono_ns,"finished_mono_ns":mono_ns(start),"summary":result.ok(),
        "telemetry":stats.report(queued.load(Ordering::Acquire)),
        "scope":"local processing and archive accounting; not exchange completeness or network latency"}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_stream_and_event_shapes() {
        let d = r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","E":1,"U":1,"u":2,"b":[["99","1"]],"a":[]}}"#;
        assert!(matches!(decode(d).unwrap(),Event::Depth{last:2,..}));
        assert!(decode(&d.replace("BTCUSDT","ETHUSDT")).is_err());
        assert!(decode(&d.replace("btcusdt@depth@100ms","btcusdt@aggTrade")).is_err());
        assert!(decode(&d.replace("[\"99\",\"1\"]","[\"99\"]")).is_err());
        let t = r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","s":"BTCUSDT","a":1,"E":1,"T":1,"p":"100","q":"0.1","m":true}}"#;
        assert!(matches!(decode(t).unwrap(),Event::Trade{maker:true,..}));
        assert!(decode(&t.replace("true","1")).is_err());
        assert!(decode(&" ".repeat(MAX_FRAME+1)).is_err());
    }
    #[test]
    fn buffered_depth_bridge_and_gap() {
        let mut book=TimedBook::new(10);
        let mut counts=Counts::default();
        book.snapshot(10,&[("99","1")],&[("101","1")]).unwrap();
        let event=|first,last|Event::Depth{symbol:"BTCUSDT".into(),first,last,event_ms:1,bids:vec![],asks:vec![]};
        apply_depth(&mut book,event(9,10),1,&mut counts).unwrap();
        apply_depth(&mut book,event(10,11),2,&mut counts).unwrap();
        assert_eq!((counts.old,counts.depth),(1,1));
        assert!(apply_depth(&mut book,event(13,13),3,&mut counts).is_err());
        assert!(book.book().last_id().is_none());
    }
    #[test]
    fn byte_reservation_is_bounded_and_overflow_safe(){
        let n=AtomicUsize::new(7);
        assert_eq!(reserve_bytes(&n,3,10),Some(7));
        assert_eq!(reserve_bytes(&n,1,10),None);
        assert_eq!(n.load(Ordering::Acquire),10);
        n.store(usize::MAX,Ordering::Release);
        assert_eq!(reserve_bytes(&n,1,usize::MAX),None);
        assert_eq!(n.load(Ordering::Acquire),usize::MAX);
    }
    #[test]
    fn concurrent_reservations_do_not_overcommit(){
        let n=AtomicUsize::new(0);
        let accepted=AtomicUsize::new(0);
        std::thread::scope(|scope|{
            for _ in 0..8{
                scope.spawn(||{
                    for _ in 0..100{
                        if reserve_bytes(&n,1,123).is_some(){accepted.fetch_add(1,Ordering::Relaxed);}
                    }
                });
            }
        });
        assert_eq!(n.load(Ordering::Acquire),123);
        assert_eq!(accepted.load(Ordering::Relaxed),123);
    }
    #[test]
    fn archive_byte_budget_rejection_does_not_advance_sequence() {
        let (tx,_rx)=mpsc::sync_channel(1);
        let a=Archive{tx,failed:Arc::new(AtomicBool::new(false)),next_seq:AtomicU64::new(0),
            queued_bytes:Arc::new(AtomicUsize::new(QUEUE_BYTES)),telemetry:Arc::new(telemetry::Telemetry::new())};
        assert!(a.record("event",1,2,3,"x").is_err());
        assert_eq!(a.next_seq.load(Ordering::Relaxed),0);
        assert_eq!(a.queued_bytes.load(Ordering::Relaxed),QUEUE_BYTES);
        assert_eq!(a.telemetry.rejected.load(Ordering::Relaxed),1);
        assert!(!a.telemetry.balanced());
    }
    #[test]
    fn archive_preserves_raw_and_refuses_overwrite() {
        let path=std::env::temp_dir().join(format!("radar-live-{}-{}.jsonl",std::process::id(),SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()));
        let (a,w)=Archive::open(&path).unwrap();
        let raw="{\"p\":\"0.00000001\"}";
        a.record("event",1,2,3,raw).unwrap();
        drop(a);
        assert!(w.join().unwrap().unwrap()>0);
        let line=std::fs::read_to_string(&path).unwrap();
        let value:serde_json::Value=serde_json::from_str(&line).unwrap();
        assert_eq!(value["raw"].as_str(),Some(raw));
        assert_eq!(value["seq"].as_u64(),Some(0));
        assert_eq!(value["version"].as_u64(),Some(2));
        assert!(Archive::open(&path).is_err());
        std::fs::remove_file(path).unwrap();
    }
}
