//! Byte-level lineage for completed raw-observation normalization.
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use std::sync::OnceLock;

pub(super) const REVISION:u64=2;
pub(super) fn implementation()->&'static Value{
    static ID:OnceLock<Value>=OnceLock::new();
    ID.get_or_init(||{
        let files:[(&str,&[u8]);5]=[
            ("normalize.rs",include_bytes!("normalize.rs")),
            ("live_quality.rs",include_bytes!("live_quality.rs")),
            ("provenance.rs",include_bytes!("provenance.rs")),
            ("Cargo.toml",include_bytes!("../Cargo.toml")),
            ("Cargo.lock",include_bytes!("../Cargo.lock")),
        ];
        let mut combined=Sha256::new();
        let mut inputs=serde_json::Map::new();
        for(name,bytes)in files{
            let h=format!("{:x}",Sha256::digest(bytes));
            combined.update(name.as_bytes());combined.update(b"\0");combined.update(h.as_bytes());combined.update(b"\n");
            inputs.insert(name.to_owned(),json!(h));
        }
        json!({"normalizer_revision":REVISION,"implementation_sha256":format!("{:x}",combined.finalize()),
            "inputs_sha256":inputs,"package_version":env!("CARGO_PKG_VERSION"),
            "scope":"source and dependency lock fingerprint, not full binary or Git commit identity"})
    })
}
#[derive(Default)]
pub(super) struct Lineage{
    raw:Sha256,prefix:Sha256,raw_bytes:u64,prefix_bytes:u64,
}
impl Lineage{
    pub(super) fn raw(&mut self,bytes:&[u8]){
        self.raw.update(bytes);self.raw_bytes+=bytes.len() as u64;
    }
    pub(super) fn normalized(&mut self,bytes:&[u8]){
        self.prefix.update(bytes);self.prefix_bytes+=bytes.len() as u64;
    }
    pub(super) fn report(&self)->Value{
        json!({"version":1,"implementation":implementation(),"raw_sha256":format!("{:x}",self.raw.clone().finalize()),
            "raw_bytes":self.raw_bytes,"normalized_prefix_sha256":format!("{:x}",self.prefix.clone().finalize()),
            "normalized_prefix_bytes":self.prefix_bytes,"scope":"all raw bytes and normalized bytes before terminal; no signature or accepted-event proof"})
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn exact_bytes_and_fingerprint(){
        let mut l=Lineage::default();l.raw(b"a\n");l.normalized(b"b\n");
        let p=l.report();
        assert_eq!(p["raw_sha256"],format!("{:x}",Sha256::digest(b"a\n")));
        assert_eq!(p["normalized_prefix_sha256"],format!("{:x}",Sha256::digest(b"b\n")));
        assert_eq!(p["raw_bytes"],2);assert_eq!(p["normalized_prefix_bytes"],2);
        assert_eq!(implementation()["implementation_sha256"].as_str().unwrap().len(),64);
    }
}
