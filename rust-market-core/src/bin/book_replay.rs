//! Strict line protocol for offline parity testing; not a live feed.
use radar_market_core::{Apply, Book};
use std::io::{self, BufRead, Write};

fn rows(s: &str) -> Result<Vec<(&str, &str)>, &'static str> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    s.split(',').map(|x| x.split_once(':').ok_or("invalid level")).collect()
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut book = Book::new(20_000);
    let mut out = io::BufWriter::new(io::stdout().lock());
    for line in io::stdin().lock().lines() {
        let line = line?;
        let f: Vec<_> = line.split('\t').collect();
        let status = match f.as_slice() {
            ["S", id, b, a] => match book.snapshot(id.parse()?, &rows(b)?, &rows(a)?) {
                Ok(()) => "snapshot",
                Err(_) => "error",
            },
            ["D", symbol, first, last, b, a] => match book.apply(
                symbol, "depthUpdate", first.parse()?, last.parse()?, &rows(b)?, &rows(a)?,
            ) {
                Ok(Apply::Accepted) => "accepted",
                Ok(Apply::Old) => "old",
                Err(_) => "error",
            },
            ["R"] => { book.reset(); "reset" }
            _ => return Err("invalid command".into()),
        };
        let id = book.last_id().map(|x| x.to_string()).unwrap_or_else(|| "-".into());
        let (bids, asks) = book.levels();
        let encode = |levels: &std::collections::BTreeMap<_, _>| {
            levels.iter().map(|(p, q): (&radar_market_core::Fixed, &radar_market_core::Fixed)| {
                format!("{}:{}", p.units(), q.units())
            }).collect::<Vec<_>>().join(",")
        };
        writeln!(out, "{}\t{}\t{}\t{}\t{}", status, id, u8::from(book.synchronized()), encode(bids), encode(asks))?;
    }
    out.flush()?;
    Ok(())
}
