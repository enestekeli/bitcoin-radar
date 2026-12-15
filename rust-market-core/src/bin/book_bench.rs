//! Offline deterministic update latency. Excludes transport, archive and IPC.
use radar_market_core::{quality::TimedBook, Apply};
use std::time::Instant;

fn percentile(sorted: &[u128], percent: usize) -> u128 {
    sorted[(sorted.len() * percent).div_ceil(100) - 1]
}

fn main() {
    let mut book = TimedBook::new(20_000);
    let bid_rows: Vec<_> = (1..=1000).map(|i| ((50000-i).to_string(), "1")).collect();
    let ask_rows: Vec<_> = (1..=1000).map(|i| ((50000+i).to_string(), "1")).collect();
    let bids: Vec<_> = bid_rows.iter().map(|(p,q)| (p.as_str(), *q)).collect();
    let asks: Vec<_> = ask_rows.iter().map(|(p,q)| (p.as_str(), *q)).collect();
    book.snapshot(1, &bids, &asks).unwrap();
    let prices: Vec<_> = (0..500).map(|i| (49900-i).to_string()).collect();
    let quantities = ["0.125", "1", "2", "3", "4"];
    let count = 100_000usize;
    let mut times = Vec::with_capacity(count);
    let start = Instant::now();
    for i in 0..count {
        let id = i as u64 + 2;
        let rows = [(prices[i%500].as_str(), quantities[i%5])];
        let t = Instant::now();
        assert_eq!(book.apply("BTCUSDT", id, id, &rows, &[], i as u64), Ok(Apply::Accepted));
        times.push(t.elapsed().as_nanos());
    }
    let elapsed = start.elapsed().as_secs_f64();
    assert_eq!(book.book().last_id(), Some(count as u64 + 1));
    assert_eq!(book.book().levels().0.len(), 1000);
    times.sort_unstable();
    println!("{{\"events\":{count},\"events_per_second\":{},\"p50_ns\":{},\"p95_ns\":{},\"p99_ns\":{},\"scope\":\"synthetic isolated update; includes per-event timer overhead; excludes metrics, network, IPC and disk\"}}",
        count as f64 / elapsed, percentile(&times,50), percentile(&times,95), percentile(&times,99));
}
