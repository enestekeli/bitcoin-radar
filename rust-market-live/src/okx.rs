//! OKX public spot snapshot and trade-frame collector. Not a reconstructed L2 book.
use super::{Archive, Counts, Result, MAX_FRAME, mono_ns, wall_ms};
use futures_util::{SinkExt, StreamExt};
use radar_market_core::Fixed;
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const URL: &str = "wss://ws.okx.com/ws/v5/public";
const INST: &str = "BTC-USDT";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Channel { Books, Trades }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Frame { Ack(Channel), Books, Trades, Pong }

#[derive(Deserialize)]
struct Arg { channel: String, #[serde(rename="instId")] inst: String }

impl Arg {
    fn channel(&self) -> Result<Channel> {
        if self.inst != INST { return Err("wrong OKX instrument".into()); }
        match self.channel.as_str() {
            "books5" => Ok(Channel::Books),
            "trades" => Ok(Channel::Trades),
            _ => Err("wrong OKX channel".into()),
        }
    }
}

#[derive(Deserialize)]
struct BookRow { bids: Vec<[String;4]>, asks: Vec<[String;4]>, ts: String }

#[derive(Deserialize)]
struct TradeRow {
    #[serde(rename="instId")] inst: String,
    #[serde(rename="tradeId")] id: String,
    px: String, sz: String, side: String, ts: String,
}

pub(super) fn digits(s: &str) -> Result<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return Err("invalid integer string".into());
    }
    Ok(s.parse()?)
}

pub(super) fn positive(s: &str) -> Result<Fixed> {
    let n = Fixed::parse(s).map_err(|_| "invalid OKX decimal")?;
    if n.units() == 0 { return Err("nonpositive OKX decimal".into()); }
    Ok(n)
}

pub(super) fn ts(s: &str, now: u64) -> Result<()> {
    let t = digits(s)?;
    if t > now.saturating_add(5000) || now.saturating_sub(t) > 30000 {
        return Err("OKX timestamp out of range".into());
    }
    Ok(())
}

pub(super) fn side(levels: &[[String;4]], bids: bool) -> Result<Fixed> {
    if levels.is_empty() || levels.len() > 5 { return Err("invalid books5 depth".into()); }
    let mut prev = None;
    let mut best = None;
    for row in levels {
        let p = positive(&row[0])?;
        positive(&row[1])?;
        digits(&row[2])?;
        digits(&row[3])?;
        if prev.is_some_and(|x| if bids { p >= x } else { p <= x }) {
            return Err("unsorted or duplicate OKX prices".into());
        }
        best.get_or_insert(p);
        prev = Some(p);
    }
    best.ok_or_else(|| "empty books5".into())
}

fn decode(raw: &str, now: u64) -> Result<Frame> {
    if raw.len() > MAX_FRAME { return Err("OKX frame too large".into()); }
    if raw == "pong" { return Ok(Frame::Pong); }
    let v: Value = serde_json::from_str(raw)?;
    if let Some(event) = v.get("event") {
        if event.as_str() != Some("subscribe") { return Err("OKX subscription/control error".into()); }
        let arg: Arg = serde_json::from_value(v.get("arg").ok_or("missing ack arg")?.clone())?;
        return Ok(Frame::Ack(arg.channel()?));
    }
    let arg: Arg = serde_json::from_value(v.get("arg").ok_or("missing OKX arg")?.clone())?;
    let data = v.get("data").and_then(Value::as_array).ok_or("missing OKX data")?;
    if data.is_empty() || data.len() > 1000 { return Err("invalid OKX data count".into()); }
    match arg.channel()? {
        Channel::Books => {
            if data.len() != 1 || v.get("action").is_some_and(|x| x.as_str() != Some("snapshot")) {
                return Err("expected books5 snapshot".into());
            }
            let b: BookRow = serde_json::from_value(data[0].clone())?;
            ts(&b.ts,now)?;
            if side(&b.bids,true)? >= side(&b.asks,false)? { return Err("crossed OKX book".into()); }
            Ok(Frame::Books)
        }
        Channel::Trades => {
            for value in data {
                let t: TradeRow = serde_json::from_value(value.clone())?;
                if t.inst != INST || !matches!(t.side.as_str(),"buy"|"sell") { return Err("invalid OKX trade identity or side".into()); }
                digits(&t.id)?;
                positive(&t.px)?;
                positive(&t.sz)?;
                ts(&t.ts,now)?;
            }
            Ok(Frame::Trades)
        }
    }
}

pub(super) async fn session(archive: &Archive, start: Instant, id: u64, counts: &mut Counts) -> Result<()> {
    let (mut ws,_) = timeout(Duration::from_secs(10),connect_async(URL)).await??;
    let subscribe = json!({"op":"subscribe","args":[{"channel":"books5","instId":INST},{"channel":"trades","instId":INST}]}).to_string();
    timeout(Duration::from_secs(5),ws.send(Message::Text(subscribe.into()))).await??;
    let began = Instant::now();
    let mut books_ack = false;
    let mut trades_ack = false;
    let mut ping: Option<Instant> = None;
    let mut last_wall = None;
    loop {
        if !(books_ack && trades_ack) && began.elapsed() >= Duration::from_secs(10) { return Err("OKX ack timeout".into()); }
        if ping.is_some_and(|p| p.elapsed() >= Duration::from_secs(5)) { return Err("OKX pong timeout".into()); }
        let wait = if let Some(p) = ping {
            Duration::from_secs(5).saturating_sub(p.elapsed())
        } else if !(books_ack && trades_ack) {
            Duration::from_secs(10).saturating_sub(began.elapsed())
        } else { Duration::from_secs(15) };
        let incoming = match timeout(wait,ws.next()).await {
            Ok(x) => x.ok_or("OKX stream ended")??,
            Err(_) if ping.is_some() || !(books_ack && trades_ack) => return Err("OKX control timeout".into()),
            Err(_) => {
                timeout(Duration::from_secs(2),ws.send(Message::Text("ping".into()))).await??;
                ping = Some(Instant::now());
                continue;
            }
        };
        let mono = mono_ns(start);
        let wall = wall_ms()?;
        if last_wall.is_some_and(|x| wall < x) { return Err("OKX wall clock backstep".into()); }
        last_wall = Some(wall);
        match incoming {
            Message::Text(raw) => {
                        let _handling=archive.telemetry.handler(start,mono);
                if raw.len() > MAX_FRAME { return Err("OKX frame too large".into()); }
                // Archive before validating, including unexpected or malformed messages.
                // OKX event counts represent frames, not the number of underlying fills.
                archive.record("event",id,wall,mono,raw.as_str())?;
                match decode(raw.as_str(),wall)? {
                    Frame::Ack(Channel::Books) => books_ack = true,
                    Frame::Ack(Channel::Trades) => trades_ack = true,
                    Frame::Pong => ping = None,
                    Frame::Books if books_ack => counts.depth += 1,
                    Frame::Trades if trades_ack => counts.trade += 1,
                    _ => return Err("OKX data before subscription ack".into()),
                }
            }
            Message::Ping(_) => { timeout(Duration::from_secs(2),ws.flush()).await??; }
            Message::Pong(_) => {}
            Message::Close(_) => return Err("OKX peer closed".into()),
            _ => return Err("unexpected OKX frame".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const BOOK:&str=r#"{"arg":{"channel":"books5","instId":"BTC-USDT"},"data":[{"bids":[["99","1","0","2"],["98","2","0","1"]],"asks":[["101","1","0","1"]],"ts":"1000"}]}"#;
    const TRADE:&str=r#"{"arg":{"channel":"trades","instId":"BTC-USDT"},"data":[{"instId":"BTC-USDT","tradeId":"12","px":"100","sz":"0.00000001","side":"sell","ts":"1000","count":"2"}]}"#;
    #[test]
    fn book_shapes_and_cross() {
        assert_eq!(decode(BOOK,1000).unwrap(),Frame::Books);
        assert!(decode(&BOOK.replace("101","98"),1000).is_err());
        assert!(decode(&BOOK.replace("98","100"),1000).is_err());
        assert!(decode(&BOOK.replace("BTC-USDT","BTC-USD"),1000).is_err());
        assert!(decode(BOOK,40000).is_err());
    }
    #[test]
    fn trades_and_controls() {
        assert_eq!(decode(TRADE,1000).unwrap(),Frame::Trades);
        assert!(decode(&TRADE.replace("sell","unknown"),1000).is_err());
        assert!(decode(&TRADE.replace("0.00000001","0.000000001"),1000).is_err());
        assert_eq!(decode(r#"{"event":"subscribe","arg":{"channel":"books5","instId":"BTC-USDT"}}"#,1000).unwrap(),Frame::Ack(Channel::Books));
        assert!(decode(r#"{"event":"error","code":"60012"}"#,1000).is_err());
        assert_eq!(decode("pong",1000).unwrap(),Frame::Pong);
    }
}
