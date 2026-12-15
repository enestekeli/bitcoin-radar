//! Offline aggregate trade flow. No network or execution.
use crate::Fixed;
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlowError {
    WrongStream,
    Decimal,
    Timestamp,
    ClockBackstep,
    Sequence,
    Capacity,
    Overflow,
    WarmingUp,
    Stale,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TradeApply { Accepted, Old }

#[derive(Clone, Copy, Debug)]
pub struct Trade<'a> {
    pub symbol: &'a str,
    pub kind: &'a str,
    pub id: u64,
    pub exchange_ms: u64,
    pub price: &'a str,
    pub qty: &'a str,
    pub buyer_is_maker: bool,
}

#[derive(Clone, Copy, Debug)]
struct Row {
    ts: u64,
    quote: u128,
    seller: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Window {
    pub buy_quote: u128,
    pub sell_quote: u128,
    pub count: usize,
    pub complete: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FlowMetrics {
    pub age_ms: u64,
    pub started_ms: u64,
    pub session_count: u64,
    pub cvd_quote: i128,
    pub cvd_base: i128,
    /// Fixed 15, 60, 300 second windows in that order.
    pub windows: [Window; 3],
}

/// Exact quote notionals use SCALE^2; base uses SCALE.
/// Clock and capacity are explicit. Invalid inputs reset the session.
#[derive(Debug)]
pub struct TradeFlow {
    rows: VecDeque<Row>,
    capacity: usize,
    last_id: Option<u64>,
    last_ts: Option<u64>,
    last_receipt: Option<u64>,
    started: Option<u64>,
    cvd_quote: i128,
    cvd_base: i128,
    count: u64,
}

impl TradeFlow {
    pub fn new(capacity: usize) -> Self {
        Self { rows: VecDeque::new(), capacity, last_id: None, last_ts: None,
            last_receipt: None, started: None, cvd_quote: 0, cvd_base: 0, count: 0 }
    }

    pub fn reset(&mut self) {
        self.rows.clear();
        self.last_id = None;
        self.last_ts = None;
        self.last_receipt = None;
        self.started = None;
        self.cvd_quote = 0;
        self.cvd_base = 0;
        self.count = 0;
    }

    pub fn last_id(&self) -> Option<u64> { self.last_id }
    pub fn retained(&self) -> usize { self.rows.len() }

    fn prune(&mut self, now: u64) {
        while self.rows.front().is_some_and(|r| now.checked_sub(r.ts).is_some_and(|age| age >= 300_000)) {
            self.rows.pop_front();
        }
    }

    pub fn apply(&mut self, trade: Trade<'_>, receipt_ms: u64) -> Result<TradeApply, FlowError> {
        let result = self.apply_inner(trade, receipt_ms);
        if result.is_err() { self.reset(); }
        result
    }

    fn apply_inner(&mut self, t: Trade<'_>, now: u64) -> Result<TradeApply, FlowError> {
        if t.symbol != "BTCUSDT" || t.kind != "aggTrade" { return Err(FlowError::WrongStream); }
        if self.last_receipt.is_some_and(|prev| now < prev) { return Err(FlowError::ClockBackstep); }
        if (t.exchange_ms > now && t.exchange_ms - now > 5_000)
            || (now >= t.exchange_ms && now - t.exchange_ms > 30_000) {
            return Err(FlowError::Timestamp);
        }
        let p = Fixed::parse(t.price).map_err(|_| FlowError::Decimal)?.units();
        let q = Fixed::parse(t.qty).map_err(|_| FlowError::Decimal)?.units();
        if p == 0 || q == 0 { return Err(FlowError::Decimal); }
        if let Some(id) = self.last_id {
            if t.id <= id {
                self.last_receipt = Some(now);
                return Ok(TradeApply::Old);
            }
            if id.checked_add(1) != Some(t.id) || self.last_ts.is_some_and(|prev| t.exchange_ms < prev) {
                return Err(FlowError::Sequence);
            }
        }
        self.prune(now);
        if self.rows.len() >= self.capacity { return Err(FlowError::Capacity); }
        let quote = u128::from(p) * u128::from(q);
        let signed = i128::try_from(quote).map_err(|_| FlowError::Overflow)?;
        let base = i128::from(q);
        let cvd_quote = self.cvd_quote.checked_add(if t.buyer_is_maker { -signed } else { signed }).ok_or(FlowError::Overflow)?;
        let cvd_base = self.cvd_base.checked_add(if t.buyer_is_maker { -base } else { base }).ok_or(FlowError::Overflow)?;
        let count = self.count.checked_add(1).ok_or(FlowError::Overflow)?;
        self.rows.push_back(Row { ts: t.exchange_ms, quote, seller: t.buyer_is_maker });
        self.started.get_or_insert(t.exchange_ms);
        self.last_id = Some(t.id);
        self.last_ts = Some(t.exchange_ms);
        self.last_receipt = Some(now);
        self.cvd_quote = cvd_quote;
        self.cvd_base = cvd_base;
        self.count = count;
        Ok(TradeApply::Accepted)
    }

    /// Report age uses exchange trade timestamp, not network latency.
    /// Future trades are excluded from windows but included in session CVD,
    /// matching the Python reference. Read-only; retention pruned at apply.
    pub fn metrics(&self, now: u64) -> Result<FlowMetrics, FlowError> {
        let ts = self.last_ts.ok_or(FlowError::WarmingUp)?;
        let started = self.started.ok_or(FlowError::WarmingUp)?;
        if self.last_receipt.is_some_and(|prev| now < prev) { return Err(FlowError::ClockBackstep); }
        let age = now.checked_sub(ts).ok_or(FlowError::Timestamp)?;
        if age > 5_000 { return Err(FlowError::Stale); }
        let horizons = [15_000, 60_000, 300_000];
        let mut windows = [Window::default(); 3];
        // One bounded traversal; no copies of the retained history.
        for row in self.rows.iter().rev() {
            let Some(age) = now.checked_sub(row.ts) else { continue; };
            if age >= 300_000 { break; }
            for (w, horizon) in windows.iter_mut().zip(horizons) {
                if age < horizon {
                    let total = if row.seller { &mut w.sell_quote } else { &mut w.buy_quote };
                    *total = total.checked_add(row.quote).ok_or(FlowError::Overflow)?;
                    w.count += 1;
                }
            }
        }
        for (w, horizon) in windows.iter_mut().zip(horizons) {
            w.complete = now.checked_sub(started).is_some_and(|age| age >= horizon);
        }
        Ok(FlowMetrics { age_ms: age, started_ms: started, session_count: self.count,
            cvd_quote: self.cvd_quote, cvd_base: self.cvd_base, windows })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SCALE;

    fn t(id: u64, ts: u64, qty: &'static str, seller: bool) -> Trade<'static> {
        Trade { symbol: "BTCUSDT", kind: "aggTrade", id, exchange_ms: ts, price: "100", qty, buyer_is_maker: seller }
    }

    #[test]
    fn exact_cvd_and_duplicate() {
        let mut f = TradeFlow::new(10);
        let s = i128::from(SCALE);
        f.apply(t(1, 1000, "0.125", false), 1000).unwrap();
        f.apply(t(2, 1001, "0.025", true), 1001).unwrap();
        assert_eq!(f.apply(t(2, 1001, "0.025", true), 1002), Ok(TradeApply::Old));
        let m = f.metrics(1002).unwrap();
        assert_eq!(m.cvd_quote, 10*s*s);
        assert_eq!(m.cvd_base, s/10);
        assert_eq!(m.session_count, 2);
        assert_eq!(m.windows[0].count, 2);
        assert!(!m.windows[0].complete);
        assert_eq!(m.age_ms, 1);
        assert_eq!(f.metrics(6002), Err(FlowError::Stale));
    }

    #[test]
    fn windows_and_boundaries() {
        let mut f = TradeFlow::new(10);
        for (i, ts) in [1, 240001, 285001, 299001, 300001].into_iter().enumerate() {
            f.apply(t(i as u64, ts, "1", false), ts).unwrap();
        }
        let m = f.metrics(300001).unwrap();
        assert_eq!(m.windows.map(|w| w.count), [2, 3, 4]);
        assert!(m.windows.iter().all(|w| w.complete));
        assert_eq!(f.retained(), 4);
        assert_eq!(m.session_count, 5);
    }

    #[test]
    fn gap_and_clock_reset() {
        let mut f = TradeFlow::new(10);
        f.apply(t(1, 100, "1", false), 100).unwrap();
        assert_eq!(f.apply(t(3, 101, "1", false), 101), Err(FlowError::Sequence));
        assert_eq!(f.metrics(101), Err(FlowError::WarmingUp));
        f.apply(t(9, 200, "1", false), 200).unwrap();
        assert_eq!(f.apply(t(10, 199, "1", false), 199), Err(FlowError::ClockBackstep));
        assert_eq!(f.last_id(), None);
    }

    #[test]
    fn capacity_and_out_of_order_fail_closed() {
        let mut f = TradeFlow::new(1);
        f.apply(t(1, 1000, "1", false), 1000).unwrap();
        assert_eq!(f.apply(t(2, 1001, "1", false), 1001), Err(FlowError::Capacity));
        assert_eq!(f.retained(), 0);
        f.apply(t(4, 2000, "1", false), 2000).unwrap();
        assert_eq!(f.apply(t(5, 1999, "1", false), 2001), Err(FlowError::Sequence));
    }

    #[test]
    fn future_and_bad_inputs() {
        let mut f = TradeFlow::new(10);
        f.apply(t(1, 2000, "1", false), 1000).unwrap();
        assert_eq!(f.metrics(1000), Err(FlowError::Timestamp));
        assert_eq!(f.metrics(2000).unwrap().windows[0].count, 1);
        assert_eq!(f.apply(t(2, 8001, "1", false), 3000), Err(FlowError::Timestamp));
        assert_eq!(f.apply(t(3, 10000, "0", false), 10000), Err(FlowError::Decimal));
        assert_eq!(f.last_id(), None);
    }

    #[test]
    fn overflow_rejects_instead_of_wrapping() {
        let mut f = TradeFlow::new(10);
        let mut trade = t(1, 1000, "184000000000", false);
        trade.price = "184000000000";
        assert_eq!(f.apply(trade, 1000), Err(FlowError::Overflow));
        assert_eq!(f.last_id(), None);
    }
}
