//! Offline experimental BTCUSDT spot book. Not connected to the Python runtime.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;

pub mod quality;
pub mod flow;

pub const SCALE: u64 = 100_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Decimal,
    InvalidLevel,
    DuplicateLevel,
    Sequence,
    WrongStream,
    InvalidBook,
    Capacity,
    NoSnapshot,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Fixed(u64);

impl Fixed {
    /// Accept unsigned ASCII decimal provider strings with at most eight
    /// fractional digits. No rounding, exponent notation or silent overflow.
    pub fn parse(s: &str) -> Result<Self, Error> {
        let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
        if whole.is_empty()
            || !whole.bytes().all(|b| b.is_ascii_digit())
            || (s.contains('.') && frac.is_empty())
            || frac.len() > 8
            || !frac.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(Error::Decimal);
        }
        let w: u64 = whole.parse().map_err(|_| Error::Decimal)?;
        let f: u64 = if frac.is_empty() {
            0
        } else {
            frac.parse().map_err(|_| Error::Decimal)?
        };
        let padded = f.checked_mul(10u64.pow(8 - frac.len() as u32))
            .ok_or(Error::Decimal)?;
        let n = w.checked_mul(SCALE)
            .and_then(|x| x.checked_add(padded))
            .ok_or(Error::Decimal)?;
        Ok(Self(n))
    }

    pub fn units(self) -> u64 {
        self.0
    }
}

type Side = BTreeMap<Fixed, Fixed>;
pub type Rows<'a> = &'a [(&'a str, &'a str)];

fn parse_side(rows: Rows<'_>, zero_allowed: bool) -> Result<Side, Error> {
    let mut levels = Side::new();
    for &(p, q) in rows {
        let (p, q) = (Fixed::parse(p)?, Fixed::parse(q)?);
        if p.0 == 0 || (!zero_allowed && q.0 == 0) {
            return Err(Error::InvalidLevel);
        }
        if levels.insert(p, q).is_some() {
            return Err(Error::DuplicateLevel);
        }
    }
    Ok(levels)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Apply {
    Accepted,
    Old,
}

#[derive(Debug)]
pub struct Book {
    bids: Side,
    asks: Side,
    last_id: Option<u64>,
    synchronized: bool,
    max_levels: usize,
}

impl Book {
    pub fn new(max_levels: usize) -> Self {
        Self {
            bids: Side::new(),
            asks: Side::new(),
            last_id: None,
            synchronized: false,
            max_levels,
        }
    }

    pub fn reset(&mut self) {
        self.bids.clear();
        self.asks.clear();
        self.last_id = None;
        self.synchronized = false;
    }

    pub fn last_id(&self) -> Option<u64> {
        self.last_id
    }

    pub fn synchronized(&self) -> bool {
        self.synchronized
    }

    pub fn best(&self) -> Option<(Fixed, Fixed)> {
        if !self.synchronized {
            return None;
        }
        Some((*self.bids.last_key_value()?.0, *self.asks.first_key_value()?.0))
    }

    pub fn levels(&self) -> (&Side, &Side) {
        (&self.bids, &self.asks)
    }

    fn validate(&self) -> Result<(), Error> {
        if self.bids.len().saturating_add(self.asks.len()) > self.max_levels {
            return Err(Error::Capacity);
        }
        match (self.bids.last_key_value(), self.asks.first_key_value()) {
            (Some((b, _)), Some((a, _))) if b < a => Ok(()),
            _ => Err(Error::InvalidBook),
        }
    }

    pub fn snapshot(&mut self, id: u64, bids: Rows<'_>, asks: Rows<'_>) -> Result<(), Error> {
        self.reset();
        let result = (|| {
            if bids.len().saturating_add(asks.len()) > self.max_levels {
                return Err(Error::Capacity);
            }
            self.bids = parse_side(bids, false)?;
            self.asks = parse_side(asks, false)?;
            self.validate()?;
            self.last_id = Some(id);
            Ok(())
        })();
        if result.is_err() {
            self.reset();
        }
        result
    }

    pub fn apply(
        &mut self,
        symbol: &str,
        event: &str,
        first: u64,
        last: u64,
        bids: Rows<'_>,
        asks: Rows<'_>,
    ) -> Result<Apply, Error> {
        let result = self.apply_inner(symbol, event, first, last, bids, asks);
        if result.is_err() {
            self.reset();
        }
        result
    }

    fn apply_inner(
        &mut self,
        symbol: &str,
        event: &str,
        first: u64,
        last: u64,
        bids: Rows<'_>,
        asks: Rows<'_>,
    ) -> Result<Apply, Error> {
        let prev = self.last_id.ok_or(Error::NoSnapshot)?;
        if symbol != "BTCUSDT" || event != "depthUpdate" {
            return Err(Error::WrongStream);
        }
        if first > last {
            return Err(Error::Sequence);
        }
        if last <= prev {
            return Ok(Apply::Old);
        }
        if first > prev.checked_add(1).ok_or(Error::Sequence)? {
            return Err(Error::Sequence);
        }
        // Bound temporary maps before allocation. This is an explicit stricter
        // input contract than the Python reference for unusually large deltas.
        if bids.len().saturating_add(asks.len()) > self.max_levels {
            return Err(Error::Capacity);
        }
        let bid_updates = parse_side(bids, true)?;
        let ask_updates = parse_side(asks, true)?;
        Self::update(&mut self.bids, bid_updates);
        Self::update(&mut self.asks, ask_updates);
        self.validate()?;
        self.last_id = Some(last);
        self.synchronized = true;
        Ok(Apply::Accepted)
    }

    fn update(side: &mut Side, updates: Side) {
        for (p, q) in updates {
            if q.0 == 0 {
                side.remove(&p);
            } else {
                side.insert(p, q);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fx(s: &str) -> Fixed {
        Fixed::parse(s).unwrap()
    }

    fn seeded() -> Book {
        let mut book = Book::new(10);
        book.snapshot(10, &[("99", "1"), ("98", "2")], &[("101", "1"), ("102", "2")])
            .unwrap();
        book
    }

    #[test]
    fn exact_decimal_and_overflow() {
        assert_eq!(fx("1.00000001").units(), 100000001);
        assert_eq!(fx("0.00000001").units(), 1);
        assert_eq!(fx("1.0"), fx("1.00000000"));
        for bad in ["", "1.", ".1", "-1", "+1", "NaN", "1e-8", "0.000000001", "184467440738", "1.2.3"] {
            assert_eq!(Fixed::parse(bad), Err(Error::Decimal), "{bad}");
        }
    }

    #[test]
    fn snapshot_bridge_and_old_event() {
        let mut b = seeded();
        assert_eq!(b.best(), None);
        assert_eq!(b.apply("BTCUSDT", "depthUpdate", 9, 10, &[], &[]), Ok(Apply::Old));
        assert!(!b.synchronized());
        assert_eq!(b.apply("BTCUSDT", "depthUpdate", 10, 11, &[("100", "0.5")], &[]), Ok(Apply::Accepted));
        assert_eq!(b.best(), Some((fx("100"), fx("101"))));
        assert_eq!(b.apply("BTCUSDT", "depthUpdate", 11, 12, &[("100", "0")], &[]), Ok(Apply::Accepted));
        assert_eq!(b.best(), Some((fx("99"), fx("101"))));
        assert_eq!(b.last_id(), Some(12));
    }

    #[test]
    fn gap_invalidates_and_requires_new_snapshot() {
        let mut b = seeded();
        assert_eq!(b.apply("BTCUSDT", "depthUpdate", 12, 13, &[], &[]), Err(Error::Sequence));
        assert_eq!(b.last_id(), None);
        assert_eq!(b.best(), None);
        assert!(b.levels().0.is_empty());
        assert_eq!(b.apply("BTCUSDT", "depthUpdate", 14, 14, &[], &[]), Err(Error::NoSnapshot));
    }

    #[test]
    fn cross_and_duplicate_fail_closed() {
        let mut b = seeded();
        assert_eq!(b.apply("BTCUSDT", "depthUpdate", 11, 11, &[("101", "1")], &[]), Err(Error::InvalidBook));
        assert!(b.levels().0.is_empty());
        let mut b = seeded();
        assert_eq!(b.apply("BTCUSDT", "depthUpdate", 11, 11, &[("99", "1"), ("99.0", "2")], &[]), Err(Error::DuplicateLevel));
        assert_eq!(b.last_id(), None);
    }

    #[test]
    fn capacity_and_wrong_stream() {
        let mut b = Book::new(2);
        b.snapshot(10, &[("99", "1")], &[("101", "1")]).unwrap();
        assert_eq!(b.apply("BTCUSDT", "depthUpdate", 11, 11, &[("98", "1")], &[]), Err(Error::Capacity));
        assert_eq!(b.last_id(), None);
        let mut b = seeded();
        assert_eq!(b.apply("ETHUSDT", "depthUpdate", 11, 11, &[], &[]), Err(Error::WrongStream));
        assert_eq!(b.last_id(), None);
    }

    #[test]
    fn deterministic_reference_levels() {
        let mut b = seeded();
        for i in 11..=1010 {
            let quantity = if i % 2 == 0 { "0" } else { "0.125" };
            assert_eq!(b.apply("BTCUSDT", "depthUpdate", i, i, &[("100", quantity)], &[]), Ok(Apply::Accepted));
            let expected = if i % 2 == 0 { fx("99") } else { fx("100") };
            assert_eq!(b.best(), Some((expected, fx("101"))));
        }
        assert_eq!(b.last_id(), Some(1010));
        assert_eq!(b.levels().0.len(), 2);
    }
}
