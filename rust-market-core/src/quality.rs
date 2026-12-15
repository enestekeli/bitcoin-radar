//! Explicit receipt-time and finite snapshot coverage for the offline book.
use crate::{Apply, Book, Error, Fixed, Rows};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QualityError {
    Book(Error),
    ClockBackstep,
    WarmingUp,
    Stale,
    Band,
    Overflow,
}

/// Exact raw fixed-point metrics. Notionals are in SCALE^2 units.
/// Mid is (bid + ask)/2; spread and imbalance can be derived as ratios.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Metrics {
    pub last_id: u64,
    pub age_ns: u64,
    pub bid: Fixed,
    pub ask: Fixed,
    pub band_bps: u16,
    pub band_covered: bool,
    pub bid_notional: u128,
    pub ask_notional: u128,
}

#[derive(Debug)]
pub struct TimedBook {
    book: Book,
    boundaries: Option<(Fixed, Fixed)>,
    last_seen_ns: Option<u64>,
    last_accepted_ns: Option<u64>,
}

impl TimedBook {
    pub fn new(max_levels: usize) -> Self {
        Self {
            book: Book::new(max_levels),
            boundaries: None,
            last_seen_ns: None,
            last_accepted_ns: None,
        }
    }

    pub fn book(&self) -> &Book {
        &self.book
    }

    pub fn reset(&mut self) {
        self.book.reset();
        self.boundaries = None;
        self.last_seen_ns = None;
        self.last_accepted_ns = None;
    }

    pub fn snapshot(&mut self, id: u64, bids: Rows<'_>, asks: Rows<'_>) -> Result<(), QualityError> {
        self.reset();
        self.book.snapshot(id, bids, asks).map_err(QualityError::Book)?;
        let (b, a) = self.book.levels();
        self.boundaries = Some((
            *b.first_key_value().ok_or(QualityError::WarmingUp)?.0,
            *a.last_key_value().ok_or(QualityError::WarmingUp)?.0,
        ));
        Ok(())
    }

    /// Receipt timestamps must be from a single monotonic clock/session.
    /// Duplicates must not refresh data age. A backstep or book error resets
    /// everything; no stale state can become usable without a fresh snapshot.
    pub fn apply(
        &mut self, symbol: &str, first: u64, last: u64, bids: Rows<'_>, asks: Rows<'_>,
        receipt_ns: u64,
    ) -> Result<Apply, QualityError> {
        if self.last_seen_ns.is_some_and(|prev| receipt_ns < prev) {
            self.reset();
            return Err(QualityError::ClockBackstep);
        }
        match self.book.apply(symbol, "depthUpdate", first, last, bids, asks) {
            Ok(status) => {
                self.last_seen_ns = Some(receipt_ns);
                if status == Apply::Accepted {
                    self.last_accepted_ns = Some(receipt_ns);
                }
                Ok(status)
            }
            Err(err) => {
                self.reset();
                Err(QualityError::Book(err))
            }
        }
    }

    pub fn metrics(&self, now_ns: u64, max_age_ns: u64, band_bps: u16) -> Result<Metrics, QualityError> {
        if band_bps == 0 || band_bps > 10_000 {
            return Err(QualityError::Band);
        }
        let last = self.last_accepted_ns.ok_or(QualityError::WarmingUp)?;
        if self.last_seen_ns.is_some_and(|seen| now_ns < seen) {
            return Err(QualityError::ClockBackstep);
        }
        let age_ns = now_ns.checked_sub(last).ok_or(QualityError::ClockBackstep)?;
        if age_ns > max_age_ns {
            return Err(QualityError::Stale);
        }
        let (bid, ask) = self.book.best().ok_or(QualityError::WarmingUp)?;
        let (bid_boundary, ask_boundary) = self.boundaries.ok_or(QualityError::WarmingUp)?;
        let mid_twice = u128::from(bid.units()) + u128::from(ask.units());
        let den = 20_000u128;
        let lower_num = mid_twice * (10_000 - u128::from(band_bps));
        let upper_num = mid_twice * (10_000 + u128::from(band_bps));
        let covered = u128::from(bid_boundary.units()) * den <= lower_num
            && u128::from(ask_boundary.units()) * den >= upper_num;
        // Integer ceil/floor preserve exact band inclusion without floating point.
        let low = ((lower_num + den - 1) / den) as u64;
        let high = (upper_num / den).min(u128::from(u64::MAX)) as u64;
        let (bids, asks) = self.book.levels();
        let mut bn = 0u128;
        let mut an = 0u128;
        for (p, q) in bids.range(Fixed(low)..) {
            bn = bn.checked_add(u128::from(p.units()) * u128::from(q.units())).ok_or(QualityError::Overflow)?;
        }
        for (p, q) in asks.range(..=Fixed(high)) {
            an = an.checked_add(u128::from(p.units()) * u128::from(q.units())).ok_or(QualityError::Overflow)?;
        }
        Ok(Metrics {
            last_id: self.book.last_id().ok_or(QualityError::WarmingUp)?,
            age_ns, bid, ask, band_bps, band_covered: covered,
            bid_notional: bn, ask_notional: an,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SCALE;

    fn seeded() -> TimedBook {
        let mut b = TimedBook::new(100);
        b.snapshot(10, &[("99.9", "2"), ("98", "3")], &[("100.1", "4"), ("102", "5")]).unwrap();
        b
    }

    #[test]
    fn snapshot_and_duplicate_do_not_refresh() {
        let mut b = seeded();
        assert_eq!(b.metrics(100, 10, 20), Err(QualityError::WarmingUp));
        assert_eq!(b.apply("BTCUSDT", 10, 11, &[], &[], 100), Ok(Apply::Accepted));
        assert_eq!(b.apply("BTCUSDT", 11, 11, &[], &[], 110), Ok(Apply::Old));
        assert_eq!(b.metrics(110, 10, 20).unwrap().age_ns, 10);
        assert_eq!(b.metrics(111, 10, 20), Err(QualityError::Stale));
        assert_eq!(b.metrics(109, 10, 20), Err(QualityError::ClockBackstep));
    }

    #[test]
    fn precise_band_and_notional() {
        let mut b = seeded();
        b.apply("BTCUSDT", 11, 11, &[("99.8", "1"), ("99.79999999", "100")],
            &[("100.2", "2"), ("100.20000001", "100")], 100).unwrap();
        let m = b.metrics(100, 10, 20).unwrap();
        let scale2 = u128::from(SCALE) * u128::from(SCALE);
        assert!(m.band_covered);
        assert_eq!(m.bid_notional, 2996 * scale2 / 10);
        assert_eq!(m.ask_notional, 6008 * scale2 / 10);
        assert_eq!(m.bid, Fixed::parse("99.9").unwrap());
        assert_eq!(m.ask, Fixed::parse("100.1").unwrap());
        assert_eq!(b.metrics(100, 10, 0), Err(QualityError::Band));
        assert!(!b.metrics(100, 10, 300).unwrap().band_covered);
    }

    #[test]
    fn initial_snapshot_bounds_not_extended_by_deltas() {
        let mut b = TimedBook::new(10);
        b.snapshot(1, &[("99.9", "1")], &[("100.1", "1")]).unwrap();
        b.apply("BTCUSDT", 2, 2, &[("98", "1")], &[("102", "1")], 10).unwrap();
        assert!(!b.metrics(10, 10, 20).unwrap().band_covered);
    }

    #[test]
    fn gap_and_backstep_reset() {
        let mut b = seeded();
        b.apply("BTCUSDT", 11, 11, &[], &[], 100).unwrap();
        assert_eq!(b.apply("BTCUSDT", 11, 11, &[], &[], 99), Err(QualityError::ClockBackstep));
        assert_eq!(b.metrics(100, 10, 20), Err(QualityError::WarmingUp));
        assert_eq!(b.book().last_id(), None);
        let mut b = seeded();
        b.apply("BTCUSDT", 11, 11, &[], &[], 100).unwrap();
        assert_eq!(b.apply("BTCUSDT", 13, 13, &[], &[], 101), Err(QualityError::Book(Error::Sequence)));
        assert_eq!(b.metrics(101, 10, 20), Err(QualityError::WarmingUp));
    }

    #[test]
    fn notional_overflow_is_not_saturated() {
        let mut b = TimedBook::new(10);
        b.snapshot(1, &[("170000000000", "184000000000"), ("169999999999", "184000000000")],
            &[("170000000001", "1")]).unwrap();
        b.apply("BTCUSDT", 2, 2, &[], &[], 10).unwrap();
        assert_eq!(b.metrics(10, 10, 20), Err(QualityError::Overflow));
    }
}
