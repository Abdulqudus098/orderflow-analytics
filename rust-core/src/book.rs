use std::collections::BTreeMap;

use crate::types::{price_to_ticks, ticks_to_price, PriceLevel, Side};

/// In-memory L2 Limit Order Book keyed by fixed-point integer price ticks.
#[derive(Debug, Default, Clone)]
pub struct OrderBook {
    pub symbol: String,
    bids: BTreeMap<i64, f64>,
    asks: BTreeMap<i64, f64>,
    last_sequence: Option<u64>,
    pub sequence_gaps: u64,
    pub crossed_count: u64,
}

impl OrderBook {
    pub fn new(symbol: impl Into<String>) -> Self {
        Self {
            symbol: symbol.into(),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            last_sequence: None,
            sequence_gaps: 0,
            crossed_count: 0,
        }
    }

    pub fn apply_snapshot(&mut self, sequence: u64, bids: &[(f64, f64)], asks: &[(f64, f64)]) {
        self.bids.clear();
        self.asks.clear();
        for &(price, size) in bids {
            if size > 0.0 && price > 0.0 {
                self.bids.insert(price_to_ticks(price), size);
            }
        }
        for &(price, size) in asks {
            if size > 0.0 && price > 0.0 {
                self.asks.insert(price_to_ticks(price), size);
            }
        }
        self.last_sequence = Some(sequence);
        self.check_crossed();
    }

    /// Applies an incremental L2 update. Returns `true` if a sequence gap was detected.
    pub fn apply_update(&mut self, sequence: u64, changes: &[(Side, f64, f64)]) -> bool {
        let mut gap = false;
        if let Some(prev) = self.last_sequence {
            if sequence > prev + 1 {
                self.sequence_gaps += 1;
                gap = true;
            } else if sequence <= prev {
                return false;
            }
        }
        self.last_sequence = Some(sequence);

        for &(side, price, size) in changes {
            if price <= 0.0 {
                continue;
            }
            let ticks = price_to_ticks(price);
            let side_map = match side {
                Side::Bid => &mut self.bids,
                Side::Ask => &mut self.asks,
            };
            if size <= 1e-12 {
                side_map.remove(&ticks);
            } else {
                side_map.insert(ticks, size);
            }
        }

        self.check_crossed();
        gap
    }

    fn check_crossed(&mut self) {
        if let (Some((&bid_t, _)), Some((&ask_t, _))) =
            (self.bids.iter().next_back(), self.asks.iter().next())
        {
            if bid_t >= ask_t {
                self.crossed_count += 1;
            }
        }
    }

    pub fn is_valid(&self) -> bool {
        match (self.bids.iter().next_back(), self.asks.iter().next()) {
            (Some((&b, _)), Some((&a, _))) => b < a,
            _ => false,
        }
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.bids.iter().next_back().map(|(&t, &size)| PriceLevel {
            price: ticks_to_price(t),
            size,
        })
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.asks.iter().next().map(|(&t, &size)| PriceLevel {
            price: ticks_to_price(t),
            size,
        })
    }

    pub fn mid_price(&self) -> Option<f64> {
        let b = self.best_bid()?;
        let a = self.best_ask()?;
        Some(0.5 * (b.price + a.price))
    }

    /// Volume-weighted micro-price:
    /// `micro = (P_bid * Q_ask + P_ask * Q_bid) / (Q_bid + Q_ask)`
    pub fn micro_price(&self) -> Option<f64> {
        let b = self.best_bid()?;
        let a = self.best_ask()?;
        let denom = b.size + a.size;
        if denom <= 0.0 {
            return Some(0.5 * (b.price + a.price));
        }
        Some((b.price * a.size + a.price * b.size) / denom)
    }

    pub fn spread_bps(&self) -> Option<f64> {
        let b = self.best_bid()?;
        let a = self.best_ask()?;
        let mid = 0.5 * (b.price + a.price);
        if mid <= 0.0 {
            return None;
        }
        Some(((a.price - b.price) / mid) * 10_000.0)
    }

    /// Order Book Imbalance across top `depth` levels:
    /// `OBI = (sum_bid_qty - sum_ask_qty) / (sum_bid_qty + sum_ask_qty)` in `[-1, 1]`.
    pub fn obi(&self, depth: usize) -> f64 {
        let bid_vol: f64 = self.bids.iter().rev().take(depth).map(|(_, &q)| q).sum();
        let ask_vol: f64 = self.asks.iter().take(depth).map(|(_, &q)| q).sum();
        let total = bid_vol + ask_vol;
        if total <= 0.0 {
            0.0
        } else {
            (bid_vol - ask_vol) / total
        }
    }

    pub fn top_levels(&self, depth: usize) -> (Vec<PriceLevel>, Vec<PriceLevel>) {
        let bids = self
            .bids
            .iter()
            .rev()
            .take(depth)
            .map(|(&t, &size)| PriceLevel {
                price: ticks_to_price(t),
                size,
            })
            .collect();
        let asks = self
            .asks
            .iter()
            .take(depth)
            .map(|(&t, &size)| PriceLevel {
                price: ticks_to_price(t),
                size,
            })
            .collect();
        (bids, asks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snapshot_and_metrics() {
        let mut book = OrderBook::new("BTC-USD");
        book.apply_snapshot(
            1,
            &[(100.0, 3.0), (99.5, 2.0)],
            &[(100.5, 1.0), (101.0, 4.0)],
        );

        assert!(book.is_valid());
        assert_eq!(book.best_bid().unwrap().price, 100.0);
        assert_eq!(book.best_ask().unwrap().price, 100.5);
        assert!((book.mid_price().unwrap() - 100.25).abs() < 1e-9);

        // micro_price = (100.0 * 1.0 + 100.5 * 3.0) / 4.0 = 401.5 / 4 = 100.375
        assert!((book.micro_price().unwrap() - 100.375).abs() < 1e-9);

        // OBI L1 = (3 - 1) / (3 + 1) = 0.5
        assert!((book.obi(1) - 0.5).abs() < 1e-9);
        // OBI L2 = (5 - 5) / 10 = 0.0
        assert!((book.obi(2) - 0.0).abs() < 1e-9);
    }

    #[test]
    fn test_update_removal_and_gap_detection() {
        let mut book = OrderBook::new("BTC-USD");
        book.apply_snapshot(10, &[(100.0, 2.0), (99.0, 5.0)], &[(101.0, 2.0)]);

        // Remove best bid at 100.0; sequence jumps from 10 to 13 -> gap
        let gap = book.apply_update(13, &[(Side::Bid, 100.0, 0.0)]);
        assert!(gap);
        assert_eq!(book.sequence_gaps, 1);
        assert_eq!(book.best_bid().unwrap().price, 99.0);
    }

    #[test]
    fn test_crossed_book_detection() {
        let mut book = OrderBook::new("BTC-USD");
        book.apply_snapshot(1, &[(101.0, 1.0)], &[(100.5, 1.0)]);
        assert!(!book.is_valid());
        assert_eq!(book.crossed_count, 1);
    }
}
