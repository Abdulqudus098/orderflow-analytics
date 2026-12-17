use std::collections::VecDeque;

use crate::book::OrderBook;
use crate::types::{PriceLevel, SignalSnapshot, TradeSide};

/// Streaming microstructure feature engine computing:
/// - OBI (L1, L5, L10)
/// - OFI (Cont, Kukanov & Stoikov, 2014) over a rolling window
/// - TFI (Trade Flow Imbalance) over a rolling trade window
/// - VPIN (Volume-Synchronized Probability of Informed Trading)
/// - Realized Volatility (rolling log-return volatility in bps)
#[derive(Debug, Clone)]
pub struct SignalEngine {
    // Previous top-of-book for Cont-Kukanov-Stoikov OFI
    prev_bid: Option<PriceLevel>,
    prev_ask: Option<PriceLevel>,
    ofi_window: VecDeque<f64>,
    ofi_sum: f64,
    ofi_capacity: usize,

    // Rolling signed trades for TFI
    trade_window: VecDeque<(TradeSide, f64)>,
    buy_vol_sum: f64,
    sell_vol_sum: f64,
    trade_capacity: usize,

    // Volume-synchronized buckets for VPIN
    vpin_bucket_vol: f64,
    vpin_curr_buy: f64,
    vpin_curr_sell: f64,
    vpin_buckets: VecDeque<f64>,
    vpin_bucket_sum: f64,
    vpin_num_buckets: usize,

    // Rolling squared log returns for Realized Volatility
    prev_mid: Option<f64>,
    sq_ret_window: VecDeque<f64>,
    sq_ret_sum: f64,
    vol_capacity: usize,
}

impl SignalEngine {
    pub fn new(
        ofi_capacity: usize,
        trade_capacity: usize,
        vpin_bucket_vol: f64,
        vpin_num_buckets: usize,
        vol_capacity: usize,
    ) -> Self {
        Self {
            prev_bid: None,
            prev_ask: None,
            ofi_window: VecDeque::with_capacity(ofi_capacity),
            ofi_sum: 0.0,
            ofi_capacity: ofi_capacity.max(1),
            trade_window: VecDeque::with_capacity(trade_capacity),
            buy_vol_sum: 0.0,
            sell_vol_sum: 0.0,
            trade_capacity: trade_capacity.max(1),
            vpin_bucket_vol: vpin_bucket_vol.max(1e-6),
            vpin_curr_buy: 0.0,
            vpin_curr_sell: 0.0,
            vpin_buckets: VecDeque::with_capacity(vpin_num_buckets),
            vpin_bucket_sum: 0.0,
            vpin_num_buckets: vpin_num_buckets.max(1),
            prev_mid: None,
            sq_ret_window: VecDeque::with_capacity(vol_capacity),
            sq_ret_sum: 0.0,
            vol_capacity: vol_capacity.max(1),
        }
    }

    pub fn default_crypto() -> Self {
        Self::new(50, 100, 2.0, 20, 100)
    }

    /// Update trade-driven features (TFI and VPIN).
    pub fn on_trade(&mut self, side: TradeSide, size: f64) {
        if size <= 0.0 {
            return;
        }

        // Update TFI rolling window
        if self.trade_window.len() == self.trade_capacity {
            if let Some((old_side, old_sz)) = self.trade_window.pop_front() {
                match old_side {
                    TradeSide::Buy => self.buy_vol_sum = (self.buy_vol_sum - old_sz).max(0.0),
                    TradeSide::Sell => self.sell_vol_sum = (self.sell_vol_sum - old_sz).max(0.0),
                }
            }
        }
        self.trade_window.push_back((side, size));
        match side {
            TradeSide::Buy => self.buy_vol_sum += size,
            TradeSide::Sell => self.sell_vol_sum += size,
        }

        // Update VPIN volume buckets
        let mut remaining = size;
        while remaining > 0.0 {
            let filled = self.vpin_curr_buy + self.vpin_curr_sell;
            let space = (self.vpin_bucket_vol - filled).max(0.0);
            let take = remaining.min(space);
            match side {
                TradeSide::Buy => self.vpin_curr_buy += take,
                TradeSide::Sell => self.vpin_curr_sell += take,
            }
            remaining -= take;

            if (self.vpin_curr_buy + self.vpin_curr_sell) >= self.vpin_bucket_vol - 1e-12 {
                let imbalance = (self.vpin_curr_buy - self.vpin_curr_sell).abs() / self.vpin_bucket_vol;
                if self.vpin_buckets.len() == self.vpin_num_buckets {
                    if let Some(old) = self.vpin_buckets.pop_front() {
                        self.vpin_bucket_sum = (self.vpin_bucket_sum - old).max(0.0);
                    }
                }
                self.vpin_buckets.push_back(imbalance);
                self.vpin_bucket_sum += imbalance;
                self.vpin_curr_buy = 0.0;
                self.vpin_curr_sell = 0.0;
            }
        }
    }

    /// Update book-driven features (OFI, Realized Vol) and produce a `SignalSnapshot`.
    pub fn on_book_update(
        &mut self,
        book: &OrderBook,
        timestamp_ms: i64,
        tick_to_signal_us: f64,
    ) -> Option<SignalSnapshot> {
        if !book.is_valid() {
            return None;
        }
        let best_bid = book.best_bid()?;
        let best_ask = book.best_ask()?;
        let mid_price = book.mid_price()?;
        let micro_price = book.micro_price()?;
        let spread_bps = book.spread_bps()?;

        // Cont-Kukanov-Stoikov OFI increment
        if let (Some(pb), Some(pa)) = (self.prev_bid, self.prev_ask) {
            let delta_w = if best_bid.price > pb.price {
                best_bid.size
            } else if (best_bid.price - pb.price).abs() < 1e-12 {
                best_bid.size - pb.size
            } else {
                -pb.size
            };

            let delta_v = if best_ask.price < pa.price {
                best_ask.size
            } else if (best_ask.price - pa.price).abs() < 1e-12 {
                best_ask.size - pa.size
            } else {
                -pa.size
            };

            let e_n = delta_w - delta_v;
            if self.ofi_window.len() == self.ofi_capacity {
                if let Some(old) = self.ofi_window.pop_front() {
                    self.ofi_sum -= old;
                }
            }
            self.ofi_window.push_back(e_n);
            self.ofi_sum += e_n;
        }
        self.prev_bid = Some(best_bid);
        self.prev_ask = Some(best_ask);

        // Realized Volatility from log mid-price returns
        if let Some(prev_m) = self.prev_mid {
            if prev_m > 0.0 && mid_price > 0.0 {
                let r = (mid_price / prev_m).ln();
                let sq = r * r;
                if self.sq_ret_window.len() == self.vol_capacity {
                    if let Some(old) = self.sq_ret_window.pop_front() {
                        self.sq_ret_sum = (self.sq_ret_sum - old).max(0.0);
                    }
                }
                self.sq_ret_window.push_back(sq);
                self.sq_ret_sum += sq;
            }
        }
        self.prev_mid = Some(mid_price);

        Some(SignalSnapshot {
            timestamp_ms,
            symbol: book.symbol.clone(),
            best_bid: best_bid.price,
            best_ask: best_ask.price,
            best_bid_size: best_bid.size,
            best_ask_size: best_ask.size,
            mid_price,
            micro_price,
            spread_bps,
            obi_l1: book.obi(1),
            obi_l5: book.obi(5),
            obi_l10: book.obi(10),
            ofi: self.ofi_sum,
            tfi: self.tfi(),
            vpin: self.vpin(),
            realized_vol_bps: self.sq_ret_sum.sqrt() * 10_000.0,
            tick_to_signal_us,
        })
    }

    pub fn tfi(&self) -> f64 {
        let total = self.buy_vol_sum + self.sell_vol_sum;
        if total <= 0.0 {
            0.0
        } else {
            (self.buy_vol_sum - self.sell_vol_sum) / total
        }
    }

    pub fn vpin(&self) -> f64 {
        if !self.vpin_buckets.is_empty() {
            (self.vpin_bucket_sum / self.vpin_buckets.len() as f64).clamp(0.0, 1.0)
        } else {
            let filled = self.vpin_curr_buy + self.vpin_curr_sell;
            if filled <= 0.0 {
                0.0
            } else {
                ((self.vpin_curr_buy - self.vpin_curr_sell).abs() / filled).clamp(0.0, 1.0)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Side;

    #[test]
    fn test_ofi_positive_on_bid_improvement() {
        let mut book = OrderBook::new("BTC-USD");
        let mut engine = SignalEngine::new(10, 10, 1.0, 5, 10);

        book.apply_snapshot(1, &[(100.0, 2.0)], &[(101.0, 2.0)]);
        let s1 = engine.on_book_update(&book, 1000, 1.0).unwrap();
        assert_eq!(s1.ofi, 0.0);

        // Bid improves to 100.5 with size 3.0 -> delta_w = +3.0, delta_v = 0 -> OFI = +3.0
        book.apply_update(2, &[(Side::Bid, 100.5, 3.0)]);
        let s2 = engine.on_book_update(&book, 1001, 1.0).unwrap();
        assert!((s2.ofi - 3.0).abs() < 1e-9);
    }

    #[test]
    fn test_tfi_and_vpin() {
        let mut engine = SignalEngine::new(10, 10, 2.0, 4, 10);
        // Bucket 1: 2.0 buys -> imbalance = 1.0
        engine.on_trade(TradeSide::Buy, 2.0);
        assert!((engine.tfi() - 1.0).abs() < 1e-9);
        assert!((engine.vpin() - 1.0).abs() < 1e-9);

        // Bucket 2: 1.0 buy + 1.0 sell -> imbalance = 0.0; mean VPIN = 0.5
        engine.on_trade(TradeSide::Buy, 1.0);
        engine.on_trade(TradeSide::Sell, 1.0);
        assert!((engine.vpin() - 0.5).abs() < 1e-9);
        // TFI = (3 - 1) / 4 = 0.5
        assert!((engine.tfi() - 0.5).abs() < 1e-9);
    }
}
