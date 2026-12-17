use crate::types::{SignalSnapshot, StrategyStats};

/// Real-time microstructure paper-trading simulator with VPIN toxicity gating.
///
/// - Computes a composite directional score from OBI (L5) and normalized OFI.
/// - Pauses new risk-taking when `vpin > vpin_cutoff` (adverse-selection shield).
/// - Executes simulated taker/maker fills against best bid/ask with configurable fees.
#[derive(Debug, Clone)]
pub struct MicrostructureStrategy {
    pub obi_threshold: f64,
    pub vpin_cutoff: f64,
    pub max_inventory: f64,
    pub order_size: f64,
    pub fee_bps: f64,

    inventory: f64,
    avg_entry_price: f64,
    realized_pnl_usd: f64,
    peak_pnl_usd: f64,
    max_drawdown_usd: f64,
    trades: u64,
    winning_trades: u64,
    vpin_blocks: u64,
    last_trade_ms: i64,
    cooldown_ms: i64,
}

impl MicrostructureStrategy {
    pub fn default_btc() -> Self {
        Self {
            obi_threshold: 0.28,
            vpin_cutoff: 0.68,
            max_inventory: 0.05,
            order_size: 0.01,
            fee_bps: 0.5, // 0.5 bps VIP/maker-blended fee
            inventory: 0.0,
            avg_entry_price: 0.0,
            realized_pnl_usd: 0.0,
            peak_pnl_usd: 0.0,
            max_drawdown_usd: 0.0,
            trades: 0,
            winning_trades: 0,
            vpin_blocks: 0,
            last_trade_ms: 0,
            cooldown_ms: 400,
        }
    }

    pub fn on_signal(&mut self, snap: &SignalSnapshot) -> StrategyStats {
        let vpin_gated = snap.vpin >= self.vpin_cutoff;
        let composite = 0.65 * snap.obi_l5 + 0.35 * (snap.ofi / 10.0).tanh();

        if snap.timestamp_ms - self.last_trade_ms >= self.cooldown_ms {
            if vpin_gated {
                if composite.abs() >= self.obi_threshold {
                    self.vpin_blocks += 1;
                }
                // Flatten inventory defensively during toxic flow
                if self.inventory > 1e-9 {
                    self.execute_fill(-self.inventory, snap.best_bid, snap.timestamp_ms);
                } else if self.inventory < -1e-9 {
                    self.execute_fill(-self.inventory, snap.best_ask, snap.timestamp_ms);
                }
            } else if composite >= self.obi_threshold && self.inventory + self.order_size <= self.max_inventory + 1e-9 {
                // Buy at micro-improved bid/ask
                self.execute_fill(self.order_size, snap.best_ask, snap.timestamp_ms);
            } else if composite <= -self.obi_threshold && self.inventory - self.order_size >= -self.max_inventory - 1e-9 {
                self.execute_fill(-self.order_size, snap.best_bid, snap.timestamp_ms);
            }
        }

        let unrealized = if self.inventory.abs() > 1e-9 {
            self.inventory * (snap.mid_price - self.avg_entry_price)
        } else {
            0.0
        };
        let total_pnl = self.realized_pnl_usd + unrealized;
        if total_pnl > self.peak_pnl_usd {
            self.peak_pnl_usd = total_pnl;
        }
        let dd = self.peak_pnl_usd - total_pnl;
        if dd > self.max_drawdown_usd {
            self.max_drawdown_usd = dd;
        }

        let win_rate = if self.trades > 0 {
            self.winning_trades as f64 / self.trades as f64
        } else {
            0.0
        };

        StrategyStats {
            inventory: self.inventory,
            avg_entry_price: self.avg_entry_price,
            realized_pnl_usd: self.realized_pnl_usd,
            unrealized_pnl_usd: unrealized,
            total_pnl_usd: total_pnl,
            max_drawdown_usd: self.max_drawdown_usd,
            trades: self.trades,
            win_rate,
            vpin_gated,
            vpin_blocks: self.vpin_blocks,
        }
    }

    fn execute_fill(&mut self, qty: f64, fill_price: f64, ts_ms: i64) {
        if qty.abs() < 1e-12 {
            return;
        }
        let fee = qty.abs() * fill_price * (self.fee_bps / 10_000.0);
        self.realized_pnl_usd -= fee;
        self.last_trade_ms = ts_ms;

        // Check if reducing or flipping existing position
        if self.inventory.abs() > 1e-12 && self.inventory.signum() != qty.signum() {
            let close_qty = self.inventory.abs().min(qty.abs());
            let trade_pnl = close_qty * (fill_price - self.avg_entry_price) * self.inventory.signum();
            self.realized_pnl_usd += trade_pnl;
            self.trades += 1;
            if trade_pnl > fee {
                self.winning_trades += 1;
            }
            let new_inv = self.inventory + qty;
            if new_inv.abs() < 1e-12 {
                self.inventory = 0.0;
                self.avg_entry_price = 0.0;
            } else if new_inv.signum() != self.inventory.signum() {
                self.inventory = new_inv;
                self.avg_entry_price = fill_price;
            } else {
                self.inventory = new_inv;
            }
        } else {
            // Adding to existing position
            let prev_notional = self.inventory.abs() * self.avg_entry_price;
            let add_notional = qty.abs() * fill_price;
            self.inventory += qty;
            self.avg_entry_price = (prev_notional + add_notional) / self.inventory.abs();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mock_snap(ts: i64, bid: f64, ask: f64, obi5: f64, vpin: f64) -> SignalSnapshot {
        SignalSnapshot {
            timestamp_ms: ts,
            symbol: "BTC-USD".into(),
            best_bid: bid,
            best_ask: ask,
            best_bid_size: 1.0,
            best_ask_size: 1.0,
            mid_price: 0.5 * (bid + ask),
            micro_price: 0.5 * (bid + ask),
            spread_bps: 1.0,
            obi_l1: obi5,
            obi_l5: obi5,
            obi_l10: obi5,
            ofi: obi5 * 5.0,
            tfi: obi5,
            vpin,
            realized_vol_bps: 2.0,
            tick_to_signal_us: 1.0,
        }
    }

    #[test]
    fn test_vpin_gate_flattens_position() {
        let mut strat = MicrostructureStrategy::default_btc();
        let s1 = strat.on_signal(&mock_snap(1000, 100.0, 100.5, 0.8, 0.2));
        assert!(s1.inventory > 0.0);

        // VPIN spikes above cutoff -> should flatten defensively
        let s2 = strat.on_signal(&mock_snap(2000, 102.0, 102.5, 0.8, 0.85));
        assert!(s2.vpin_gated);
        assert!(s2.inventory.abs() < 1e-9);
        assert!(s2.realized_pnl_usd > 0.0);
    }
}
