use serde::{Deserialize, Serialize};

/// Fixed-point scaling factor (1e8 = satoshi precision) to avoid floating-point
/// map keys in the L2 order book.
pub const PRICE_SCALE: f64 = 100_000_000.0;

#[inline]
pub fn price_to_ticks(price: f64) -> i64 {
    (price * PRICE_SCALE).round() as i64
}

#[inline]
pub fn ticks_to_price(ticks: i64) -> f64 {
    (ticks as f64) / PRICE_SCALE
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Bid,
    Ask,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TradeSide {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price: f64,
    pub size: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TradeRecord {
    pub timestamp_ms: i64,
    pub trade_id: u64,
    pub side: TradeSide,
    pub price: f64,
    pub size: f64,
}

/// Normalized market data event produced by live exchange feeds, replay files,
/// or the synthetic order-flow generator.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MarketEvent {
    L2Snapshot {
        symbol: String,
        timestamp_ms: i64,
        sequence: u64,
        bids: Vec<(f64, f64)>,
        asks: Vec<(f64, f64)>,
    },
    L2Update {
        symbol: String,
        timestamp_ms: i64,
        sequence: u64,
        changes: Vec<(Side, f64, f64)>,
    },
    Trade {
        symbol: String,
        timestamp_ms: i64,
        trade_id: u64,
        side: TradeSide,
        price: f64,
        size: f64,
    },
}

impl MarketEvent {
    pub fn timestamp_ms(&self) -> i64 {
        match self {
            MarketEvent::L2Snapshot { timestamp_ms, .. }
            | MarketEvent::L2Update { timestamp_ms, .. }
            | MarketEvent::Trade { timestamp_ms, .. } => *timestamp_ms,
        }
    }
}

/// Computed microstructure feature vector emitted on each market update.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SignalSnapshot {
    pub timestamp_ms: i64,
    pub symbol: String,
    pub best_bid: f64,
    pub best_ask: f64,
    pub best_bid_size: f64,
    pub best_ask_size: f64,
    pub mid_price: f64,
    pub micro_price: f64,
    pub spread_bps: f64,
    pub obi_l1: f64,
    pub obi_l5: f64,
    pub obi_l10: f64,
    pub ofi: f64,
    pub tfi: f64,
    pub vpin: f64,
    pub realized_vol_bps: f64,
    pub tick_to_signal_us: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LatencySummary {
    pub samples: usize,
    pub p50_us: f64,
    pub p95_us: f64,
    pub p99_us: f64,
    pub max_us: f64,
    pub mean_us: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FeedHealth {
    pub mode: String,
    pub connected: bool,
    pub messages_processed: u64,
    pub l2_updates: u64,
    pub trades: u64,
    pub sequence_gaps: u64,
    pub reconnects: u64,
    pub crossed_books: u64,
    pub msgs_per_sec: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StrategyStats {
    pub inventory: f64,
    pub avg_entry_price: f64,
    pub realized_pnl_usd: f64,
    pub unrealized_pnl_usd: f64,
    pub total_pnl_usd: f64,
    pub max_drawdown_usd: f64,
    pub trades: u64,
    pub win_rate: f64,
    pub vpin_gated: bool,
    pub vpin_blocks: u64,
}

/// Payload broadcast over WebSocket to the live browser dashboard.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardPayload {
    pub signal: SignalSnapshot,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
    pub recent_trades: Vec<TradeRecord>,
    pub latency: LatencySummary,
    pub health: FeedHealth,
    pub strategy: StrategyStats,
}
