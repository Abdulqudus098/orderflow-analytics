use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::time::Duration;

use chrono::Utc;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::feed::coinbase::FeedMessage;
use crate::types::{MarketEvent, Side, TradeSide};

/// Deterministic NDJSON tick replay engine.
/// Set `speed <= 0.0` to replay as fast as possible (for benchmarking / batch research).
pub async fn run_replay_feed(path: PathBuf, speed: f64, tx: mpsc::Sender<FeedMessage>) {
    info!("Starting deterministic replay from {:?} (speed={}x)", path, speed);
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) => {
            warn!("Failed to open replay file {:?}: {e}", path);
            return;
        }
    };

    let reader = BufReader::new(file);
    let mut prev_ts: Option<i64> = None;
    let mut count: u64 = 0;

    for line_res in reader.lines() {
        let Ok(line) = line_res else { continue };
        if line.trim().is_empty() {
            continue;
        }
        let Ok(event) = serde_json::from_str::<MarketEvent>(&line) else {
            continue;
        };

        if speed > 0.0 {
            let ts = event.timestamp_ms();
            if let Some(prev) = prev_ts {
                let delta_ms = (ts - prev).clamp(0, 2_000) as f64;
                let sleep_ms = (delta_ms / speed) as u64;
                if sleep_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(sleep_ms)).await;
                }
            }
            prev_ts = Some(ts);
        }

        count += 1;
        if tx.send(FeedMessage::Event(event)).await.is_err() {
            return;
        }
    }

    info!("Replay complete: emitted {count} events");
}

/// Realistic synthetic market microstructure generator.
/// Models a latent informed order-flow pressure state `alpha` (OU process) that
/// drives both order book imbalance (OBI/OFI), aggressive trade arrivals (TFI/VPIN),
/// and short-horizon mid-price drift.
pub async fn run_synthetic_feed(
    symbol: String,
    interval_ms: u64,
    max_events: Option<u64>,
    seed: u64,
    tx: mpsc::Sender<FeedMessage>,
) {
    info!(
        "Starting synthetic microstructure feed for {symbol} (interval={}ms, seed={})",
        interval_ms, seed
    );

    let mut rng = StdRng::seed_from_u64(seed);
    let mut mid: f64 = 95_000.0;
    let tick: f64 = 0.50;
    let mut alpha: f64 = 0.0; // latent informed-flow pressure in [-1, 1]
    let mut seq: u64 = 1;
    let mut trade_id: u64 = 1;
    let mut sim_ts_ms: i64 = Utc::now().timestamp_millis();

    let build_levels = |mid_p: f64, alpha_p: f64, rng: &mut StdRng| -> (Vec<(f64, f64)>, Vec<(f64, f64)>) {
        let best_bid = ((mid_p - tick * 0.5) / tick).floor() * tick;
        let best_ask = best_bid + tick;
        let mut bids = Vec::with_capacity(15);
        let mut asks = Vec::with_capacity(15);

        for lvl in 0..15 {
            let bp = best_bid - (lvl as f64) * tick;
            let ap = best_ask + (lvl as f64) * tick;
            let base = 0.6 + (lvl as f64) * 0.25;
            let bid_tilt = (1.0 + 0.65 * alpha_p).clamp(0.2, 2.5);
            let ask_tilt = (1.0 - 0.65 * alpha_p).clamp(0.2, 2.5);
            let b_sz = (base * bid_tilt * rng.gen_range(0.5..1.6)).max(0.02);
            let a_sz = (base * ask_tilt * rng.gen_range(0.5..1.6)).max(0.02);
            bids.push((bp, (b_sz * 1000.0).round() / 1000.0));
            asks.push((ap, (a_sz * 1000.0).round() / 1000.0));
        }
        (bids, asks)
    };

    let (init_bids, init_asks) = build_levels(mid, alpha, &mut rng);
    if tx
        .send(FeedMessage::Event(MarketEvent::L2Snapshot {
            symbol: symbol.clone(),
            timestamp_ms: sim_ts_ms,
            sequence: seq,
            bids: init_bids,
            asks: init_asks,
        }))
        .await
        .is_err()
    {
        return;
    }

    let mut emitted: u64 = 1;
    loop {
        if let Some(limit) = max_events {
            if emitted >= limit {
                info!("Synthetic feed reached max_events={limit}");
                break;
            }
        }

        if interval_ms > 0 {
            tokio::time::sleep(Duration::from_millis(interval_ms)).await;
            sim_ts_ms = Utc::now().timestamp_millis();
        } else {
            sim_ts_ms += 100; // 100ms logical step in fast batch mode
        }

        // Mean-reverting latent informed flow + occasional regime shock
        let shock: f64 = if rng.gen_bool(0.03) {
            rng.gen_range(-0.9..0.9)
        } else {
            rng.gen_range(-0.18..0.18)
        };
        alpha = (0.94 * alpha + shock).clamp(-1.0, 1.0);

        // Mid-price drifts with lagged alpha + microstructure noise
        let drift = alpha * 0.45 + rng.gen_range(-0.55..0.55);
        mid = (mid + drift).max(1_000.0);

        seq += 1;
        let (bids, asks) = build_levels(mid, alpha, &mut rng);
        // Send full top-15 snapshot every 25 ticks or incremental updates otherwise
        let ev = if seq % 25 == 0 {
            MarketEvent::L2Snapshot {
                symbol: symbol.clone(),
                timestamp_ms: sim_ts_ms,
                sequence: seq,
                bids,
                asks,
            }
        } else {
            let mut changes = Vec::with_capacity(12);
            for (p, q) in bids.into_iter().take(6) {
                changes.push((Side::Bid, p, q));
            }
            for (p, q) in asks.into_iter().take(6) {
                changes.push((Side::Ask, p, q));
            }
            MarketEvent::L2Update {
                symbol: symbol.clone(),
                timestamp_ms: sim_ts_ms,
                sequence: seq,
                changes,
            }
        };

        if tx.send(FeedMessage::Event(ev)).await.is_err() {
            return;
        }
        emitted += 1;

        // Emit correlated aggressive trade ~60% of ticks
        if rng.gen_bool(0.60) {
            trade_id += 1;
            let buy_prob = (0.5 + 0.35 * alpha).clamp(0.1, 0.9);
            let side = if rng.gen_bool(buy_prob) {
                TradeSide::Buy
            } else {
                TradeSide::Sell
            };
            let trade_price = match side {
                TradeSide::Buy => ((mid + tick * 0.5) / tick).ceil() * tick,
                TradeSide::Sell => ((mid - tick * 0.5) / tick).floor() * tick,
            };
            let size = (rng.gen_range(0.02..0.85) * (1.0 + alpha.abs()) * 1000.0).round() / 1000.0;
            let trade_ev = MarketEvent::Trade {
                symbol: symbol.clone(),
                timestamp_ms: sim_ts_ms,
                trade_id,
                side,
                price: trade_price,
                size,
            };
            if tx.send(FeedMessage::Event(trade_ev)).await.is_err() {
                return;
            }
            emitted += 1;
        }
    }
}
