use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use clap::{Parser, ValueEnum};
use tokio::sync::{broadcast, mpsc, RwLock};
use tracing::{info, warn};

use orderflow_engine::book::OrderBook;
use orderflow_engine::feed::coinbase::{run_coinbase_feed, FeedMessage};
use orderflow_engine::feed::replay::{run_replay_feed, run_synthetic_feed};
use orderflow_engine::metrics::MetricsTracker;
use orderflow_engine::server::{run_server, AppState};
use orderflow_engine::signals::SignalEngine;
use orderflow_engine::storage::{NdjsonTickRecorder, ParquetSignalWriter};
use orderflow_engine::strategy::MicrostructureStrategy;
use orderflow_engine::types::{DashboardPayload, MarketEvent, TradeRecord};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Live,
    Synthetic,
    Replay,
}

#[derive(Debug, Parser)]
#[command(name = "orderflow-engine", about = "Real-time market microstructure & order-flow analytics engine")]
struct Args {
    #[arg(long, value_enum, default_value = "synthetic")]
    mode: Mode,

    #[arg(long, default_value = "BTC-USD")]
    symbol: String,

    #[arg(long, default_value = "../data")]
    output: PathBuf,

    /// Port for the live web dashboard server (0 = headless / disabled)
    #[arg(long, default_value_t = 8080)]
    port: u16,

    #[arg(long, default_value = "../web")]
    web_dir: PathBuf,

    #[arg(long)]
    replay_file: Option<PathBuf>,

    /// Replay speed multiplier (0.0 = max speed)
    #[arg(long, default_value_t = 1.0)]
    replay_speed: f64,

    /// Event interval in ms for synthetic mode (0 = max speed)
    #[arg(long, default_value_t = 150)]
    interval_ms: u64,

    /// Optional event cap for synthetic mode
    #[arg(long)]
    max_events: Option<u64>,

    /// Random seed for deterministic synthetic runs
    #[arg(long, default_value_t = 42)]
    seed: u64,

    /// Number of signal rows buffered before flushing a Parquet part file
    #[arg(long, default_value_t = 1000)]
    batch_size: usize,

    /// Also record raw MarketEvents to NDJSON for deterministic replay
    #[arg(long, default_value_t = false)]
    record_ticks: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();
    let mode_label = format!("{:?}", args.mode).to_lowercase();
    info!("Starting orderflow-engine in {mode_label} mode for {}", args.symbol);

    let (broadcast_tx, _) = broadcast::channel::<String>(256);
    let latest_state = Arc::new(RwLock::new(None::<DashboardPayload>));

    if args.port > 0 {
        let state = AppState {
            tx: broadcast_tx.clone(),
            latest: latest_state.clone(),
        };
        let web_dir = args.web_dir.clone();
        let port = args.port;
        tokio::spawn(async move {
            if let Err(e) = run_server(port, web_dir, state).await {
                warn!("Web server stopped: {e}");
            }
        });
    }

    let (feed_tx, mut feed_rx) = mpsc::channel::<FeedMessage>(4096);
    match args.mode {
        Mode::Live => {
            let sym = args.symbol.clone();
            tokio::spawn(async move { run_coinbase_feed(sym, feed_tx).await });
        }
        Mode::Synthetic => {
            let sym = args.symbol.clone();
            let interval = args.interval_ms;
            let max_ev = args.max_events;
            let seed = args.seed;
            tokio::spawn(async move {
                run_synthetic_feed(sym, interval, max_ev, seed, feed_tx).await;
            });
        }
        Mode::Replay => {
            let path = args
                .replay_file
                .clone()
                .expect("--replay-file is required in replay mode");
            let speed = args.replay_speed;
            tokio::spawn(async move { run_replay_feed(path, speed, feed_tx).await });
        }
    }

    let mut book = OrderBook::new(args.symbol.clone());
    let mut signals = SignalEngine::default_crypto();
    let mut strategy = MicrostructureStrategy::default_btc();
    let mut metrics = MetricsTracker::new(mode_label, 2000);
    let mut parquet_writer = ParquetSignalWriter::new(&args.output, &args.symbol, args.batch_size)?;
    let mut tick_recorder = if args.record_ticks {
        Some(NdjsonTickRecorder::new(&args.output, &args.symbol)?)
    } else {
        None
    };

    let mut recent_trades: VecDeque<TradeRecord> = VecDeque::with_capacity(30);
    let mut last_broadcast = Instant::now() - Duration::from_secs(1);
    let broadcast_interval = Duration::from_millis(80);

    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("Received Ctrl+C, flushing buffers and shutting down...");
                break;
            }
            maybe_msg = feed_rx.recv() => {
                let Some(msg) = maybe_msg else {
                    info!("Feed channel closed, flushing buffers...");
                    break;
                };

                match msg {
                    FeedMessage::Reconnected => {
                        metrics.connected = true;
                        metrics.reconnects += 1;
                    }
                    FeedMessage::Disconnected => {
                        metrics.connected = false;
                    }
                    FeedMessage::Event(ev) => {
                        let t0 = Instant::now();
                        metrics.connected = true;
                        metrics.messages_processed += 1;

                        if let Some(rec) = tick_recorder.as_mut() {
                            let _ = rec.record(&ev);
                        }

                        let ts_ms = ev.timestamp_ms();
                        let mut book_changed = false;

                        match ev {
                            MarketEvent::L2Snapshot { sequence, bids, asks, .. } => {
                                book.apply_snapshot(sequence, &bids, &asks);
                                metrics.l2_updates += 1;
                                book_changed = true;
                            }
                            MarketEvent::L2Update { sequence, changes, .. } => {
                                let gap = book.apply_update(sequence, &changes);
                                if gap {
                                    warn!("Sequence gap detected at seq={sequence}");
                                }
                                metrics.l2_updates += 1;
                                book_changed = true;
                            }
                            MarketEvent::Trade { timestamp_ms, trade_id, side, price, size, .. } => {
                                signals.on_trade(side, size);
                                metrics.trades += 1;
                                if recent_trades.len() == 30 {
                                    recent_trades.pop_front();
                                }
                                recent_trades.push_back(TradeRecord {
                                    timestamp_ms,
                                    trade_id,
                                    side,
                                    price,
                                    size,
                                });
                            }
                        }

                        let elapsed_ns = t0.elapsed().as_nanos() as u64;
                        metrics.record_latency_ns(elapsed_ns);
                        let elapsed_us = elapsed_ns as f64 / 1_000.0;

                        if book_changed {
                            if let Some(snap) = signals.on_book_update(&book, ts_ms, elapsed_us) {
                                let strat_stats = strategy.on_signal(&snap);
                                parquet_writer.push(snap.clone())?;

                                if args.port > 0 && last_broadcast.elapsed() >= broadcast_interval {
                                    last_broadcast = Instant::now();
                                    let (bids, asks) = book.top_levels(10);
                                    let payload = DashboardPayload {
                                        signal: snap,
                                        bids,
                                        asks,
                                        recent_trades: recent_trades.iter().rev().cloned().collect(),
                                        latency: metrics.latency_summary(),
                                        health: metrics.feed_health(book.sequence_gaps, book.crossed_count),
                                        strategy: strat_stats,
                                    };
                                    if let Ok(json) = serde_json::to_string(&payload) {
                                        let _ = broadcast_tx.send(json);
                                    }
                                    *latest_state.write().await = Some(payload);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    parquet_writer.flush()?;
    if let Some(mut rec) = tick_recorder {
        rec.flush()?;
    }

    let lat = metrics.latency_summary();
    info!(
        "Session summary: msgs={} l2={} trades={} gaps={} | latency p50={:.2}us p99={:.2}us max={:.2}us",
        metrics.messages_processed,
        metrics.l2_updates,
        metrics.trades,
        book.sequence_gaps,
        lat.p50_us,
        lat.p99_us,
        lat.max_us,
    );

    Ok(())
}
