use std::time::Duration;

use chrono::{DateTime, Utc};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{info, warn};

use crate::types::{MarketEvent, Side, TradeSide};

const COINBASE_WS_URL: &str = "wss://advanced-trade-ws.coinbase.com";

#[derive(Debug, Clone)]
pub enum FeedMessage {
    Event(MarketEvent),
    Reconnected,
    Disconnected,
}

/// Connects to Coinbase Advanced Trade public WebSocket (no API key required),
/// subscribing to `level2` and `market_trades` channels with exponential-backoff reconnect.
pub async fn run_coinbase_feed(symbol: String, tx: mpsc::Sender<FeedMessage>) {
    let mut backoff_ms: u64 = 500;
    let mut attempt: u64 = 0;

    loop {
        attempt += 1;
        info!("Connecting to Coinbase WebSocket ({COINBASE_WS_URL}) for {symbol} (attempt {attempt})");

        match connect_async(COINBASE_WS_URL).await {
            Ok((ws_stream, _)) => {
                info!("Connected to Coinbase WebSocket for {symbol}");
                backoff_ms = 500;
                if attempt > 1 {
                    let _ = tx.send(FeedMessage::Reconnected).await;
                }

                let (mut write, mut read) = ws_stream.split();

                let sub_l2 = json!({
                    "type": "subscribe",
                    "product_ids": [symbol],
                    "channel": "level2"
                });
                let sub_trades = json!({
                    "type": "subscribe",
                    "product_ids": [symbol],
                    "channel": "market_trades"
                });

                if write.send(Message::Text(sub_l2.to_string())).await.is_err()
                    || write.send(Message::Text(sub_trades.to_string())).await.is_err()
                {
                    warn!("Failed to send Coinbase subscribe messages");
                    let _ = tx.send(FeedMessage::Disconnected).await;
                    tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
                    backoff_ms = (backoff_ms * 2).min(30_000);
                    continue;
                }

                while let Some(msg_res) = read.next().await {
                    match msg_res {
                        Ok(Message::Text(text)) => {
                            for ev in parse_coinbase_message(&text, &symbol) {
                                if tx.send(FeedMessage::Event(ev)).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Ok(Message::Ping(payload)) => {
                            let _ = write.send(Message::Pong(payload)).await;
                        }
                        Ok(Message::Close(_)) => {
                            warn!("Coinbase WebSocket closed by server");
                            break;
                        }
                        Err(e) => {
                            warn!("Coinbase WebSocket read error: {e}");
                            break;
                        }
                        _ => {}
                    }
                }
                let _ = tx.send(FeedMessage::Disconnected).await;
            }
            Err(e) => {
                warn!("Coinbase WebSocket connect error: {e}");
                let _ = tx.send(FeedMessage::Disconnected).await;
            }
        }

        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        backoff_ms = (backoff_ms * 2).min(30_000);
    }
}

fn parse_timestamp_ms(v: Option<&str>) -> i64 {
    v.and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.timestamp_millis())
        .unwrap_or_else(|| Utc::now().timestamp_millis())
}

pub fn parse_coinbase_message(text: &str, default_symbol: &str) -> Vec<MarketEvent> {
    let mut out = Vec::new();
    let Ok(root) = serde_json::from_str::<Value>(text) else {
        return out;
    };

    let channel = root.get("channel").and_then(Value::as_str).unwrap_or("");
    let seq = root.get("sequence_num").and_then(Value::as_u64).unwrap_or(0);
    let ts_ms = parse_timestamp_ms(root.get("timestamp").and_then(Value::as_str));

    let Some(events) = root.get("events").and_then(Value::as_array) else {
        return out;
    };

    match channel {
        "l2_data" => {
            for ev in events {
                let ev_type = ev.get("type").and_then(Value::as_str).unwrap_or("");
                let symbol = ev
                    .get("product_id")
                    .and_then(Value::as_str)
                    .unwrap_or(default_symbol)
                    .to_string();
                let Some(updates) = ev.get("updates").and_then(Value::as_array) else {
                    continue;
                };

                if ev_type == "snapshot" {
                    let mut bids = Vec::new();
                    let mut asks = Vec::new();
                    for u in updates {
                        let side = u.get("side").and_then(Value::as_str).unwrap_or("");
                        let price = u
                            .get("price_level")
                            .and_then(Value::as_str)
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0);
                        let qty = u
                            .get("new_quantity")
                            .and_then(Value::as_str)
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0);
                        match side {
                            "bid" => bids.push((price, qty)),
                            "offer" | "ask" => asks.push((price, qty)),
                            _ => {}
                        }
                    }
                    out.push(MarketEvent::L2Snapshot {
                        symbol,
                        timestamp_ms: ts_ms,
                        sequence: seq,
                        bids,
                        asks,
                    });
                } else if ev_type == "update" {
                    let mut changes = Vec::with_capacity(updates.len());
                    for u in updates {
                        let side = match u.get("side").and_then(Value::as_str).unwrap_or("") {
                            "bid" => Side::Bid,
                            "offer" | "ask" => Side::Ask,
                            _ => continue,
                        };
                        let price = u
                            .get("price_level")
                            .and_then(Value::as_str)
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0);
                        let qty = u
                            .get("new_quantity")
                            .and_then(Value::as_str)
                            .and_then(|s| s.parse::<f64>().ok())
                            .unwrap_or(0.0);
                        changes.push((side, price, qty));
                    }
                    if !changes.is_empty() {
                        out.push(MarketEvent::L2Update {
                            symbol,
                            timestamp_ms: ts_ms,
                            sequence: seq,
                            changes,
                        });
                    }
                }
            }
        }
        "market_trades" => {
            for ev in events {
                let Some(trades) = ev.get("trades").and_then(Value::as_array) else {
                    continue;
                };
                for t in trades {
                    let symbol = t
                        .get("product_id")
                        .and_then(Value::as_str)
                        .unwrap_or(default_symbol)
                        .to_string();
                    let trade_id = t
                        .get("trade_id")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    let price = t
                        .get("price")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);
                    let size = t
                        .get("size")
                        .and_then(Value::as_str)
                        .and_then(|s| s.parse::<f64>().ok())
                        .unwrap_or(0.0);
                    // Coinbase reports taker side ("BUY" or "SELL")
                    let side = match t.get("side").and_then(Value::as_str).unwrap_or("") {
                        "BUY" | "buy" => TradeSide::Buy,
                        _ => TradeSide::Sell,
                    };
                    let trade_ts = parse_timestamp_ms(t.get("time").and_then(Value::as_str));
                    if price > 0.0 && size > 0.0 {
                        out.push(MarketEvent::Trade {
                            symbol,
                            timestamp_ms: trade_ts,
                            trade_id,
                            side,
                            price,
                            size,
                        });
                    }
                }
            }
        }
        _ => {}
    }

    out
}
