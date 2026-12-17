# OrderFlow Analytics — Real-Time Market Microstructure Engine

A hybrid **Rust + Python** real-time market microstructure and order-flow analytics platform.  
Built to demonstrate low-latency systems engineering, rigorous order-book integrity, streaming microstructure math, and empirical alpha evaluation.

## Architecture

```text
Coinbase Public WS (L2 + Trades) ──┐
Deterministic NDJSON Replay      ──┼──▶ Rust Core Engine (tokio)
Synthetic Microstructure Feed    ──┘       ├── Fixed-Point L2 OrderBook (i64 ticks, gap & crossed checks)
                                           ├── Streaming Signals (OBI, OFI, TFI, VPIN, Realized Vol)
                                           ├── Latency Telemetry (p50 / p95 / p99 in µs)
                                           ├── Batched Arrow/Parquet Writer ──▶ Python DuckDB + Polars Research
                                           └── Axum WebSocket Server ─────────▶ Live Dark-Mode Web Terminal
```

## Implemented Microstructure Signals

| Signal | Formula / Reference | Intuition |
| :--- | :--- | :--- |
| **Micro-Price** | $\frac{P_b Q_a + P_a Q_b}{Q_b + Q_a}$ | Volume-weighted fair price inside the bid-ask spread |
| **OBI ($L_k$)** | $\frac{\sum_{i=1}^k Q_{b,i} - \sum_{i=1}^k Q_{a,i}}{\sum_{i=1}^k (Q_{b,i} + Q_{a,i})}$ | Depth imbalance across top $k \in \{1, 5, 10\}$ levels |
| **OFI** | $\sum (\Delta W_n - \Delta V_n)$ (Cont, Kukanov & Stoikov, 2014) | Net limit-order additions vs cancellations/executions at the BBO |
| **TFI** | $\frac{V_{\text{buy}} - V_{\text{sell}}}{V_{\text{buy}} + V_{\text{sell}}}$ | Rolling aggressive taker buy/sell volume imbalance |
| **VPIN** | $\frac{1}{N}\sum_{k=1}^N \frac{\|V_k^B - V_k^S\|}{V_{\text{bucket}}}$ (Easley et al., 2012) | Volume-synchronized order-flow toxicity / adverse selection risk |
| **Realized Vol** | $\sqrt{\sum (\ln(M_t / M_{t-1}))^2} \times 10^4$ | Rolling short-horizon volatility in basis points |

## Quickstart

### 1. Run Synthetic Order-Flow Demo + Live Dashboard
```bash
make run-sim
# Open http://127.0.0.1:8080 in your browser
```

### 2. Connect to Live Coinbase Public WebSocket (No API Key Required)
```bash
make run-live
# Open http://127.0.0.1:8080 in your browser
```

### 3. Run Python Signal Evaluation (DuckDB + Polars)
```bash
make research
```
This queries the recorded Parquet files in `data/`, prints Information Coefficient (IC) tables, quintile forward returns, and spread/fee-adjusted backtest results, and saves diagnostic plots to `data/report/signal_evaluation.png`.

### 4. Tests & Criterion Benchmarks
```bash
make test
make bench
```

## Project Structure

- `rust-core/src/book.rs` — Fixed-point `BTreeMap<i64, f64>` L2 order book with sequence-gap and crossed-book detection.
- `rust-core/src/signals.rs` — O(1) rolling updates for OFI, TFI, VPIN, and realized volatility.
- `rust-core/src/strategy.rs` — Real-time VPIN-gated paper-trading simulator (inventory, realized/unrealized PnL, max drawdown, win rate, defensive flattening on toxic flow).
- `rust-core/src/feed/coinbase.rs` — Async Coinbase Advanced Trade WebSocket client with exponential-backoff reconnect.
- `rust-core/src/feed/replay.rs` — Deterministic NDJSON tick replay + correlated synthetic microstructure generator.
- `rust-core/src/storage.rs` — Snappy-compressed Arrow/Parquet batched writer + NDJSON tick recorder.
- `rust-core/src/server.rs` & `web/index.html` — Axum WebSocket server & live order-book/signal/PnL terminal.
- `python/preview_server.py` — Zero-dependency Python 3.9+ preview server (`make run-preview`) for instant local dashboard demos.
- `python/src/orderflow_research/` — DuckDB + Polars loader, IC/quantile evaluator, and taker backtester.
- `python/notebooks/signal_evaluation.ipynb` — Interactive Jupyter research notebook.
