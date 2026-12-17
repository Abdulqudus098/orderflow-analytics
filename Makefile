.PHONY: build test bench run-sim run-live run-preview research clean

PATH := $(HOME)/.cargo/bin:$(HOME)/.local/bin:$(PATH)

# Zero-dependency Python preview server (works immediately without Rust or pip installs)
run-preview:
	python3 python/preview_server.py --port 8080 --symbol BTC-USD

build:
	cd rust-core && cargo build --release

test:
	cd rust-core && cargo test

bench:
	cd rust-core && cargo bench

# Run with realistic synthetic order-flow generator + live dashboard + Parquet recording
run-sim:
	cd rust-core && cargo run --release -- \
		--mode synthetic \
		--symbol BTC-USD \
		--output ../data \
		--port 8080

# Run connected to live Coinbase public WebSocket + live dashboard + Parquet recording
run-live:
	cd rust-core && cargo run --release -- \
		--mode live \
		--symbol BTC-USD \
		--output ../data \
		--port 8080

# Replay a recorded NDJSON tick file at 10x speed
run-replay:
	cd rust-core && cargo run --release -- \
		--mode replay \
		--replay-file ../data/BTC-USD_ticks.ndjson \
		--replay-speed 10.0 \
		--output ../data/replay_out \
		--port 8080

# Run Python signal evaluation report over recorded Parquet files
research:
	cd python && uv run python -m orderflow_research.report --data-dir ../data --out-dir ../data/report

clean:
	cd rust-core && cargo clean
	rm -rf data/
