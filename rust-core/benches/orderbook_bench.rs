use criterion::{black_box, criterion_group, criterion_main, Criterion};
use orderflow_engine::book::OrderBook;
use orderflow_engine::signals::SignalEngine;
use orderflow_engine::types::{Side, TradeSide};

fn bench_l2_update_and_signals(c: &mut Criterion) {
    let mut book = OrderBook::new("BTC-USD");
    let bids: Vec<(f64, f64)> = (0..50).map(|i| (95_000.0 - i as f64 * 0.5, 1.5)).collect();
    let asks: Vec<(f64, f64)> = (0..50).map(|i| (95_000.5 + i as f64 * 0.5, 1.5)).collect();
    book.apply_snapshot(1, &bids, &asks);

    let mut signals = SignalEngine::default_crypto();
    let mut seq = 2u64;

    c.bench_function("l2_update_and_signal_compute", |b| {
        b.iter(|| {
            seq += 1;
            let delta = (seq % 5) as f64 * 0.1;
            let changes = [
                (Side::Bid, 95_000.0, 1.0 + delta),
                (Side::Ask, 95_000.5, 1.2 + delta),
            ];
            book.apply_update(seq, black_box(&changes));
            signals.on_trade(TradeSide::Buy, 0.25);
            let snap = signals.on_book_update(&book, 1_700_000_000_000, 0.5);
            black_box(snap);
        });
    });
}

criterion_group!(benches, bench_l2_update_and_signals);
criterion_main!(benches);
