use std::collections::VecDeque;
use std::time::Instant;

use crate::types::{FeedHealth, LatencySummary};

/// Rolling latency & throughput tracker for tick-to-signal instrumentation.
#[derive(Debug)]
pub struct MetricsTracker {
    latencies_ns: VecDeque<u64>,
    capacity: usize,
    start_time: Instant,
    pub mode: String,
    pub connected: bool,
    pub messages_processed: u64,
    pub l2_updates: u64,
    pub trades: u64,
    pub reconnects: u64,
}

impl MetricsTracker {
    pub fn new(mode: impl Into<String>, capacity: usize) -> Self {
        Self {
            latencies_ns: VecDeque::with_capacity(capacity),
            capacity: capacity.max(64),
            start_time: Instant::now(),
            mode: mode.into(),
            connected: true,
            messages_processed: 0,
            l2_updates: 0,
            trades: 0,
            reconnects: 0,
        }
    }

    #[inline]
    pub fn record_latency_ns(&mut self, ns: u64) {
        if self.latencies_ns.len() == self.capacity {
            self.latencies_ns.pop_front();
        }
        self.latencies_ns.push_back(ns);
    }

    pub fn latency_summary(&self) -> LatencySummary {
        let n = self.latencies_ns.len();
        if n == 0 {
            return LatencySummary::default();
        }
        let mut sorted: Vec<u64> = self.latencies_ns.iter().copied().collect();
        sorted.sort_unstable();

        let sum: u128 = sorted.iter().map(|&v| v as u128).sum();
        let pct = |p: f64| -> f64 {
            let idx = ((p * (n as f64 - 1.0)).round() as usize).min(n - 1);
            sorted[idx] as f64 / 1_000.0
        };

        LatencySummary {
            samples: n,
            p50_us: pct(0.50),
            p95_us: pct(0.95),
            p99_us: pct(0.99),
            max_us: sorted[n - 1] as f64 / 1_000.0,
            mean_us: (sum as f64 / n as f64) / 1_000.0,
        }
    }

    pub fn feed_health(&self, sequence_gaps: u64, crossed_books: u64) -> FeedHealth {
        let elapsed = self.start_time.elapsed().as_secs_f64().max(1e-3);
        FeedHealth {
            mode: self.mode.clone(),
            connected: self.connected,
            messages_processed: self.messages_processed,
            l2_updates: self.l2_updates,
            trades: self.trades,
            sequence_gaps,
            reconnects: self.reconnects,
            crossed_books,
            msgs_per_sec: self.messages_processed as f64 / elapsed,
        }
    }
}
