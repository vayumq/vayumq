// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! Lock-free traffic counters for the console and `/metrics`. Hot-path cost: a few relaxed
//! `fetch_add`s per produce/fetch request (not per record). Per-partition counters live on
//! `data::Partition` (`Rates`); broker-wide ones are the statics here, so they never go
//! backwards when a topic is deleted (Prometheus counter semantics).

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::Duration;

#[derive(Default)]
pub struct Rates {
    pub in_msgs: AtomicU64,
    pub in_bytes: AtomicU64,
    pub out_msgs: AtomicU64,
    pub out_bytes: AtomicU64,
}

impl Rates {
    pub const fn new() -> Rates {
        Rates {
            in_msgs: AtomicU64::new(0),
            in_bytes: AtomicU64::new(0),
            out_msgs: AtomicU64::new(0),
            out_bytes: AtomicU64::new(0),
        }
    }
    pub fn add_in(&self, msgs: u64, bytes: u64) {
        self.in_msgs.fetch_add(msgs, Relaxed);
        self.in_bytes.fetch_add(bytes, Relaxed);
    }
    pub fn add_out(&self, msgs: u64, bytes: u64) {
        self.out_msgs.fetch_add(msgs, Relaxed);
        self.out_bytes.fetch_add(bytes, Relaxed);
    }
    /// [in msgs, in bytes, out msgs, out bytes]
    pub fn get(&self) -> [u64; 4] {
        [&self.in_msgs, &self.in_bytes, &self.out_msgs, &self.out_bytes].map(|a| a.load(Relaxed))
    }
}

pub static TOTAL: Rates = Rates::new();
pub static CONNECTIONS: AtomicI64 = AtomicI64::new(0);
pub static CONNECTIONS_TOTAL: AtomicU64 = AtomicU64::new(0);
pub static PRODUCE_LATENCY: Histogram = Histogram::new();

/// Log-linear histogram of microseconds: 4 sub-buckets per power of two (<= 25% error),
/// like a tiny HdrHistogram. 128 buckets reach ~2^33 us; larger values land in the last.
pub const BUCKETS: usize = 128;

pub struct Histogram {
    counts: [AtomicU64; BUCKETS],
    sum_us: AtomicU64,
}

impl Histogram {
    pub const fn new() -> Histogram {
        Histogram { counts: [const { AtomicU64::new(0) }; BUCKETS], sum_us: AtomicU64::new(0) }
    }
    pub fn record(&self, d: Duration) {
        let us = d.as_micros().min(u64::MAX as u128) as u64;
        self.counts[bucket(us)].fetch_add(1, Relaxed);
        self.sum_us.fetch_add(us, Relaxed);
    }
    pub fn snapshot(&self) -> ([u64; BUCKETS], u64) {
        (std::array::from_fn(|i| self.counts[i].load(Relaxed)), self.sum_us.load(Relaxed))
    }
}

pub fn bucket(us: u64) -> usize {
    if us < 4 {
        return us as usize;
    }
    let e = 63 - us.leading_zeros() as usize; // >= 2
    ((e - 1) * 4 + ((us >> (e - 2)) & 3) as usize).min(BUCKETS - 1)
}

/// Exclusive upper bound of bucket `i` in microseconds.
pub fn upper(i: usize) -> u64 {
    if i < 4 {
        return i as u64 + 1;
    }
    let (e, sub) = (i / 4 + 1, (i % 4) as u64);
    (5 + sub) << (e - 2)
}

/// Quantile `q` (0..1) in microseconds of the counts in `c`, interpolated inside the bucket.
pub fn quantile(c: &[u64; BUCKETS], q: f64) -> Option<f64> {
    let n: u64 = c.iter().sum();
    if n == 0 {
        return None;
    }
    let rank = (q * n as f64).max(1.0);
    let mut seen = 0u64;
    for (i, &k) in c.iter().enumerate() {
        if k > 0 && (seen + k) as f64 >= rank {
            let lo = if i == 0 { 0 } else { upper(i - 1) } as f64;
            return Some(lo + (upper(i) as f64 - lo) * (rank - seen as f64) / k as f64);
        }
        seen += k;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_are_contiguous_and_quantiles_close() {
        for i in 1..BUCKETS - 1 {
            assert_eq!(bucket(upper(i - 1)), i, "bucket {i}");
            assert_eq!(bucket(upper(i) - 1), i);
        }
        let h = Histogram::new();
        for us in 1..=10_000u64 {
            h.record(Duration::from_micros(us));
        }
        let (c, sum) = h.snapshot();
        assert_eq!(sum, 10_000 * 10_001 / 2);
        let p50 = quantile(&c, 0.5).unwrap();
        let p99 = quantile(&c, 0.99).unwrap();
        assert!((p50 - 5000.0).abs() < 1250.0, "{p50}");
        assert!((p99 - 9900.0).abs() < 2500.0, "{p99}");
        assert_eq!(quantile(&[0; BUCKETS], 0.5), None);
    }
}
