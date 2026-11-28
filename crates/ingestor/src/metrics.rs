//! Counters and latency histograms, served at `GET /metrics` in the
//! Prometheus text format.
//!
//! Shared as `Arc<Metrics>` by the MQTT task, the writer task and the HTTP
//! server. Each field is an atomic, so no locks are needed.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Default)]
pub struct Metrics {
    pub received: AtomicU64,
    pub telemetry_inserted: AtomicU64,
    pub telemetry_duplicates: AtomicU64,
    pub heartbeats: AtomicU64,
    pub invalid: AtomicU64,
    pub batches: AtomicU64,
    pub db_errors: AtomicU64,
    pub acks_sent: AtomicU64,
    pub acks_stale: AtomicU64,
    pub ack_errors: AtomicU64,
    pub connects: AtomicU64,
    pub subscribed: AtomicU64,
    pub alerts_raised: AtomicU64,
    pub alerts_cleared: AtomicU64,
    pub alert_db_errors: AtomicU64,
    pub alert_publish_errors: AtomicU64,
    /// Gauges: current values rather than running totals.
    pub connected: AtomicU64,
    pub queue_depth: AtomicU64,
    pub rules_vehicles: AtomicU64,
    /// Device timestamp to DB commit, for newly inserted rows.
    pub ingest_latency_ms: Histogram,
    /// Duration of the write transaction for each batch.
    pub commit_ms: Histogram,
    pub batch_size: Histogram,
}

pub fn inc(c: &AtomicU64) {
    c.fetch_add(1, Ordering::Relaxed);
}

pub fn add(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Ordering::Relaxed);
}

pub fn get(c: &AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

impl Metrics {
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(4096);
        let counters = [
            (
                "ingest_messages_received_total",
                &self.received,
                "MQTT publishes received",
            ),
            (
                "ingest_telemetry_inserted_total",
                &self.telemetry_inserted,
                "New telemetry rows committed",
            ),
            (
                "ingest_telemetry_duplicates_total",
                &self.telemetry_duplicates,
                "Telemetry dropped by the (vehicle_id, msg_id) unique constraint",
            ),
            (
                "ingest_heartbeats_total",
                &self.heartbeats,
                "Heartbeats processed",
            ),
            (
                "ingest_invalid_total",
                &self.invalid,
                "Messages rejected by validation (acked and dropped)",
            ),
            ("ingest_batches_total", &self.batches, "Batches committed"),
            (
                "ingest_db_errors_total",
                &self.db_errors,
                "Failed batch writes (retried)",
            ),
            (
                "ingest_acks_sent_total",
                &self.acks_sent,
                "PUBACKs sent after commit",
            ),
            (
                "ingest_acks_stale_total",
                &self.acks_stale,
                "Acks skipped because the connection changed (broker redelivers)",
            ),
            (
                "ingest_ack_errors_total",
                &self.ack_errors,
                "Acks that could not be queued",
            ),
            (
                "ingest_mqtt_connects_total",
                &self.connects,
                "Successful MQTT connections",
            ),
            (
                "ingest_alerts_raised_total",
                &self.alerts_raised,
                "Alert transitions to raised (persisted)",
            ),
            (
                "ingest_alerts_cleared_total",
                &self.alerts_cleared,
                "Alert transitions to cleared (persisted)",
            ),
            (
                "ingest_alert_db_errors_total",
                &self.alert_db_errors,
                "Alert transitions that failed to persist",
            ),
            (
                "ingest_alert_publish_errors_total",
                &self.alert_publish_errors,
                "Alerts persisted but not published to MQTT",
            ),
        ];
        for (name, value, help) in counters {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {}",
                get(value)
            );
        }
        let gauges = [
            (
                "ingest_mqtt_connected",
                &self.connected,
                "1 if connected to the broker",
            ),
            (
                "ingest_queue_depth",
                &self.queue_depth,
                "Messages waiting in the MQTT->writer channel",
            ),
            (
                "ingest_rules_vehicles",
                &self.rules_vehicles,
                "Vehicles tracked by the rules engine",
            ),
        ];
        for (name, value, help) in gauges {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} gauge\n{name} {}",
                get(value)
            );
        }
        self.ingest_latency_ms.render(
            &mut out,
            "ingest_latency_ms",
            "Device timestamp to DB commit, milliseconds",
        );
        self.commit_ms.render(
            &mut out,
            "ingest_commit_ms",
            "Batch write transaction duration, milliseconds",
        );
        self.batch_size
            .render(&mut out, "ingest_batch_size", "Messages per batch");
        out
    }
}

/// Number of buckets in [`Histogram`].
const BUCKETS: usize = 331;

/// A lock-free histogram for non-negative integers (we use it for
/// milliseconds), precise enough to report p95 honestly:
///
/// | range          | bucket width |
/// |----------------|--------------|
/// | 0..100         | 1            |
/// | 100..1,000     | 10           |
/// | 1,000..10,000  | 100          |
/// | 10,000..60,000 | 1,000        |
/// | 60,000+        | one overflow bucket |
///
/// A quantile is reported as the *upper* edge of its bucket (never more than
/// the max actually observed), so reported latencies are never optimistic.
#[derive(Debug)]
pub struct Histogram {
    buckets: Box<[AtomicU64]>,
    count: AtomicU64,
    sum: AtomicU64,
    max: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: (0..BUCKETS).map(|_| AtomicU64::new(0)).collect(),
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0),
            max: AtomicU64::new(0),
        }
    }
}

fn bucket_index(v: u64) -> usize {
    // `as usize` is lossless here: every arm is < BUCKETS.
    let idx = match v {
        0..100 => v,
        100..1_000 => 100 + (v - 100) / 10,
        1_000..10_000 => 190 + (v - 1_000) / 100,
        10_000..60_000 => 280 + (v - 10_000) / 1_000,
        _ => 330,
    };
    idx as usize
}

/// Largest value that lands in bucket `idx`.
fn bucket_upper(idx: usize) -> u64 {
    let i = idx as u64;
    match idx {
        0..100 => i,
        100..190 => 100 + (i - 100) * 10 + 9,
        190..280 => 1_000 + (i - 190) * 100 + 99,
        280..330 => 10_000 + (i - 280) * 1_000 + 999,
        _ => u64::MAX,
    }
}

impl Histogram {
    pub fn record(&self, v: u64) {
        if let Some(b) = self.buckets.get(bucket_index(v)) {
            b.fetch_add(1, Ordering::Relaxed);
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(v, Ordering::Relaxed);
        self.max.fetch_max(v, Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    /// Smallest bucket upper edge with at least `q` of the samples at or
    /// below it, capped at the observed max. `None` if empty.
    pub fn quantile(&self, q: f64) -> Option<u64> {
        let count = self.count();
        if count == 0 {
            return None;
        }
        // ceil(q * count), at least 1. The float -> int cast is fine: q is in
        // 0..=1, so the result is in 0..=count.
        let target = ((q.clamp(0.0, 1.0) * count as f64).ceil() as u64).max(1);
        let max = self.max.load(Ordering::Relaxed);
        let mut seen = 0;
        for (idx, b) in self.buckets.iter().enumerate() {
            seen += b.load(Ordering::Relaxed);
            if seen >= target {
                return Some(bucket_upper(idx).min(max));
            }
        }
        Some(max)
    }

    /// Rendered as a Prometheus *summary* (precomputed quantiles), which is
    /// what the load-test script reads.
    fn render(&self, out: &mut String, name: &str, help: &str) {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} summary");
        for q in ["0.5", "0.95", "0.99"] {
            let qv: f64 = q.parse().unwrap_or(0.5);
            if let Some(v) = self.quantile(qv) {
                let _ = writeln!(out, "{name}{{quantile=\"{q}\"}} {v}");
            }
        }
        let _ = writeln!(out, "{name}_max {}", self.max.load(Ordering::Relaxed));
        let _ = writeln!(out, "{name}_sum {}", self.sum.load(Ordering::Relaxed));
        let _ = writeln!(out, "{name}_count {}", self.count());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_edges_are_consistent() {
        // Every value must land in a bucket whose upper edge is >= it, and
        // the previous bucket's edge must be < it.
        for v in (0..70_000u64).step_by(7) {
            let idx = bucket_index(v);
            assert!(bucket_upper(idx) >= v, "v={v} idx={idx}");
            if idx > 0 {
                assert!(bucket_upper(idx - 1) < v, "v={v} idx={idx}");
            }
        }
    }

    #[test]
    fn quantiles_exact_below_100ms() {
        let h = Histogram::default();
        for v in 1..=100 {
            h.record(v);
        }
        assert_eq!(h.quantile(0.5), Some(50));
        assert_eq!(h.quantile(0.95), Some(95));
        assert_eq!(h.quantile(1.0), Some(100));
    }

    #[test]
    fn quantile_capped_at_observed_max() {
        let h = Histogram::default();
        h.record(123); // bucket 120..=129
        assert_eq!(h.quantile(0.99), Some(123));
    }

    #[test]
    fn empty_histogram_has_no_quantiles() {
        assert_eq!(Histogram::default().quantile(0.5), None);
    }

    #[test]
    fn render_contains_counters_and_quantiles() {
        let m = Metrics::default();
        inc(&m.received);
        m.ingest_latency_ms.record(10);
        let text = m.render();
        assert!(text.contains("ingest_messages_received_total 1"));
        assert!(text.contains("ingest_latency_ms{quantile=\"0.95\"} 10"));
    }
}
