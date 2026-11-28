//! The DB writer: batch, write in one transaction, then ack.
//!
//! ```text
//!  channel ──▶ collect up to BATCH_MAX or LINGER ──▶ BEGIN
//!                                                     upsert vehicles (sorted)
//!                                                     INSERT telemetry ON CONFLICT DO NOTHING
//!                                                   COMMIT ──▶ PUBACK each message, in order
//! ```
//!
//! This task *owns* the receiver and the batch. Nothing else touches them, so
//! no locks are needed. That's the advantage of passing messages through a
//! channel over sharing state behind `Arc<Mutex<..>>`.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use fleet_db::telemetry::NewTelemetry;
use rumqttc::{AsyncClient, Publish, QoS};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::metrics::{Metrics, add, inc};
use crate::mqtt::{Inbound, InboundKind};

pub struct Writer {
    pub pool: PgPool,
    pub client: AsyncClient,
    pub rx: mpsc::Receiver<Inbound>,
    pub generation: Arc<AtomicU64>,
    pub metrics: Arc<Metrics>,
    pub batch_max: usize,
    pub linger: Duration,
    pub shutdown: CancellationToken,
}

/// What one committed batch produced, for logging and (in Phase 3) the rules
/// engine.
#[derive(Debug, Default)]
pub struct Committed {
    pub inserted: Vec<NewTelemetry>,
    pub duplicates: usize,
    pub heartbeats: Vec<(String, DateTime<Utc>)>,
}

impl Writer {
    /// Runs until the channel is closed *and* drained. `self` is taken by
    /// value: calling `run` consumes the writer, so it can't be run twice.
    pub async fn run(mut self) {
        // Allocated once and reused: `drain(..)` empties it but keeps its
        // capacity.
        let mut batch: Vec<Inbound> = Vec::with_capacity(self.batch_max);
        loop {
            // Wait for at least one message. `recv_many` returns 0 only when
            // the channel is closed and empty, which is our exit signal.
            if self.rx.recv_many(&mut batch, self.batch_max).await == 0 {
                break;
            }
            // Then linger briefly to fill the batch: fewer, larger
            // transactions mean much higher throughput for a few ms of
            // latency.
            let deadline = Instant::now() + self.linger;
            let mut closed = false;
            while batch.len() < self.batch_max {
                // Computed first: `recv_many(&mut batch, .. batch.len())`
                // would borrow `batch` mutably and immutably at once.
                let room = self.batch_max - batch.len();
                tokio::select! {
                    n = self.rx.recv_many(&mut batch, room) => {
                        if n == 0 { closed = true; break; }
                    }
                    () = tokio::time::sleep_until(deadline) => break,
                }
            }
            let depth = u64::try_from(self.rx.len()).unwrap_or(u64::MAX);
            self.metrics.queue_depth.store(depth, Ordering::Relaxed);

            let _committed = self.flush(&mut batch).await;
            batch.clear(); // already empty unless flush gave up; never re-flush
            if closed {
                break;
            }
        }
        info!("writer drained and stopped");
    }

    /// Writes one batch and acks it. Returns `None` if the batch was abandoned
    /// (shutdown during a DB outage). It then stays un-acked, so the broker
    /// redelivers it later: at-least-once is kept either way.
    async fn flush(&self, batch: &mut Vec<Inbound>) -> Option<Committed> {
        let mut rows = Vec::with_capacity(batch.len());
        let mut seen: BTreeMap<String, DateTime<Utc>> = BTreeMap::new();
        let mut heartbeats = Vec::new();
        let mut acks: Vec<(Publish, u64)> = Vec::with_capacity(batch.len());

        // `drain(..)` *moves* each message out of the batch, so its row and
        // publish can be split up without cloning.
        for msg in batch.drain(..) {
            acks.push((msg.publish, msg.generation));
            match msg.kind {
                InboundKind::Telemetry(row) => {
                    note_seen(&mut seen, &row.vehicle_id, msg.received_at);
                    rows.push(row);
                }
                InboundKind::Heartbeat { vehicle_id } => {
                    inc(&self.metrics.heartbeats);
                    note_seen(&mut seen, &vehicle_id, msg.received_at);
                    heartbeats.push((vehicle_id, msg.received_at));
                }
                InboundKind::Invalid { topic, reason } => {
                    inc(&self.metrics.invalid);
                    warn!(%topic, %reason, "dropping invalid message");
                }
            }
        }

        let started = Instant::now();
        let mut backoff = Duration::from_millis(100);
        let inserted_keys = loop {
            match write(&self.pool, &rows, &seen).await {
                Ok(keys) => break keys,
                Err(e) => {
                    inc(&self.metrics.db_errors);
                    error!(error = %e, rows = rows.len(), "batch write failed; retrying (messages stay un-acked)");
                    tokio::select! {
                        () = self.shutdown.cancelled() => {
                            warn!(messages = acks.len(), "shutting down during a DB outage; batch left un-acked for redelivery");
                            return None;
                        }
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(5));
                }
            }
        };
        let commit_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);

        // Committed. Work out which rows were new (the rest were duplicates)
        // and measure device-timestamp-to-commit latency for the new ones.
        let committed_at = Utc::now();
        let mut new_keys: HashSet<(&str, i64)> = inserted_keys
            .iter()
            .map(|(v, m)| (v.as_str(), *m))
            .collect();
        // Two passes. First *borrow* each row to look it up (`remove` returns
        // true only the first time, so a row repeated within the batch counts
        // as new once). Then *move* the new rows out. Doing both in one loop
        // doesn't compile: the set would still hold a reference into `row`
        // after `row` had been moved.
        let is_new: Vec<bool> = rows
            .iter()
            .map(|row| new_keys.remove(&(row.vehicle_id.as_str(), row.msg_id)))
            .collect();
        let total_rows = rows.len();
        let mut inserted = Vec::with_capacity(inserted_keys.len());
        for (row, new) in rows.into_iter().zip(is_new) {
            if new {
                let latency = (committed_at - row.ts).num_milliseconds().max(0);
                self.metrics
                    .ingest_latency_ms
                    .record(u64::try_from(latency).unwrap_or(0));
                inserted.push(row);
            }
        }
        let duplicates = total_rows - inserted.len();
        add(&self.metrics.telemetry_inserted, inserted.len() as u64);
        add(&self.metrics.telemetry_duplicates, duplicates as u64);
        inc(&self.metrics.batches);
        self.metrics.commit_ms.record(commit_ms);
        self.metrics.batch_size.record(acks.len() as u64);

        self.ack_all(acks);
        debug!(
            inserted = inserted.len(),
            duplicates, commit_ms, "batch committed"
        );
        Some(Committed {
            inserted,
            duplicates,
            heartbeats,
        })
    }

    /// Acks in the order the messages were received, as MQTT 3.1.1 requires
    /// for QoS 1.
    ///
    /// `try_ack` never waits, and that matters. Suppose this task awaited a
    /// full request channel while the MQTT task was blocked sending into
    /// *our* full channel. Each would wait on the other forever. The request
    /// channel is sized well above the broker's inflight limit, so it doesn't
    /// fill in practice. If it ever did, the cost is a redelivered duplicate,
    /// never a lost message or a deadlock.
    fn ack_all(&self, acks: Vec<(Publish, u64)>) {
        let current = self.generation.load(Ordering::Relaxed);
        for (publish, generation) in acks {
            if publish.qos == QoS::AtMostOnce {
                continue; // QoS 0 has no ack
            }
            // Packet ids are only meaningful on the connection that assigned
            // them. After a reconnect the same id may name a *different*
            // message, so we skip the ack and let the broker redeliver.
            if generation != current {
                inc(&self.metrics.acks_stale);
                continue;
            }
            match self.client.try_ack(&publish) {
                Ok(()) => inc(&self.metrics.acks_sent),
                Err(e) => {
                    inc(&self.metrics.ack_errors);
                    warn!(error = %e, "could not queue PUBACK; broker will redeliver");
                }
            }
        }
    }
}

fn note_seen(seen: &mut BTreeMap<String, DateTime<Utc>>, vehicle_id: &str, at: DateTime<Utc>) {
    match seen.get_mut(vehicle_id) {
        Some(t) => *t = (*t).max(at),
        None => {
            seen.insert(vehicle_id.to_owned(), at);
        }
    }
}

/// One transaction: vehicles first, then telemetry. If anything fails, `tx`
/// is dropped without commit and Postgres rolls back automatically.
async fn write(
    pool: &PgPool,
    rows: &[NewTelemetry],
    seen: &BTreeMap<String, DateTime<Utc>>,
) -> Result<Vec<(String, i64)>, sqlx::Error> {
    let mut tx = pool.begin().await?;
    fleet_db::vehicles::upsert_last_seen(&mut tx, seen).await?;
    let inserted = fleet_db::telemetry::insert_batch(&mut tx, rows).await?;
    tx.commit().await?;
    Ok(inserted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn note_seen_keeps_latest() {
        let mut seen = BTreeMap::new();
        let t1 = DateTime::from_timestamp_millis(1_000).unwrap();
        let t2 = DateTime::from_timestamp_millis(2_000).unwrap();
        note_seen(&mut seen, "v", t2);
        note_seen(&mut seen, "v", t1);
        assert_eq!(seen["v"], t2);
    }
}
