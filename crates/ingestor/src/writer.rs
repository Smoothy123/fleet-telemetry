//! The DB writer: batch, write in one transaction, then ack.
//!
//! ```text
//!  channel ──▶ collect up to BATCH_MAX or LINGER ──▶ BEGIN
//!                                                     upsert vehicles (sorted)
//!                                                     INSERT telemetry ON CONFLICT DO NOTHING
//!                                                   COMMIT ──▶ PUBACK each message, in order
//! ```
//!
//! After the commit, the *newly inserted* rows (never duplicates) go to the
//! pure rules engine. Any alerts are stored, then published to
//! `alerts/{vehicle_id}`.
//!
//! This task *owns* the receiver, the batch and the rules engine. Nothing else
//! touches them, so no locks are needed. That's the advantage of passing
//! messages through a channel over sharing state behind `Arc<Mutex<..>>`.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use fleet_core::{Alert, AlertState, now_millis, topics};
use fleet_db::telemetry::NewTelemetry;
use rules::{Engine, Input, Sample};
use rumqttc::{AsyncClient, Publish, QoS};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::metrics::{Metrics, add, inc};
use crate::mqtt::{Inbound, InboundKind};

pub struct Writer {
    pub pool: PgPool,
    /// The *consuming* connection, used only to PUBACK.
    pub client: AsyncClient,
    /// A separate publish-only connection for alerts (see
    /// fleet_runtime::mqtt for why it must be separate).
    pub alerts: AsyncClient,
    pub rx: mpsc::Receiver<Inbound>,
    pub generation: Arc<AtomicU64>,
    pub metrics: Arc<Metrics>,
    pub batch_max: usize,
    pub linger: Duration,
    /// How many un-acked QoS 1 messages the broker will have in flight to us
    /// (rumqttd 0.19: hardcoded 100). Once a batch holds that many, no more
    /// will arrive until we ack, so lingering further is pure waste.
    pub broker_window: usize,
    pub shutdown: CancellationToken,
    pub engine: Engine,
}

/// How often the rules engine checks for silent (offline) vehicles.
const RULES_TICK: Duration = Duration::from_secs(1);

/// What one committed batch produced; fed to the rules engine.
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
        let mut tick = tokio::time::interval(RULES_TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            // Wait for at least one message, or a rules tick. `recv_many`
            // returns 0 only when the channel is closed and empty, which is
            // our exit signal.
            tokio::select! {
                n = self.rx.recv_many(&mut batch, self.batch_max) => {
                    if n == 0 { break; }
                }
                _ = tick.tick() => {
                    let alerts = self.engine.tick(now_millis());
                    self.handle_alerts(alerts).await;
                    continue;
                }
            }
            // Then linger briefly to fill the batch: fewer, larger
            // transactions mean much higher throughput for a few ms of
            // latency. But stop as soon as the batch holds a full broker
            // window of un-acked QoS 1 messages. The broker won't send more
            // until we ack, so waiting longer just adds dead time.
            //
            // The 4x load test showed why this matters. With a 100-message
            // window and a 50 ms linger, every cycle sat idle for ~45 ms and
            // throughput capped at ~1,600 msg/s.
            let deadline = Instant::now() + self.linger;
            let mut closed = false;
            while batch.len() < self.batch_max && unacked(&batch) < self.broker_window {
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

            if let Some(committed) = self.flush(&mut batch).await {
                self.evaluate_rules(&committed).await;
            }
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

    /// Feeds committed data to the pure engine and handles its output.
    async fn evaluate_rules(&mut self, committed: &Committed) {
        let now = now_millis();
        let mut alerts = Vec::new();
        for row in &committed.inserted {
            let sample = Sample {
                ts: row.ts.timestamp_millis(),
                battery_pct: row.battery_pct,
                temp_c: row.temp_c,
            };
            alerts.extend(
                self.engine
                    .apply(&row.vehicle_id, Input::Sample(sample), now),
            );
        }
        for (vehicle_id, _) in &committed.heartbeats {
            alerts.extend(self.engine.apply(vehicle_id, Input::Heartbeat, now));
        }
        let tracked = u64::try_from(self.engine.len()).unwrap_or(u64::MAX);
        self.metrics
            .rules_vehicles
            .store(tracked, Ordering::Relaxed);
        self.handle_alerts(alerts).await;
    }

    /// Store first, then publish, and only if the store changed something.
    ///
    /// The database is the source of truth: `GET /alerts` reads it, and the
    /// MQTT publish is a notification on top. A crash after the store but
    /// before the publish loses only the notification. The production fix is
    /// a transactional outbox, which is the same pattern as reliably emitting
    /// payment webhooks.
    async fn handle_alerts(&self, alerts: Vec<Alert>) {
        if alerts.is_empty() {
            return;
        }
        let changed = match self.store_alerts(&alerts).await {
            Ok(changed) => changed,
            Err(e) => {
                add(&self.metrics.alert_db_errors, alerts.len() as u64);
                error!(count = alerts.len(), error = %e, "could not persist alerts");
                return;
            }
        };
        for (alert, changed) in alerts.iter().zip(changed) {
            if !changed {
                continue; // already in that state: nothing to announce
            }
            match alert.state {
                AlertState::Raised => inc(&self.metrics.alerts_raised),
                AlertState::Cleared => inc(&self.metrics.alerts_cleared),
            }
            info!(vehicle = %alert.vehicle_id, kind = %alert.kind, state = ?alert.state, detail = %alert.message, "alert");

            let published = serde_json::to_vec(alert)
                .map_err(|e| e.to_string())
                .and_then(|payload| {
                    self.alerts
                        .try_publish(
                            topics::alerts(&alert.vehicle_id),
                            QoS::AtLeastOnce,
                            false,
                            payload,
                        )
                        .map_err(|e| e.to_string())
                });
            if let Err(e) = published {
                inc(&self.metrics.alert_publish_errors);
                warn!(vehicle = %alert.vehicle_id, error = %e, "alert stored but not published");
            }
        }
    }

    /// Persists all transitions in ONE transaction and returns, per alert,
    /// whether it changed a row.
    ///
    /// One transaction, not one per alert: each commit waits for a disk sync
    /// (WAL fsync). When 2,000 vehicles go offline at once, 2,000 separate
    /// commits inline in this loop stalled telemetry for seconds. The load
    /// test showed it as a p99 latency spike. Each apply is idempotent, so
    /// retrying the whole transaction is safe.
    async fn store_alerts(&self, alerts: &[Alert]) -> Result<Vec<bool>, sqlx::Error> {
        let mut attempt = 0;
        loop {
            let result = async {
                let mut tx = self.pool.begin().await?;
                let mut changed = Vec::with_capacity(alerts.len());
                for alert in alerts {
                    changed.push(fleet_db::alerts::apply(&mut tx, alert).await?.is_some());
                }
                tx.commit().await?;
                Ok::<_, sqlx::Error>(changed)
            }
            .await;
            match result {
                Ok(changed) => return Ok(changed),
                Err(e) if attempt >= 2 => return Err(e),
                Err(_) => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_millis(100 * attempt)).await;
                }
            }
        }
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

/// QoS 1 messages in the batch: the ones holding a slot in the broker's
/// inflight window until we ack them.
fn unacked(batch: &[Inbound]) -> usize {
    batch
        .iter()
        .filter(|m| m.publish.qos != QoS::AtMostOnce)
        .count()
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
