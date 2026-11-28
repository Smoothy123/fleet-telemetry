//! The MQTT side: connect, subscribe, parse, and hand messages to the writer
//! through a bounded channel.
//!
//! This task never acks. Acks are sent by the writer *after* the database
//! commit. If we acked here (rumqttc's default auto-ack), a crash between the
//! ack and the commit would lose messages the broker thinks were delivered.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use fleet_core::{Heartbeat, MessageKind, Telemetry, VehicleTopic, topics};
use fleet_db::telemetry::NewTelemetry;
use rumqttc::{AsyncClient, Event, EventLoop, Outgoing, Packet, Publish, QoS, SubscribeFilter};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::metrics::{Metrics, inc};

/// One message handed from the MQTT task to the writer.
#[derive(Debug)]
pub struct Inbound {
    /// Kept so the writer can ack it after commit. `payload` is a
    /// reference-counted `Bytes`, so moving this around doesn't copy data.
    pub publish: Publish,
    /// Which connection this arrived on. Packet ids are per connection, so an
    /// ack is only sent if we're still on the same one (see writer.rs).
    pub generation: u64,
    /// Server receive time, used for `last_seen_at`.
    pub received_at: DateTime<Utc>,
    pub kind: InboundKind,
}

#[derive(Debug, PartialEq)]
pub enum InboundKind {
    Telemetry(NewTelemetry),
    Heartbeat {
        vehicle_id: String,
    },
    /// Will never become valid. The writer acks it (in order) and drops it.
    Invalid {
        topic: String,
        reason: String,
    },
}

/// Turns a raw publish into a typed message. Pure, so it's unit-tested
/// without a broker.
pub fn parse(topic: &str, payload: &[u8], now_ms: i64) -> InboundKind {
    let invalid = |reason: String| InboundKind::Invalid {
        topic: topic.to_owned(),
        reason,
    };
    let vt = match VehicleTopic::parse(topic) {
        Ok(vt) => vt,
        Err(e) => return invalid(e.to_string()),
    };
    match vt.kind {
        MessageKind::Telemetry => {
            let t: Telemetry = match serde_json::from_slice(payload) {
                Ok(t) => t,
                Err(e) => return invalid(format!("bad JSON: {e}")),
            };
            if let Err(e) = t.validate(vt.vehicle_id, now_ms) {
                return invalid(e.to_string());
            }
            match NewTelemetry::try_from(&t) {
                Ok(row) => InboundKind::Telemetry(row),
                Err(e) => invalid(e.to_string()),
            }
        }
        MessageKind::Heartbeat => {
            let hb: Heartbeat = match serde_json::from_slice(payload) {
                Ok(h) => h,
                Err(e) => return invalid(format!("bad JSON: {e}")),
            };
            match hb.validate(vt.vehicle_id, now_ms) {
                Ok(()) => InboundKind::Heartbeat {
                    vehicle_id: hb.vehicle_id,
                },
                Err(e) => invalid(e.to_string()),
            }
        }
        other => invalid(format!("ingestor does not handle {other:?} messages")),
    }
}

/// Drives the MQTT event loop until shutdown.
///
/// Shutdown sequence (no message lost, none processed twice by us):
/// 1. `shutdown` fires: drop the channel sender. The writer drains what's
///    queued, commits, acks, then exits and cancels `writer_done`.
/// 2. Messages arriving meanwhile are *not* processed or acked, so the
///    broker keeps them for redelivery.
/// 3. `writer_done` fires: send DISCONNECT, and return once it's been sent
///    (so the final acks went out before it).
pub async fn run(
    mut eventloop: EventLoop,
    client: AsyncClient,
    tx: mpsc::Sender<Inbound>,
    generation: Arc<AtomicU64>,
    metrics: Arc<Metrics>,
    shutdown: CancellationToken,
    writer_done: CancellationToken,
) {
    // `Option` so we can drop the sender (the writer sees the channel close)
    // while this loop keeps polling to flush the writer's acks.
    let mut tx = Some(tx);
    let mut disconnect_requested = false;
    let mut backoff = Duration::from_millis(250);

    loop {
        tokio::select! {
            biased;

            () = shutdown.cancelled(), if tx.is_some() => {
                info!("shutdown: no longer accepting messages; waiting for writer to drain");
                tx = None;
            }

            () = writer_done.cancelled(), if !disconnect_requested => {
                // Also covers the writer exiting unexpectedly.
                tx = None;
                disconnect_requested = true;
                if let Err(e) = client.try_disconnect() {
                    warn!(error = %e, "could not queue DISCONNECT");
                    return;
                }
            }

            event = eventloop.poll() => match event {
                Ok(Event::Incoming(Packet::ConnAck(ack))) => {
                    let generation = generation.fetch_add(1, Ordering::Relaxed) + 1;
                    inc(&metrics.connects);
                    metrics.connected.store(1, Ordering::Relaxed);
                    backoff = Duration::from_millis(250);
                    info!(session_present = ack.session_present, generation, "connected to broker");
                    // Subscribe on every connect. Harmless if the persistent
                    // session already has the subscriptions.
                    let filters = vec![
                        SubscribeFilter::new(topics::ALL_TELEMETRY.to_owned(), QoS::AtLeastOnce),
                        SubscribeFilter::new(topics::ALL_HEARTBEATS.to_owned(), QoS::AtMostOnce),
                    ];
                    if let Err(e) = client.try_subscribe_many(filters) {
                        warn!(error = %e, "could not queue SUBSCRIBE");
                    }
                }
                Ok(Event::Incoming(Packet::SubAck(_))) => inc(&metrics.subscribed),
                Ok(Event::Incoming(Packet::Publish(publish))) => {
                    inc(&metrics.received);
                    // While draining there's no sender: leave the message
                    // un-acked and the broker redelivers it after restart.
                    let Some(sender) = tx.as_ref() else { continue };
                    let msg = Inbound {
                        kind: parse(&publish.topic, &publish.payload, fleet_core::now_millis()),
                        generation: generation.load(Ordering::Relaxed),
                        received_at: Utc::now(),
                        publish,
                    };
                    // Backpressure: if the writer is behind and the channel
                    // is full, this waits, and while it waits we stop reading
                    // from the broker. Broker-side, our un-acked messages hit
                    // its inflight limit and it stops sending to us. Memory
                    // stays bounded end to end.
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => { tx = None; }
                        sent = sender.send(msg) => if sent.is_err() {
                            warn!("writer has stopped; draining");
                            tx = None;
                        },
                    }
                }
                Ok(Event::Outgoing(Outgoing::Disconnect)) => {
                    info!("disconnected from broker");
                    return;
                }
                Ok(_) => {}
                Err(e) => {
                    metrics.connected.store(0, Ordering::Relaxed);
                    if disconnect_requested {
                        return;
                    }
                    warn!(error = %e, "mqtt connection error; reconnecting");
                    tokio::select! {
                        () = writer_done.cancelled() => {
                            debug!("writer finished while disconnected");
                            return;
                        }
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000_000;

    fn telemetry_json(vehicle: &str, msg_id: u64, battery: f64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "vehicle_id": vehicle, "msg_id": msg_id, "ts": NOW,
            "lat": 12.9, "lon": 77.5, "speed": 10.0, "battery_pct": battery, "temp_c": 30.0
        }))
        .unwrap()
    }

    #[test]
    fn parses_valid_telemetry_and_heartbeat() {
        let t = parse("vehicles/v1/telemetry", &telemetry_json("v1", 7, 50.0), NOW);
        let InboundKind::Telemetry(row) = t else {
            panic!("expected telemetry, got {t:?}")
        };
        assert_eq!((row.vehicle_id.as_str(), row.msg_id), ("v1", 7));
        assert_eq!(row.ts.timestamp_millis(), NOW);

        let hb = parse(
            "vehicles/v1/heartbeat",
            format!(r#"{{"vehicle_id":"v1","ts":{NOW}}}"#).as_bytes(),
            NOW,
        );
        assert_eq!(
            hb,
            InboundKind::Heartbeat {
                vehicle_id: "v1".into()
            }
        );
    }

    #[test]
    fn invalid_inputs_are_classified_not_panicking() {
        let cases: &[(&str, Vec<u8>)] = &[
            ("vehicles/v1/telemetry", b"not json".to_vec()),
            ("vehicles/v1/telemetry", telemetry_json("v2", 1, 50.0)), // spoofed id
            ("vehicles/v1/telemetry", telemetry_json("v1", 1, 150.0)), // out of range
            ("vehicles/v1/acks", b"{}".to_vec()),                     // not ours
            ("garbage", b"{}".to_vec()),
            ("vehicles/v1/heartbeat", b"{}".to_vec()),
        ];
        for (topic, payload) in cases {
            let parsed = parse(topic, payload, NOW);
            assert!(
                matches!(parsed, InboundKind::Invalid { .. }),
                "{topic}: expected Invalid, got {parsed:?}"
            );
        }
    }
}
