//! The API's MQTT side: publishes commands (via `AsyncClient` from the
//! handlers) and consumes vehicle acks.
//!
//! Acks get the same treatment as telemetry in the ingestor. The PUBACK to
//! the broker goes out only after the ack is recorded in Postgres, so an API
//! crash can't lose an ack. A duplicate ack is harmless, because
//! `record_ack` is a conditional UPDATE.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use fleet_core::{CommandAck, MessageKind, VehicleTopic, topics};
use rumqttc::{AsyncClient, Event, EventLoop, Outgoing, Packet, Publish, QoS};
use sqlx::PgPool;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

struct AckMsg {
    publish: Publish,
    generation: u64,
}

/// Polls the event loop and forwards ack publishes to [`process_acks`].
/// Shutdown works like the ingestor: stop forwarding, wait for the processor
/// to drain, then DISCONNECT.
pub async fn run_eventloop(
    mut eventloop: EventLoop,
    client: AsyncClient,
    db: PgPool,
    connected: Arc<AtomicBool>,
    shutdown: CancellationToken,
) {
    let generation = Arc::new(AtomicU64::new(0));
    let (tx, rx) = mpsc::channel::<AckMsg>(1000);
    let processor_done = CancellationToken::new();
    let processor = {
        let (client, generation, done) = (
            client.clone(),
            Arc::clone(&generation),
            processor_done.clone(),
        );
        tokio::spawn(async move {
            let _guard = done.drop_guard();
            process_acks(rx, client, db, generation).await;
        })
    };

    let mut tx = Some(tx);
    let mut disconnecting = false;
    let mut backoff = Duration::from_millis(250);
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled(), if tx.is_some() => tx = None,
            () = processor_done.cancelled(), if !disconnecting => {
                tx = None;
                disconnecting = true;
                if client.try_disconnect().is_err() {
                    break;
                }
            }
            event = eventloop.poll() => match event {
                Ok(Event::Incoming(Packet::ConnAck(_))) => {
                    generation.fetch_add(1, Ordering::Relaxed);
                    connected.store(true, Ordering::Relaxed);
                    backoff = Duration::from_millis(250);
                    info!("api connected to broker");
                    if let Err(e) = client.try_subscribe(topics::ALL_ACKS, QoS::AtLeastOnce) {
                        warn!(error = %e, "could not queue SUBSCRIBE");
                    }
                }
                Ok(Event::Incoming(Packet::Publish(publish))) => {
                    let Some(sender) = tx.as_ref() else { continue };
                    let msg = AckMsg { publish, generation: generation.load(Ordering::Relaxed) };
                    tokio::select! {
                        biased;
                        () = shutdown.cancelled() => tx = None,
                        sent = sender.send(msg) => if sent.is_err() { tx = None },
                    }
                }
                Ok(Event::Outgoing(Outgoing::Disconnect)) => break,
                Ok(_) => {}
                Err(e) => {
                    connected.store(false, Ordering::Relaxed);
                    if disconnecting {
                        break;
                    }
                    warn!(error = %e, "api mqtt connection error; reconnecting");
                    tokio::select! {
                        () = processor_done.cancelled() => break,
                        () = tokio::time::sleep(backoff) => {}
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                }
            }
        }
    }
    connected.store(false, Ordering::Relaxed);
    if let Err(e) = processor.await {
        warn!(error = %e, "ack processor panicked");
    }
}

async fn process_acks(
    mut rx: mpsc::Receiver<AckMsg>,
    client: AsyncClient,
    db: PgPool,
    generation: Arc<AtomicU64>,
) {
    while let Some(msg) = rx.recv().await {
        if let Err(e) = record(&db, &msg.publish).await {
            // Leave it un-acked. The broker redelivers after reconnect.
            warn!(error = %e, "could not record command ack; leaving it for redelivery");
            continue;
        }
        if msg.generation == generation.load(Ordering::Relaxed)
            && let Err(e) = client.try_ack(&msg.publish)
        {
            warn!(error = %e, "could not queue PUBACK");
        }
    }
}

/// Validates and stores one ack. Malformed or spoofed acks are logged and
/// treated as handled (`Ok`), since retrying them would never succeed.
async fn record(db: &PgPool, publish: &Publish) -> Result<(), sqlx::Error> {
    let vehicle = match VehicleTopic::parse(&publish.topic) {
        Ok(VehicleTopic {
            vehicle_id,
            kind: MessageKind::Acks,
        }) => vehicle_id,
        _ => {
            warn!(topic = %publish.topic, "ignoring publish on unexpected topic");
            return Ok(());
        }
    };
    let ack: CommandAck = match serde_json::from_slice(&publish.payload) {
        Ok(a) => a,
        Err(e) => {
            warn!(vehicle, error = %e, "ignoring malformed ack");
            return Ok(());
        }
    };
    if ack.vehicle_id != vehicle {
        warn!(topic_vehicle = vehicle, payload_vehicle = %ack.vehicle_id, "ignoring ack with mismatched vehicle id");
        return Ok(());
    }
    let mut conn = db.acquire().await?;
    match fleet_db::commands::record_ack(&mut conn, &ack).await? {
        Some(row) => info!(command_id = %row.id, vehicle, status = %row.status, "command acked"),
        None => debug!(command_id = %ack.command_id, "ack ignored (duplicate, expired or unknown)"),
    }
    Ok(())
}
