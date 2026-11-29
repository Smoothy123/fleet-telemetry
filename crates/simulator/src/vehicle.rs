//! One virtual vehicle: one MQTT connection, run as two tokio tasks.
//!
//! ```text
//!  publisher task                         event-loop task
//!  ─────────────                          ───────────────
//!  ticks → client.publish().await ──req──▶ eventloop.poll()  ◀──▶  broker
//!                                          │ commands in → try_publish(ack)
//! ```
//!
//! Why two tasks? rumqttc's `AsyncClient` only puts requests on a channel, and
//! the `EventLoop` must be polled to actually send them (plus pings and
//! reconnects). If one task did both and awaited `publish()` while the channel
//! was full, nothing would be polling the event loop to drain it: a deadlock.
//! Splitting them means a slow broker just makes the publisher wait
//! (backpressure), and the event loop keeps running.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use fleet_core::{Command, Heartbeat, now_millis, topics};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::{Rng, RngExt};
use rumqttc::{AsyncClient, Event, EventLoop, MqttOptions, Outgoing, Packet, QoS};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use crate::commands::{self, RecentIds};
use crate::model::{ReplayBuffer, VehicleModel};
use crate::stats::{Stats, inc};

/// Settings shared by every vehicle. Behind an `Arc`, so 1,000 vehicles share
/// one copy instead of cloning the strings 1,000 times.
#[derive(Debug, Clone)]
pub struct Settings {
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub telemetry_period: Duration,
    pub heartbeat_period: Duration,
    pub duplicate_rate: f64,
    pub overheat_rate: f64,
    /// Identifies this "boot" of the vehicles; see `model::first_msg_id`.
    pub boot_id: u32,
    pub ota_failure_rate: f64,
    pub ota_bad_versions: std::sync::Arc<[String]>,
}

/// How many requests can wait between the publisher and the event loop.
const REQUEST_CHANNEL_CAP: usize = 64;
const REPLAY_BUFFER_CAP: usize = 64;
const KEEP_ALIVE: Duration = Duration::from_secs(30);
const MAX_BACKOFF: Duration = Duration::from_secs(10);
const SHUTDOWN_GRACE: Duration = Duration::from_secs(3);

/// Runs one vehicle until `shutdown` is cancelled.
///
/// The arguments are *owned* (`String`, `Arc<..>`), not borrowed (`&str`).
/// `tokio::spawn` needs futures that are `'static`: the task may outlive the
/// caller's stack frame, so it can't hold references into it. Each vehicle
/// gets its own `String` id and a clone of the `Arc`s, which only bumps a
/// reference count.
pub async fn run(
    vehicle_id: String,
    settings: Arc<Settings>,
    stats: Arc<Stats>,
    seed: u64,
    shutdown: CancellationToken,
) -> anyhow::Result<()> {
    let mut opts = MqttOptions::new(&vehicle_id, &settings.mqtt_host, settings.mqtt_port);
    opts.set_keep_alive(KEEP_ALIVE);
    // A clean session is fine for a vehicle: it re-subscribes on every
    // connect. The *ingestor* will need a persistent session (Phase 2).
    opts.set_clean_session(true);

    let (client, eventloop) = AsyncClient::new(opts, REQUEST_CHANNEL_CAP);

    // Fault injection, decided once per vehicle from its seed so a run is
    // reproducible: does this vehicle's OTA install fail?
    let ota = commands::OtaBehaviour {
        install_fails: settings.ota_failure_rate > 0.0
            && StdRng::seed_from_u64(seed ^ 0x07A0_07A0).random_bool(settings.ota_failure_rate),
        bad_versions: std::sync::Arc::clone(&settings.ota_bad_versions),
    };

    // `client.clone()` is cheap: AsyncClient is just a channel sender.
    let mut eventloop_task = tokio::spawn(drive_eventloop(
        eventloop,
        client.clone(),
        vehicle_id.clone(),
        Arc::clone(&stats),
        shutdown.clone(),
        ota,
    ));

    let result = publish_loop(&vehicle_id, &client, &settings, &stats, seed, &shutdown).await;

    // Graceful shutdown: queue a DISCONNECT so the broker sees a clean exit,
    // then give the event loop a moment to flush. Timeouts make sure a dead
    // broker can't hang the shutdown.
    if tokio::time::timeout(SHUTDOWN_GRACE, client.disconnect())
        .await
        .is_err()
    {
        debug!(vehicle = %vehicle_id, "disconnect request timed out");
    }
    if tokio::time::timeout(SHUTDOWN_GRACE, &mut eventloop_task)
        .await
        .is_err()
    {
        debug!(vehicle = %vehicle_id, "event loop did not stop in time; aborting");
        eventloop_task.abort();
    }
    result
}

async fn publish_loop(
    vehicle_id: &str,
    client: &AsyncClient,
    settings: &Settings,
    stats: &Stats,
    seed: u64,
    shutdown: &CancellationToken,
) -> anyhow::Result<()> {
    // StdRng (not `rand::rng()`) because the thread-local RNG can't be held
    // across an `.await`: the task may move to another thread at each await.
    let mut rng = StdRng::seed_from_u64(seed);
    let mut model = VehicleModel::new(vehicle_id.to_owned(), settings.boot_id, &mut rng);
    if settings.overheat_rate > 0.0 && rng.random_bool(settings.overheat_rate) {
        info!(vehicle = %vehicle_id, "fault injected: overheating");
        model.set_overheating(true);
    }
    let mut replay = ReplayBuffer::new(REPLAY_BUFFER_CAP);

    let telemetry_topic = topics::telemetry(vehicle_id);
    let heartbeat_topic = topics::heartbeat(vehicle_id);

    // Start each vehicle at a random point in its period, so 1,000 vehicles
    // don't all publish in the same millisecond.
    let mut telemetry_tick = jittered_interval(settings.telemetry_period, &mut rng);
    let mut heartbeat_tick = jittered_interval(settings.heartbeat_period, &mut rng);
    let dt_secs = settings.telemetry_period.as_secs_f64();

    loop {
        // `select!` waits on all branches and runs the first one that's ready.
        // `biased` checks them in order, so shutdown always wins a tie.
        tokio::select! {
            biased;
            () = shutdown.cancelled() => return Ok(()),

            _ = telemetry_tick.tick() => {
                let sample = model.step(&mut rng, dt_secs, now_millis());
                let payload = serde_json::to_vec(&sample).context("serialising telemetry")?;
                // `publish` takes ownership of its payload, so the replay
                // buffer gets its own clone.
                replay.push(payload.clone());
                if send(client, &telemetry_topic, QoS::AtLeastOnce, payload, shutdown, stats).await {
                    inc(&stats.telemetry_sent);
                }

                // Sometimes re-send an old payload exactly: same msg_id, same
                // bytes. The ingestor must store it only once.
                if settings.duplicate_rate > 0.0
                    && rng.random_bool(settings.duplicate_rate)
                    && let Some(old) = replay.pick(&mut rng)
                    && send(client, &telemetry_topic, QoS::AtLeastOnce, old.clone(), shutdown, stats).await
                {
                    inc(&stats.duplicates_sent);
                }
            }

            _ = heartbeat_tick.tick() => {
                let hb = Heartbeat { vehicle_id: vehicle_id.to_owned(), ts: now_millis() };
                let payload = serde_json::to_vec(&hb).context("serialising heartbeat")?;
                // QoS 0: a lost heartbeat is replaced by the next one, and the
                // offline threshold is several heartbeat periods.
                if send(client, &heartbeat_topic, QoS::AtMostOnce, payload, shutdown, stats).await {
                    inc(&stats.heartbeats_sent);
                }
            }
        }
    }
}

/// Queues a publish. Returns `true` if it was queued.
///
/// `publish().await` waits while the request channel is full (that's the
/// backpressure). Racing it against `shutdown` means Ctrl-C still works even
/// if the broker is unreachable and the channel never drains.
async fn send(
    client: &AsyncClient,
    topic: &str,
    qos: QoS,
    payload: Vec<u8>,
    shutdown: &CancellationToken,
    stats: &Stats,
) -> bool {
    tokio::select! {
        biased;
        () = shutdown.cancelled() => false,
        res = client.publish(topic, qos, false, payload) => match res {
            Ok(()) => true,
            Err(e) => {
                inc(&stats.publish_errors);
                warn!(topic, error = %e, "publish failed");
                false
            }
        },
    }
}

fn jittered_interval<R: Rng>(period: Duration, rng: &mut R) -> tokio::time::Interval {
    let offset = period.mul_f64(rng.random_range(0.0..1.0));
    let mut interval = tokio::time::interval_at(Instant::now() + offset, period);
    // If we fall behind (e.g. the process was paused), skip the missed ticks
    // instead of firing a burst to catch up. That keeps the rate honest.
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    interval
}

/// Polls the MQTT event loop: (re)connects, subscribes to commands, answers
/// them, and stops after our DISCONNECT has been sent.
///
/// Rule for this task: never `.await` a client call here. The event loop is
/// what drains the client's channel, so waiting on that channel from inside it
/// can deadlock. Use the non-blocking `try_*` methods instead.
async fn drive_eventloop(
    mut eventloop: EventLoop,
    client: AsyncClient,
    vehicle_id: String,
    stats: Arc<Stats>,
    shutdown: CancellationToken,
    ota: commands::OtaBehaviour,
) {
    let commands_topic = topics::commands(&vehicle_id);
    let acks_topic = topics::acks(&vehicle_id);
    let mut recent_commands = RecentIds::new(128);
    let mut backoff = Duration::from_millis(250);
    let mut consecutive_failures: u32 = 0;

    loop {
        match eventloop.poll().await {
            Ok(Event::Incoming(Packet::ConnAck(_))) => {
                inc(&stats.connects);
                if consecutive_failures > 0 {
                    info!(vehicle = %vehicle_id, "reconnected");
                }
                consecutive_failures = 0;
                backoff = Duration::from_millis(250);
                // A clean session forgets subscriptions, so subscribe again on
                // every connect.
                if let Err(e) = client.try_subscribe(commands_topic.as_str(), QoS::AtLeastOnce) {
                    warn!(vehicle = %vehicle_id, error = %e, "could not queue subscribe");
                }
            }
            Ok(Event::Incoming(Packet::Publish(p))) if p.topic == commands_topic => {
                handle_command(
                    &client,
                    &vehicle_id,
                    &acks_topic,
                    &p.payload,
                    &mut recent_commands,
                    &stats,
                    &ota,
                );
            }
            Ok(Event::Incoming(Packet::PubAck(_))) => inc(&stats.pubacks_received),
            Ok(Event::Outgoing(Outgoing::Disconnect)) => return,
            Ok(_) => {}
            Err(e) => {
                if shutdown.is_cancelled() {
                    return;
                }
                inc(&stats.connection_errors);
                consecutive_failures += 1;
                // Warn once per outage, not 1,000 vehicles x every retry.
                if consecutive_failures == 1 {
                    warn!(vehicle = %vehicle_id, error = %e, "mqtt connection lost; retrying");
                } else {
                    debug!(vehicle = %vehicle_id, error = %e, attempt = consecutive_failures, "reconnect failed");
                }
                // Exponential backoff, so a broker outage isn't followed by a
                // reconnect storm. Still exits promptly on shutdown.
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(MAX_BACKOFF);
            }
        }
    }
}

fn handle_command(
    client: &AsyncClient,
    vehicle_id: &str,
    acks_topic: &str,
    payload: &[u8],
    recent: &mut RecentIds,
    stats: &Stats,
    ota: &commands::OtaBehaviour,
) {
    inc(&stats.commands_received);
    let cmd: Command = match serde_json::from_slice(payload) {
        Ok(c) => c,
        Err(e) => {
            // No command_id means nothing to ack. Log it and move on.
            inc(&stats.commands_invalid);
            warn!(vehicle = %vehicle_id, error = %e, "ignoring malformed command");
            return;
        }
    };

    if recent.insert(&cmd.command_id) {
        info!(vehicle = %vehicle_id, command_id = %cmd.command_id, name = %cmd.name, "executing command");
    } else {
        inc(&stats.commands_duplicate);
        info!(vehicle = %vehicle_id, command_id = %cmd.command_id, "duplicate command; re-sending ack only");
    }

    let ack = commands::respond(&cmd, vehicle_id, now_millis(), ota);
    match serde_json::to_vec(&ack) {
        Ok(bytes) => match client.try_publish(acks_topic, QoS::AtLeastOnce, false, bytes) {
            Ok(()) => inc(&stats.acks_sent),
            Err(e) => {
                inc(&stats.publish_errors);
                warn!(vehicle = %vehicle_id, error = %e, "could not queue ack");
            }
        },
        Err(e) => warn!(vehicle = %vehicle_id, error = %e, "could not serialise ack"),
    }
}
