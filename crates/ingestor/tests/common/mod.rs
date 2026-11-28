//! Helpers shared by the ingestor's integration-test binaries.

// Test code: a panic *is* the failure report, so unwrap/expect are fine here.
// Each test binary uses a different subset of these helpers.
#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fleet_core::Alert;
use ingestor::{Config, Metrics};
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub fn mqtt_host() -> String {
    std::env::var("MQTT_HOST").unwrap_or_else(|_| "localhost".into())
}

/// Short unique tag for this test run. Vehicle ids are limited to
/// [A-Za-z0-9_-].
pub fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}{}x{}", nanos % 1_000_000_000, std::process::id())
}

pub fn test_config(client_id: &str, persistent: bool) -> Config {
    Config {
        mqtt_host: mqtt_host(),
        mqtt_port: 1883,
        client_id: client_id.into(),
        persistent_session: persistent,
        database_url: String::new(), // unused: the pool is passed in
        db_max_connections: 5,
        batch_max: 100,
        batch_linger_ms: 20,
        broker_inflight_window: 100,
        channel_capacity: 1000,
        metrics_addr: "127.0.0.1:0".parse().unwrap(),
        low_battery_pct: 20.0,
        low_battery_hold_secs: 1,
        high_temp_c: 90.0,
        offline_after_secs: 2,
    }
}

pub struct Running {
    pub shutdown: CancellationToken,
    pub metrics: Arc<Metrics>,
    pub handle: JoinHandle<anyhow::Result<()>>,
}

impl Running {
    pub async fn start(pool: &PgPool, client_id: &str, persistent: bool) -> Self {
        let shutdown = CancellationToken::new();
        let metrics = Arc::new(Metrics::default());
        let handle = tokio::spawn(ingestor::run(
            test_config(client_id, persistent),
            pool.clone(),
            Arc::clone(&metrics),
            shutdown.clone(),
        ));
        let m = Arc::clone(&metrics);
        wait_until("ingestor subscribed", || {
            let m = Arc::clone(&m);
            async move { m.subscribed.load(Ordering::Relaxed) > 0 }
        })
        .await;
        Self {
            shutdown,
            metrics,
            handle,
        }
    }

    pub async fn stop(self) {
        self.shutdown.cancel();
        self.handle.await.unwrap().unwrap();
    }
}

/// A plain MQTT publisher that counts PUBACKs, so the test knows when the
/// broker has accepted everything.
pub struct Publisher {
    client: AsyncClient,
    pubacks: Arc<AtomicU64>,
    sent: u64,
}

impl Publisher {
    pub async fn connect(client_id: &str) -> Self {
        let mut opts = MqttOptions::new(client_id, mqtt_host(), 1883);
        opts.set_keep_alive(Duration::from_secs(10));
        let (client, mut eventloop) = AsyncClient::new(opts, 1000);
        let pubacks = Arc::new(AtomicU64::new(0));
        let counter = Arc::clone(&pubacks);
        tokio::spawn(async move {
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Packet::PubAck(_))) => {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    Ok(_) => {}
                    Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
        });
        Self {
            client,
            pubacks,
            sent: 0,
        }
    }

    pub async fn publish(&mut self, topic: &str, payload: Vec<u8>) {
        self.client
            .publish(topic, QoS::AtLeastOnce, false, payload)
            .await
            .unwrap();
        self.sent += 1;
    }

    pub async fn wait_acked(&self) {
        let (sent, acks) = (self.sent, Arc::clone(&self.pubacks));
        wait_until("broker acked all publishes", || {
            let acks = Arc::clone(&acks);
            async move { acks.load(Ordering::Relaxed) >= sent }
        })
        .await;
    }
}

pub fn telemetry(vehicle: &str, msg_id: u64) -> Vec<u8> {
    telemetry_at(vehicle, msg_id, fleet_core::now_millis(), 70.0)
}

pub fn telemetry_at(vehicle: &str, msg_id: u64, ts: i64, battery_pct: f64) -> Vec<u8> {
    serde_json::to_vec(&fleet_core::Telemetry {
        vehicle_id: vehicle.into(),
        msg_id,
        ts,
        lat: 12.9,
        lon: 77.6,
        speed: 40.0,
        battery_pct,
        temp_c: 35.0,
    })
    .unwrap()
}

/// Subscribes to `topic` and collects every alert published there.
///
/// `std::sync::Mutex` is fine here: it's held only for a quick push or read,
/// never across an `.await`. Holding a std Mutex across an await can block a
/// runtime thread, or deadlock if the task resumes on another thread.
pub async fn collect_alerts(client_id: &str, topic: &str) -> Arc<Mutex<Vec<Alert>>> {
    let mut opts = MqttOptions::new(client_id, mqtt_host(), 1883);
    opts.set_keep_alive(Duration::from_secs(10));
    let (client, mut eventloop) = AsyncClient::new(opts, 100);
    client.subscribe(topic, QoS::AtLeastOnce).await.unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let subscribed = Arc::new(AtomicU64::new(0));
    let (sink, flag) = (Arc::clone(&seen), Arc::clone(&subscribed));
    tokio::spawn(async move {
        let _keep_client_alive = client;
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Packet::SubAck(_))) => {
                    flag.store(1, Ordering::Relaxed);
                }
                Ok(Event::Incoming(Packet::Publish(p))) => {
                    if let Ok(alert) = serde_json::from_slice::<Alert>(&p.payload) {
                        sink.lock().unwrap().push(alert);
                    }
                }
                Ok(_) => {}
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    });
    wait_until("alert subscriber ready", || {
        let flag = Arc::clone(&subscribed);
        async move { flag.load(Ordering::Relaxed) == 1 }
    })
    .await;
    seen
}

pub async fn active_alerts(pool: &PgPool, vehicle: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT kind FROM alerts WHERE vehicle_id = $1 AND cleared_at IS NULL ORDER BY kind",
    )
    .bind(vehicle)
    .fetch_all(pool)
    .await
    .unwrap()
}

pub async fn wait_until<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        if check().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("timed out waiting for: {what}");
}

pub async fn count_rows(pool: &PgPool, prefix: &str) -> (i64, i64) {
    sqlx::query_as(
        "SELECT count(*), count(DISTINCT (vehicle_id, msg_id))
         FROM telemetry WHERE vehicle_id LIKE $1 || '%'",
    )
    .bind(prefix)
    .fetch_one(pool)
    .await
    .unwrap()
}
