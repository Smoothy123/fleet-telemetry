//! API integration tests: the real axum router (driven in-process with
//! `tower::ServiceExt::oneshot`, no TCP port), a per-test Postgres database,
//! and the real broker with a tiny fake vehicle that acks commands.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::time::Duration;

use api::{Api, Config};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::Utc;
use fleet_core::{AckStatus, Command, CommandAck, topics};
use fleet_db::telemetry::NewTelemetry;
use rumqttc::{AsyncClient, Event, MqttOptions, Packet, QoS};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

fn mqtt_host() -> String {
    std::env::var("MQTT_HOST").unwrap_or_else(|_| "localhost".into())
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}{}x{}", nanos % 1_000_000_000, std::process::id())
}

fn config(client_id: &str) -> Config {
    Config {
        listen_addr: "127.0.0.1:0".parse().unwrap(),
        database_url: String::new(),
        db_max_connections: 5,
        mqtt_host: mqtt_host(),
        mqtt_port: 1883,
        client_id: client_id.into(),
        persistent_session: false,
        offline_after_secs: 30,
        command_ttl_secs: 60,
        rollout_tick_ms: 200,
    }
}

/// Sends one request through the router and returns (status, JSON body).
async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    key: Option<&str>,
) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(uri);
    if body.is_some() {
        req = req.header("content-type", "application/json");
    }
    if let Some(k) = key {
        req = req.header("idempotency-key", k);
    }
    let req = req
        .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
        .unwrap();
    // `oneshot` consumes the service, so clone the Router (cheap: it's
    // Arc-backed).
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn seed_vehicle(pool: &PgPool, id: &str, samples: i64) {
    let mut conn = pool.acquire().await.unwrap();
    let now = Utc::now();
    fleet_db::vehicles::upsert_last_seen(&mut conn, &BTreeMap::from([(id.to_string(), now)]))
        .await
        .unwrap();
    let rows: Vec<_> = (0..samples)
        .map(|i| NewTelemetry {
            vehicle_id: id.into(),
            msg_id: i,
            ts: now - chrono::Duration::seconds(samples - i),
            lat: 12.9,
            lon: 77.6,
            speed: 30.0,
            battery_pct: 50.0 + i as f64,
            temp_c: 40.0,
        })
        .collect();
    fleet_db::telemetry::insert_batch(&mut conn, &rows)
        .await
        .unwrap();
}

/// A minimal vehicle: accepts `lock`/`unlock`, rejects anything else.
async fn fake_vehicle(id: &str) {
    let mut opts = MqttOptions::new(format!("fake-{id}"), mqtt_host(), 1883);
    opts.set_keep_alive(Duration::from_secs(10));
    let (client, mut eventloop) = AsyncClient::new(opts, 100);
    client
        .subscribe(topics::commands(id), QoS::AtLeastOnce)
        .await
        .unwrap();
    let id = id.to_owned();
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let mut ready = Some(ready_tx);
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Packet::SubAck(_))) => {
                    if let Some(tx) = ready.take() {
                        let _ = tx.send(());
                    }
                }
                Ok(Event::Incoming(Packet::Publish(p))) => {
                    let cmd: Command = serde_json::from_slice(&p.payload).unwrap();
                    let ok = matches!(cmd.name.as_str(), "lock" | "unlock");
                    let ack = CommandAck {
                        command_id: cmd.command_id,
                        vehicle_id: id.clone(),
                        status: if ok {
                            AckStatus::Accepted
                        } else {
                            AckStatus::Rejected
                        },
                        reason: (!ok).then(|| "unsupported".to_string()),
                        ts: fleet_core::now_millis(),
                    };
                    client
                        .try_publish(
                            topics::acks(&id),
                            QoS::AtLeastOnce,
                            false,
                            serde_json::to_vec(&ack).unwrap(),
                        )
                        .unwrap();
                }
                Ok(_) => {}
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    });
    tokio::time::timeout(Duration::from_secs(10), ready_rx)
        .await
        .unwrap()
        .unwrap();
}

async fn wait_for_status(app: &axum::Router, command_id: &str, want: &str) -> Value {
    for _ in 0..100 {
        let (status, body) = call(app, "GET", &format!("/commands/{command_id}"), None, None).await;
        assert_eq!(status, StatusCode::OK);
        if body["status"] == want {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("command {command_id} never reached status {want}");
}

async fn wait_mqtt_ready(app: &axum::Router) {
    for _ in 0..100 {
        if call(app, "GET", "/readyz", None, None).await.0 == StatusCode::OK {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("api never became ready");
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn read_endpoints(pool: PgPool) {
    let run = unique("rd");
    let id = format!("{run}-0");
    seed_vehicle(&pool, &id, 20).await;
    let shutdown = CancellationToken::new();
    let api = Api::start(
        &config(&format!("api-{run}")),
        pool.clone(),
        shutdown.clone(),
    );
    let app = api.router();

    let (status, body) = call(&app, "GET", "/vehicles", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let v = body
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["vehicle_id"] == id.as_str())
        .unwrap();
    assert_eq!(v["online"], true);

    let (status, body) = call(&app, "GET", &format!("/vehicles/{id}/latest"), None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["msg_id"], 19);

    let (status, _) = call(&app, "GET", "/vehicles/nobody/latest", None, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, body) = call(
        &app,
        "GET",
        &format!("/vehicles/{id}/history?limit=5"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 5);
    assert_eq!(body["items"][0]["msg_id"], 19, "newest first");

    // RFC 3339 window covering only the last ~5 samples.
    let from = (Utc::now() - chrono::Duration::milliseconds(5_500))
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let (status, body) = call(
        &app,
        "GET",
        &format!("/vehicles/{id}/history?from={from}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["count"], 5);

    let to = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let (status, _) = call(
        &app,
        "GET",
        &format!("/vehicles/{id}/history?from={to}&to={to}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "empty window rejected");
    let (status, _) = call(
        &app,
        "GET",
        &format!("/vehicles/{id}/history?limit=0"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = call(&app, "GET", "/vehicles/bad%2Fid/latest", None, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Dashboard + its data endpoints.
    let resp = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let html = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&html).contains("fleet-telemetry"));
    let (status, body) = call(&app, "GET", "/stats", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["telemetry_rows"], 20);
    assert_eq!(body["vehicles_online"], 1);
    let (status, body) = call(&app, "GET", "/fleet", None, None).await;
    assert_eq!(status, StatusCode::OK);
    let me = body
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["vehicle_id"] == id.as_str())
        .unwrap();
    assert_eq!(me["online"], true);
    assert_eq!(
        me["battery_pct"], 69.0,
        "latest sample (msg 19) is the newest by ts"
    );

    let (status, body) = call(&app, "GET", "/alerts?status=all", None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.as_array().unwrap().is_empty());
    let (status, _) = call(&app, "GET", "/alerts?status=weird", None, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    shutdown.cancel();
    api.wait().await;
}

#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs broker + postgres: docker compose up -d --wait"]
async fn command_lifecycle_with_idempotency(pool: PgPool) {
    let run = unique("cmd");
    let id = format!("{run}-0");
    seed_vehicle(&pool, &id, 1).await;
    fake_vehicle(&id).await;
    let shutdown = CancellationToken::new();
    let api = Api::start(
        &config(&format!("api-{run}")),
        pool.clone(),
        shutdown.clone(),
    );
    let app = api.router();
    wait_mqtt_ready(&app).await;
    let uri = format!("/vehicles/{id}/commands");

    // 1. Send: 202, recorded, published, then acked by the vehicle.
    let (status, body) = call(
        &app,
        "POST",
        &uri,
        Some(json!({"name": "lock"})),
        Some("req-1"),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let command_id = body["id"].as_str().unwrap().to_owned();
    let done = wait_for_status(&app, &command_id, "accepted").await;
    assert!(done["acked_at"].is_string());

    // 2. Client retry with the same key: same command, 200, not re-sent.
    let (status, body) = call(
        &app,
        "POST",
        &uri,
        Some(json!({"name": "lock"})),
        Some("req-1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["id"], command_id.as_str());
    assert_eq!(body["status"], "accepted");

    // 3. Same key, different command: a client bug, so 422.
    let (status, _) = call(
        &app,
        "POST",
        &uri,
        Some(json!({"name": "unlock"})),
        Some("req-1"),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // 4. The vehicle rejects unsupported commands; the reason is recorded.
    let (status, body) = call(
        &app,
        "POST",
        &uri,
        Some(json!({"name": "self_destruct"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let rejected = wait_for_status(&app, body["id"].as_str().unwrap(), "rejected").await;
    assert_eq!(rejected["reason"], "unsupported");

    // 5. Validation and unknown vehicles.
    let (status, _) = call(
        &app,
        "POST",
        "/vehicles/ghost/commands",
        Some(json!({"name": "lock"})),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = call(&app, "POST", &uri, Some(json!({"name": ""})), None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, body) = call(&app, "GET", &uri, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.as_array().unwrap().len(),
        2,
        "exactly two commands recorded"
    );
    let (status, _) = call(&app, "GET", "/commands/not-a-uuid", None, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    shutdown.cancel();
    api.wait().await;
}

/// A duplicate or spoofed ack must not change a finished command.
#[sqlx::test(migrator = "fleet_db::MIGRATOR")]
#[ignore = "needs postgres: docker compose up -d --wait"]
async fn acks_are_idempotent_and_vehicle_checked(pool: PgPool) {
    let mut conn = pool.acquire().await.unwrap();
    let id = uuid::Uuid::new_v4();
    let params = json!(null);
    fleet_db::commands::create(
        &mut conn,
        fleet_db::commands::NewCommand {
            id,
            vehicle_id: "v1",
            name: "lock",
            params: &params,
            idempotency_key: None,
        },
    )
    .await
    .unwrap();
    let ack = |vehicle: &str, status| CommandAck {
        command_id: id.to_string(),
        vehicle_id: vehicle.into(),
        status,
        reason: None,
        ts: fleet_core::now_millis(),
    };
    // Ack from the wrong vehicle: ignored.
    assert!(
        fleet_db::commands::record_ack(&mut conn, &ack("v2", AckStatus::Accepted))
            .await
            .unwrap()
            .is_none()
    );
    // Real ack (arriving before mark_sent, a legal race): applied.
    assert!(
        fleet_db::commands::record_ack(&mut conn, &ack("v1", AckStatus::Accepted))
            .await
            .unwrap()
            .is_some()
    );
    // mark_sent afterwards must not regress the status.
    assert!(
        fleet_db::commands::mark_sent(&mut conn, id)
            .await
            .unwrap()
            .is_none()
    );
    // A contradictory duplicate: ignored.
    assert!(
        fleet_db::commands::record_ack(&mut conn, &ack("v1", AckStatus::Rejected))
            .await
            .unwrap()
            .is_none()
    );
    let row = fleet_db::commands::get(&mut conn, id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "accepted");

    // Expiry only touches in-flight commands.
    let expired =
        fleet_db::commands::expire_older_than(&mut conn, Utc::now() + chrono::Duration::seconds(1))
            .await
            .unwrap();
    assert_eq!(expired, 0);
}
