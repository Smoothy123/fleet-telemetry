//! HTTP handlers.
//!
//! axum "extractors" (`State`, `Path`, `Query`, `Json`, `HeaderMap`) are
//! function arguments that axum fills in from the request. If one fails
//! (e.g. a malformed query string), axum responds 400 before the handler
//! runs.

use std::sync::atomic::Ordering;
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use fleet_core::{Command, topics};
use fleet_db::alerts::StatusFilter;
use fleet_db::commands::{CreateError, Created, NewCommand};
use rumqttc::QoS;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::AppState;
use crate::error::ApiError;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(ready))
        .route("/vehicles", get(list_vehicles))
        .route("/vehicles/{id}/latest", get(latest))
        .route("/vehicles/{id}/history", get(history))
        .route(
            "/vehicles/{id}/commands",
            post(send_command).get(list_commands),
        )
        .route("/commands/{id}", get(get_command))
        .route("/alerts", get(list_alerts))
        .with_state(state)
}

const MAX_LIMIT: i64 = 10_000;

/// Parses and validates a vehicle id from the path.
fn vehicle_id(raw: &str) -> Result<&str, ApiError> {
    fleet_core::topics::validate_vehicle_id(raw)
        .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    Ok(raw)
}

fn limit(requested: Option<i64>, default: i64) -> Result<i64, ApiError> {
    match requested.unwrap_or(default) {
        n @ 1..=MAX_LIMIT => Ok(n),
        n => Err(ApiError::BadRequest(format!(
            "limit must be 1..={MAX_LIMIT}, got {n}"
        ))),
    }
}

async fn ready(State(s): State<AppState>) -> impl IntoResponse {
    let db_ok = sqlx::query("SELECT 1").execute(&s.db).await.is_ok();
    let mqtt_ok = s.mqtt_connected.load(Ordering::Relaxed);
    let status = if db_ok && mqtt_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        Json(serde_json::json!({ "db": db_ok, "mqtt": mqtt_ok })),
    )
}

#[derive(Debug, Deserialize)]
struct LimitQuery {
    limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct VehicleView {
    vehicle_id: String,
    first_seen_at: DateTime<Utc>,
    last_seen_at: DateTime<Utc>,
    online: bool,
}

async fn list_vehicles(
    State(s): State<AppState>,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Vec<VehicleView>>, ApiError> {
    let mut conn = s.db.acquire().await?;
    let rows = fleet_db::vehicles::list(&mut conn, limit(q.limit, 1000)?).await?;
    let now = Utc::now();
    let views = rows
        .into_iter()
        .map(|v| VehicleView {
            online: now - v.last_seen_at < s.offline_after,
            vehicle_id: v.vehicle_id,
            first_seen_at: v.first_seen_at,
            last_seen_at: v.last_seen_at,
        })
        .collect();
    Ok(Json(views))
}

async fn latest(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<fleet_db::telemetry::TelemetryRow>, ApiError> {
    let id = vehicle_id(&id)?;
    let mut conn = s.db.acquire().await?;
    fleet_db::telemetry::latest(&mut conn, id)
        .await?
        .map(Json)
        .ok_or_else(|| ApiError::NotFound(format!("no telemetry for vehicle `{id}`")))
}

#[derive(Debug, Deserialize)]
struct HistoryQuery {
    /// RFC 3339, e.g. `2026-11-29T10:00:00Z`. Default: one hour before `to`.
    from: Option<DateTime<Utc>>,
    /// RFC 3339. Default: now.
    to: Option<DateTime<Utc>>,
    limit: Option<i64>,
}

#[derive(Debug, Serialize)]
struct History {
    vehicle_id: String,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    count: usize,
    /// Newest first. If `count == limit`, narrow the window to see older rows.
    items: Vec<fleet_db::telemetry::TelemetryRow>,
}

async fn history(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<HistoryQuery>,
) -> Result<Json<History>, ApiError> {
    let id = vehicle_id(&id)?;
    let to = q.to.unwrap_or_else(Utc::now);
    let from = q.from.unwrap_or(to - chrono::Duration::hours(1));
    if from >= to {
        return Err(ApiError::BadRequest("`from` must be before `to`".into()));
    }
    let mut conn = s.db.acquire().await?;
    let items =
        fleet_db::telemetry::history(&mut conn, id, from, to, limit(q.limit, 1000)?).await?;
    Ok(Json(History {
        vehicle_id: id.to_owned(),
        from,
        to,
        count: items.len(),
        items,
    }))
}

#[derive(Debug, Deserialize)]
struct AlertsQuery {
    vehicle_id: Option<String>,
    /// `active` (default), `cleared` or `all`.
    status: Option<String>,
    limit: Option<i64>,
}

async fn list_alerts(
    State(s): State<AppState>,
    Query(q): Query<AlertsQuery>,
) -> Result<Json<Vec<fleet_db::alerts::AlertRow>>, ApiError> {
    let status = match q.status.as_deref().unwrap_or("active") {
        "active" => StatusFilter::Active,
        "cleared" => StatusFilter::Cleared,
        "all" => StatusFilter::All,
        other => {
            return Err(ApiError::BadRequest(format!(
                "status must be active, cleared or all; got `{other}`"
            )));
        }
    };
    if let Some(v) = &q.vehicle_id {
        vehicle_id(v)?;
    }
    let mut conn = s.db.acquire().await?;
    let rows = fleet_db::alerts::list(
        &mut conn,
        q.vehicle_id.as_deref(),
        status,
        limit(q.limit, 100)?,
    )
    .await?;
    Ok(Json(rows))
}

#[derive(Debug, Deserialize)]
pub struct SendCommand {
    pub name: String,
    #[serde(default)]
    pub params: serde_json::Value,
}

/// Records the command, publishes it to `vehicles/{id}/commands` (QoS 1) and
/// returns `202 Accepted`. The outcome comes later, when the vehicle acks.
/// Poll `GET /commands/{id}` for it.
///
/// With an `Idempotency-Key` header, a retry returns the original command
/// (`200`) and does not publish again.
async fn send_command(
    State(s): State<AppState>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SendCommand>,
) -> Result<impl IntoResponse, ApiError> {
    let vehicle = vehicle_id(&id)?;
    let name = body.name.trim();
    if name.is_empty() || name.len() > 64 {
        return Err(ApiError::BadRequest(
            "`name` must be 1-64 characters".into(),
        ));
    }
    let key = match headers.get("idempotency-key") {
        None => None,
        Some(v) => match v.to_str() {
            Ok(k) if !k.is_empty() && k.len() <= 255 => Some(k.to_owned()),
            _ => {
                return Err(ApiError::BadRequest(
                    "Idempotency-Key must be 1-255 visible ASCII characters".into(),
                ));
            }
        },
    };

    let mut conn = s.db.acquire().await?;
    if fleet_db::vehicles::get(&mut conn, vehicle).await?.is_none() {
        return Err(ApiError::NotFound(format!("unknown vehicle `{vehicle}`")));
    }

    let created = fleet_db::commands::create(
        &mut conn,
        NewCommand {
            id: Uuid::new_v4(),
            vehicle_id: vehicle,
            name,
            params: &body.params,
            idempotency_key: key.as_deref(),
        },
    )
    .await;
    let row = match created {
        Ok(Created::New(row)) => row,
        Ok(Created::Existing(row)) => return Ok((StatusCode::OK, Json(row))),
        Err(CreateError::KeyReuse { .. }) => {
            return Err(ApiError::Conflict(
                "Idempotency-Key was already used with a different command".into(),
            ));
        }
        Err(CreateError::Db(e)) => return Err(e.into()),
    };

    let payload = serde_json::to_vec(&Command {
        command_id: row.id.to_string(),
        name: row.name.clone(),
        params: row.params.clone(),
    })
    .map_err(|e| ApiError::Internal(e.into()))?;

    // `publish` resolves once the message is queued in the MQTT client, not
    // when the broker confirms it. The timeout stops a long broker outage
    // (full queue) from hanging the request.
    let publish = s
        .mqtt
        .publish(topics::commands(vehicle), QoS::AtLeastOnce, false, payload);
    match tokio::time::timeout(Duration::from_secs(5), publish).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            fleet_db::commands::mark_failed(&mut conn, row.id, &e.to_string()).await?;
            return Err(ApiError::Unavailable("could not publish command".into()));
        }
        Err(_) => {
            fleet_db::commands::mark_failed(&mut conn, row.id, "broker unavailable").await?;
            return Err(ApiError::Unavailable("broker unavailable".into()));
        }
    }
    let row = match fleet_db::commands::mark_sent(&mut conn, row.id).await? {
        Some(sent) => sent,
        // The ack already arrived and moved it past `sent`.
        None => fleet_db::commands::get(&mut conn, row.id)
            .await?
            .unwrap_or(row),
    };
    tracing::info!(command_id = %row.id, vehicle, name = %row.name, "command sent");
    Ok((StatusCode::ACCEPTED, Json(row)))
}

async fn get_command(
    State(s): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<fleet_db::commands::CommandRow>, ApiError> {
    let id = Uuid::parse_str(&id)
        .map_err(|_| ApiError::BadRequest("command id must be a UUID".into()))?;
    let mut conn = s.db.acquire().await?;
    fleet_db::commands::get(&mut conn, id)
        .await?
        .map(Json)
        .ok_or_else(|| ApiError::NotFound(format!("unknown command `{id}`")))
}

async fn list_commands(
    State(s): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<LimitQuery>,
) -> Result<Json<Vec<fleet_db::commands::CommandRow>>, ApiError> {
    let id = vehicle_id(&id)?;
    let mut conn = s.db.acquire().await?;
    Ok(Json(
        fleet_db::commands::list_for_vehicle(&mut conn, id, limit(q.limit, 100)?).await?,
    ))
}
