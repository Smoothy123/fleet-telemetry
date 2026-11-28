//! Sending a command: record it, publish it, mark it sent. Shared by
//! `POST /vehicles/{id}/commands` and the rollout controller, so both get the
//! same idempotency and failure handling.

use std::time::Duration;

use fleet_core::{Command, topics};
use fleet_db::commands::{CommandRow, CreateError, Created, NewCommand};
use rumqttc::QoS;
use uuid::Uuid;

use crate::AppState;
use crate::error::ApiError;

pub enum Dispatched {
    /// Recorded and published now.
    New(CommandRow),
    /// The idempotency key matched an earlier command; nothing was published.
    Existing(CommandRow),
}

/// Records the command and publishes it to `vehicles/{id}/commands` (QoS 1).
///
/// If publishing fails, the command is marked `failed` (it was never handed
/// to the broker) and `Unavailable` is returned. The caller doesn't need to
/// clean up.
pub async fn dispatch(
    state: &AppState,
    vehicle: &str,
    name: &str,
    params: &serde_json::Value,
    idempotency_key: Option<&str>,
) -> Result<Dispatched, ApiError> {
    let mut conn = state.db.acquire().await?;
    let created = fleet_db::commands::create(
        &mut conn,
        NewCommand {
            id: Uuid::new_v4(),
            vehicle_id: vehicle,
            name,
            params,
            idempotency_key,
        },
    )
    .await;
    let row = match created {
        Ok(Created::New(row)) => row,
        Ok(Created::Existing(row)) => return Ok(Dispatched::Existing(row)),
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

    // `publish` resolves once the message is queued in the MQTT client (the
    // dedicated publisher connection), not when the broker confirms it. The
    // timeout stops a long broker outage (full queue) from hanging the
    // caller.
    let publish = state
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
    Ok(Dispatched::New(row))
}
