//! Telemetry writes (batched, deduplicated) and reads.

use chrono::{DateTime, Utc};
use fleet_core::Telemetry;
use serde::Serialize;
use sqlx::PgConnection;

/// A validated telemetry row, converted to database types.
#[derive(Debug, Clone, PartialEq)]
pub struct NewTelemetry {
    pub vehicle_id: String,
    pub msg_id: i64,
    pub ts: DateTime<Utc>,
    pub lat: f64,
    pub lon: f64,
    pub speed: f64,
    pub battery_pct: f64,
    pub temp_c: f64,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ConvertError {
    #[error("msg_id does not fit in BIGINT")]
    MsgId,
    #[error("timestamp out of range")]
    Timestamp,
}

/// `TryFrom` is the standard trait for a conversion that can fail. Taking
/// `&Telemetry` (a borrow) means the caller keeps the original.
impl TryFrom<&Telemetry> for NewTelemetry {
    type Error = ConvertError;

    fn try_from(t: &Telemetry) -> Result<Self, Self::Error> {
        Ok(Self {
            vehicle_id: t.vehicle_id.clone(),
            msg_id: i64::try_from(t.msg_id).map_err(|_| ConvertError::MsgId)?,
            ts: DateTime::from_timestamp_millis(t.ts).ok_or(ConvertError::Timestamp)?,
            lat: t.lat,
            lon: t.lon,
            speed: t.speed,
            battery_pct: t.battery_pct,
            temp_c: t.temp_c,
        })
    }
}

/// Inserts a batch in one statement and returns the keys that were actually
/// new. Rows whose (vehicle_id, msg_id) already exist are skipped by
/// `ON CONFLICT DO NOTHING`, so `rows.len() - returned.len()` is the number of
/// duplicates.
///
/// Why UNNEST? It sends one array per column, so the statement has 8 bind
/// parameters whatever the batch size. A multi-row `VALUES (...), (...)`
/// would need 8 per row and hit Postgres's 65,535-parameter limit around
/// 8,000 rows.
pub async fn insert_batch(
    conn: &mut PgConnection,
    rows: &[NewTelemetry],
) -> Result<Vec<(String, i64)>, sqlx::Error> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let n = rows.len();
    let mut vehicle_ids = Vec::with_capacity(n);
    let mut msg_ids = Vec::with_capacity(n);
    let mut ts = Vec::with_capacity(n);
    let mut lat = Vec::with_capacity(n);
    let mut lon = Vec::with_capacity(n);
    let mut speed = Vec::with_capacity(n);
    let mut battery = Vec::with_capacity(n);
    let mut temp = Vec::with_capacity(n);
    for r in rows {
        vehicle_ids.push(r.vehicle_id.as_str());
        msg_ids.push(r.msg_id);
        ts.push(r.ts);
        lat.push(r.lat);
        lon.push(r.lon);
        speed.push(r.speed);
        battery.push(r.battery_pct);
        temp.push(r.temp_c);
    }

    sqlx::query_as::<_, (String, i64)>(
        r#"
        INSERT INTO telemetry (vehicle_id, msg_id, ts, lat, lon, speed, battery_pct, temp_c)
        SELECT * FROM UNNEST(
            $1::text[], $2::int8[], $3::timestamptz[], $4::float8[],
            $5::float8[], $6::float8[], $7::float8[], $8::float8[]
        )
        ON CONFLICT (vehicle_id, msg_id) DO NOTHING
        RETURNING vehicle_id, msg_id
        "#,
    )
    .bind(&vehicle_ids)
    .bind(&msg_ids)
    .bind(&ts)
    .bind(&lat)
    .bind(&lon)
    .bind(&speed)
    .bind(&battery)
    .bind(&temp)
    .fetch_all(conn)
    .await
}

/// A stored telemetry row, as returned by the API.
#[derive(Debug, Clone, PartialEq, Serialize, sqlx::FromRow)]
pub struct TelemetryRow {
    pub vehicle_id: String,
    pub msg_id: i64,
    pub ts: DateTime<Utc>,
    pub lat: f64,
    pub lon: f64,
    pub speed: f64,
    pub battery_pct: f64,
    pub temp_c: f64,
    pub ingested_at: DateTime<Utc>,
}

/// Newest sample by device time. Served by `telemetry_vehicle_ts_idx`.
pub async fn latest(
    conn: &mut PgConnection,
    vehicle_id: &str,
) -> Result<Option<TelemetryRow>, sqlx::Error> {
    sqlx::query_as::<_, TelemetryRow>(
        "SELECT vehicle_id, msg_id, ts, lat, lon, speed, battery_pct, temp_c, ingested_at
         FROM telemetry WHERE vehicle_id = $1
         ORDER BY ts DESC LIMIT 1",
    )
    .bind(vehicle_id)
    .fetch_optional(conn)
    .await
}

/// Samples with `from <= ts < to`, newest first, at most `limit` rows.
/// Served by an index range scan on `telemetry_vehicle_ts_idx`.
pub async fn history(
    conn: &mut PgConnection,
    vehicle_id: &str,
    from: DateTime<Utc>,
    to: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<TelemetryRow>, sqlx::Error> {
    sqlx::query_as::<_, TelemetryRow>(
        "SELECT vehicle_id, msg_id, ts, lat, lon, speed, battery_pct, temp_c, ingested_at
         FROM telemetry
         WHERE vehicle_id = $1 AND ts >= $2 AND ts < $3
         ORDER BY ts DESC LIMIT $4",
    )
    .bind(vehicle_id)
    .bind(from)
    .bind(to)
    .bind(limit)
    .fetch_all(conn)
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conversion_rejects_out_of_range_values() {
        let mut t = Telemetry {
            vehicle_id: "v".into(),
            msg_id: 1,
            ts: 1_700_000_000_000,
            lat: 0.0,
            lon: 0.0,
            speed: 0.0,
            battery_pct: 50.0,
            temp_c: 20.0,
        };
        let row = NewTelemetry::try_from(&t).unwrap();
        assert_eq!(row.ts.timestamp_millis(), t.ts);
        t.msg_id = u64::MAX;
        assert_eq!(NewTelemetry::try_from(&t), Err(ConvertError::MsgId));
        t.msg_id = 1;
        t.ts = i64::MAX;
        assert_eq!(NewTelemetry::try_from(&t), Err(ConvertError::Timestamp));
    }
}
