-- Vehicles we've heard from. One row per vehicle, updated once per batch (not
-- once per message), which keeps write amplification low.
CREATE TABLE vehicles (
    vehicle_id    TEXT PRIMARY KEY,
    first_seen_at TIMESTAMPTZ NOT NULL,
    -- Server receive time (not device time) of the latest telemetry or
    -- heartbeat. Offline detection compares it against the server clock, so
    -- it must not depend on a device clock that might be wrong.
    last_seen_at  TIMESTAMPTZ NOT NULL
);

-- Index justification: GET /vehicles lists the most recently active vehicles
-- first, and offline seeding at startup filters on recent last_seen_at.
CREATE INDEX vehicles_last_seen_idx ON vehicles (last_seen_at DESC);

CREATE TABLE telemetry (
    vehicle_id  TEXT             NOT NULL,
    msg_id      BIGINT           NOT NULL CHECK (msg_id >= 0),
    ts          TIMESTAMPTZ      NOT NULL, -- device time of the sample
    lat         DOUBLE PRECISION NOT NULL,
    lon         DOUBLE PRECISION NOT NULL,
    speed       DOUBLE PRECISION NOT NULL,
    battery_pct DOUBLE PRECISION NOT NULL,
    temp_c      DOUBLE PRECISION NOT NULL,
    ingested_at TIMESTAMPTZ      NOT NULL DEFAULT now(),

    -- THE dedup mechanism. MQTT QoS 1 is at-least-once, so the same
    -- (vehicle_id, msg_id) can arrive several times. The ingestor inserts with
    -- ON CONFLICT DO NOTHING, so a duplicate is a no-op at the database. This
    -- holds across ingestor restarts and multiple ingestors, which an
    -- in-memory "seen" set would not.
    PRIMARY KEY (vehicle_id, msg_id)
);
-- No foreign key to vehicles: this is the hot, append-heavy table, and an FK
-- check on every row costs an extra index lookup. The vehicles row is upserted
-- in the same transaction as the telemetry insert, so they can't drift apart.

-- Index justification: the primary key orders by msg_id, which can't serve
-- time-range queries. GET /vehicles/{id}/latest (ORDER BY ts DESC LIMIT 1) and
-- GET /vehicles/{id}/history?from&to both need (vehicle_id, ts). DESC matches
-- the newest-first access pattern.
CREATE INDEX telemetry_vehicle_ts_idx ON telemetry (vehicle_id, ts DESC);
