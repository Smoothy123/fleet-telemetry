-- One row per alert episode: raised once, cleared once (or still active).
CREATE TABLE alerts (
    id          BIGSERIAL PRIMARY KEY,
    vehicle_id  TEXT        NOT NULL,
    kind        TEXT        NOT NULL CHECK (kind IN ('low_battery', 'high_temp', 'offline')),
    message     TEXT        NOT NULL,
    value       DOUBLE PRECISION,        -- reading that triggered it, if any
    raised_at   TIMESTAMPTZ NOT NULL,
    cleared_at  TIMESTAMPTZ,             -- NULL = still active
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Index justification (and an invariant): at most ONE active alert per
-- (vehicle, kind). Raising uses INSERT ... ON CONFLICT DO NOTHING against
-- this partial index, so a re-raise after an ingestor restart, or a duplicate
-- delivery, can't create a second active alert. Partial (WHERE cleared_at IS
-- NULL), so cleared history doesn't count and the index stays small. It also
-- serves the "clear the active alert for (vehicle, kind)" UPDATE.
CREATE UNIQUE INDEX alerts_one_active_idx ON alerts (vehicle_id, kind) WHERE cleared_at IS NULL;

-- Index justification: GET /alerts lists newest first, optionally per vehicle.
CREATE INDEX alerts_vehicle_raised_idx ON alerts (vehicle_id, raised_at DESC);
CREATE INDEX alerts_raised_idx ON alerts (raised_at DESC);
