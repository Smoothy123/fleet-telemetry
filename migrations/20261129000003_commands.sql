-- Cloud -> vehicle commands and their lifecycle:
--
--   pending --publish--> sent --vehicle ack--> accepted | rejected
--      |                   |
--      +--publish failed--> failed      +--no ack within TTL--> expired
CREATE TABLE commands (
    id              UUID        PRIMARY KEY,
    vehicle_id      TEXT        NOT NULL,
    name            TEXT        NOT NULL,
    params          JSONB       NOT NULL DEFAULT 'null'::jsonb,
    status          TEXT        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'sent', 'accepted', 'rejected', 'failed', 'expired')),
    reason          TEXT,       -- why it was rejected / failed / expired
    -- Client-supplied key that makes POST safe to retry: same key, same
    -- command. This is the payments-API pattern (e.g. Stripe's
    -- Idempotency-Key). Sending "unlock" twice because a client retried a
    -- timed-out request is the vehicle version of a double charge.
    idempotency_key TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at         TIMESTAMPTZ,
    acked_at        TIMESTAMPTZ
);

-- Index justification: enforces the idempotency guarantee (one command per
-- (vehicle, key)) and serves the lookup on retry. Partial, because most
-- commands may not carry a key.
CREATE UNIQUE INDEX commands_idempotency_idx ON commands (vehicle_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- Index justification: GET /vehicles/{id}/commands, newest first.
CREATE INDEX commands_vehicle_created_idx ON commands (vehicle_id, created_at DESC);

-- Index justification: the expiry sweeper scans only in-flight commands. A
-- partial index keeps that scan small even with millions of finished ones.
CREATE INDEX commands_inflight_idx ON commands (created_at) WHERE status IN ('pending', 'sent');
