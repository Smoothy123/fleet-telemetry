-- Staged OTA rollouts: canary first, expand on success, halt on failures.
CREATE TABLE rollouts (
    id                    UUID        PRIMARY KEY,
    version               TEXT        NOT NULL,
    canary_pct            SMALLINT    NOT NULL CHECK (canary_pct BETWEEN 1 AND 100),
    failure_threshold_pct DOUBLE PRECISION NOT NULL CHECK (failure_threshold_pct BETWEEN 0 AND 100),
    -- canary -> full -> completed, or halted from either active stage.
    status                TEXT        NOT NULL DEFAULT 'canary'
                          CHECK (status IN ('canary', 'full', 'completed', 'halted')),
    halt_reason           TEXT,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Index justification: the controller polls only active rollouts. Partial,
-- so finished rollouts don't count.
CREATE INDEX rollouts_active_idx ON rollouts (created_at) WHERE status IN ('canary', 'full');

-- Which vehicles a rollout targets, in which stage, and the command sent (if
-- any yet). A NULL command_id means "not dispatched", which lets the
-- controller recover after a crash: anything in an active stage without a
-- command gets dispatched (idempotently) on the next tick.
CREATE TABLE rollout_targets (
    rollout_id UUID NOT NULL REFERENCES rollouts (id),
    vehicle_id TEXT NOT NULL,
    stage      TEXT NOT NULL CHECK (stage IN ('canary', 'full')),
    command_id UUID REFERENCES commands (id),
    PRIMARY KEY (rollout_id, vehicle_id)
);

-- Index justification: the PK (rollout_id, vehicle_id) serves "targets of a
-- rollout". This one serves "undispatched targets of a stage" without a full
-- scan of a large rollout.
CREATE INDEX rollout_targets_undispatched_idx ON rollout_targets (rollout_id, stage)
    WHERE command_id IS NULL;
