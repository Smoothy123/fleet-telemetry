# fleet-telemetry

A connected-vehicle telemetry pipeline in Rust, built on Bytebeam's
[rumqtt](https://github.com/bytebeamio/rumqtt): vehicles publish over MQTT
(rumqttd broker, rumqttc client), an ingestor stores telemetry in Postgres
exactly once per message, a pure rules engine raises alerts, and an HTTP API
serves data and sends commands back to vehicles.

```bash
docker compose up --build        # broker, Postgres, ingestor, API and a 50-vehicle simulator
open http://localhost:8080       # live dashboard
```

**Live demo:** `scripts/demo.sh` walks through the whole system in about 10 minutes. It covers
replayed duplicates, a SIGKILLed ingestor losing nothing, a whole-fleet outage, idempotent
commands, and a bad OTA release halting at its canary, checking each claim against the
data as it goes. Run of show: [docs/DEMO.md](docs/DEMO.md).

## Architecture

```mermaid
flowchart LR
    subgraph Vehicles
        SIM["simulator<br/>N vehicles, 1 MQTT connection each"]
    end
    subgraph Broker
        B[("rumqttd")]
    end
    subgraph Ingestor
        MQ["MQTT task<br/>(manual acks)"] -->|"bounded mpsc<br/>(backpressure)"| W["batch writer"]
        W -->|"newly inserted rows only"| R["rules engine<br/>(pure function)"]
        R --> AP["alert publisher<br/>(own connection)"]
    end
    subgraph API
        H["axum handlers"] --> CP["command publisher<br/>(own connection)"]
        AK["ack consumer<br/>(manual acks)"]
    end
    PG[("PostgreSQL")]

    SIM -->|"vehicles/{id}/telemetry QoS1<br/>vehicles/{id}/heartbeat QoS0"| B
    B --> MQ
    W -->|"BEGIN; upsert vehicles; INSERT … ON CONFLICT DO NOTHING; COMMIT<br/>then PUBACK"| PG
    R -->|"alerts (idempotent)"| PG
    AP -->|"alerts/{id} QoS1"| B
    CP -->|"vehicles/{id}/commands QoS1"| B
    B -->|commands| SIM
    SIM -->|"vehicles/{id}/acks QoS1"| B
    B --> AK
    AK -->|"conditional UPDATE, then PUBACK"| PG
    H <-->|queries| PG
```

| Crate | What it is |
|---|---|
| `fleet-core` | Wire types, topic layout, validation. Plain data, no I/O. |
| `rules` | The alert engine. Depends **only** on `fleet-core`, so it *cannot* do I/O. |
| `fleet-db` | Every SQL query, embedded migrations, connection pool. |
| `fleet-runtime` | Logging, graceful-shutdown signal, publish-only MQTT connection. |
| `simulator` | Virtual vehicles: telemetry, heartbeats, replays, command acks, fault injection. |
| `ingestor` | MQTT → validate → batch → Postgres → rules → alerts. Exposes `/metrics`. |
| `api` | axum HTTP API plus the command lifecycle over MQTT. |

### Topics

| Topic | Direction | QoS |
|---|---|---|
| `vehicles/{id}/telemetry` | vehicle → cloud | 1 |
| `vehicles/{id}/heartbeat` | vehicle → cloud | 0 (the next one replaces a lost one; offline threshold = several periods) |
| `vehicles/{id}/commands` | cloud → vehicle | 1 |
| `vehicles/{id}/acks` | vehicle → cloud | 1 |
| `alerts/{id}` | cloud → subscribers | 1 |

## Running it

```bash
docker compose up --build -d --wait          # everything, including a 50-vehicle demo simulator
docker compose logs -f ingestor              # JSON logs: batches, alerts
```

| Port | Service |
|---|---|
| 8080 | API, and the live dashboard at `/` |
| 9100 | ingestor `/metrics` (Prometheus), `/healthz`, `/readyz` |
| 1883 | MQTT (rumqttd) |
| 5432 | Postgres (`fleet` / `fleet`, local only) |

### API

```bash
curl localhost:8080/vehicles                                   # with an `online` flag
curl localhost:8080/fleet                                      # each recent vehicle + its latest reading (dashboard)
curl localhost:8080/stats                                      # rows, vehicles online, active alerts, p95 latency (last 60 s)
curl localhost:8080/vehicles/veh-0001/latest
curl 'localhost:8080/vehicles/veh-0001/history?from=2026-11-29T10:00:00Z&to=2026-11-29T11:00:00Z&limit=500'
curl 'localhost:8080/alerts?status=active'                     # active | cleared | all, optional vehicle_id
curl -XPOST localhost:8080/vehicles/veh-0001/commands \
     -H 'content-type: application/json' -H 'Idempotency-Key: req-42' \
     -d '{"name":"lock"}'                                      # 202 + command; retry with same key -> 200, not re-sent
curl localhost:8080/commands/<id>                              # pending -> sent -> accepted | rejected | failed | expired

# Staged OTA rollout: 10% canary; halt if failures exceed 5% of vehicles targeted so far
curl -XPOST localhost:8080/rollouts -H 'content-type: application/json' \
     -d '{"version":"3.1.0","canary_pct":10,"failure_threshold_pct":5,"vehicle_ids":["veh-0000","veh-0001","..."]}'
curl localhost:8080/rollouts/<id>     # status canary -> full -> completed | halted, with per-stage counts
```

The demo simulator fails 10% of OTA installs (`SIM_OTA_FAILURE_RATE`), and version `3.0.1-bad`
fails on every vehicle (`SIM_OTA_BAD_VERSIONS`), so a canary halt can be shown on demand. A live run on the 50 demo
vehicles: with a 50% threshold, 3.1.0 passed its 5-vehicle canary, expanded, and completed
(8/50 installs failed). With a 0% threshold, 3.2.0's canary (a different 5 vehicles) had 2
failures and halted, so the other 45 vehicles never received it.

### Development

```bash
cargo test                          # unit tests; no Docker needed
./scripts/test-integration.sh       # + integration tests against real rumqttd + Postgres
./scripts/loadtest.sh               # 1,000 vehicles x 1 Hz x 60 s (VEHICLES, RATE_HZ, DURATION, DUP_RATE override)
cargo run -p simulator -- --help    # --vehicles, --rate-hz, --duplicate-rate, --overheat-rate, --seed, ...
```

CI (GitHub Actions) runs `fmt --check`, `clippy -D warnings` (with `unwrap`/`expect` denied
outside tests), unit tests, integration tests against the same Compose stack, and a Docker
image build.

## Design decisions

### At-least-once delivery + a unique constraint = exactly one row

MQTT QoS 1 guarantees *at least once*, so duplicates are normal: a lost PUBACK, a reconnect
(rumqttc re-sends un-acked messages, as MQTT requires) or the simulator's `--duplicate-rate`.
The ingestor doesn't try to prevent them. The `telemetry` primary key is
`(vehicle_id, msg_id)` and inserts use `ON CONFLICT DO NOTHING`. This holds across restarts and
across multiple ingestors, which an in-memory "seen" set would not. It's the same idea as an
idempotency key on a payment webhook. `RETURNING` reports which rows were new, so duplicates
are counted and never reach the rules engine.

**`msg_id = boot_id << 32 | sequence`.** A plain per-vehicle counter restarts at 1 when a
device reboots, and every new message then collides with the previous boot's ids and is
silently dropped as a "duplicate". This really happened: re-running the Compose demo stored
nothing until it was fixed. The high 32 bits identify the boot (a real device keeps a boot
counter in flash; the simulator uses its start time), and the low 32 bits count messages
within it. So gaps still reveal loss, and the dedup key and schema stay unchanged.

### Ack after commit

rumqttc acks automatically by default. With auto-ack, a crash between the ack and the DB commit
loses messages the broker considers delivered. The ingestor uses manual acks and sends each
PUBACK **only after the batch commits**, in receive order (required by MQTT 3.1.1). Two
subtleties:

- **Packet ids are per connection.** After a reconnect, the same id can name a different
  message, so acks for messages from an older connection are skipped. The broker redelivers
  them, and the unique constraint absorbs the duplicate.
- **Persistent session** (`clean_session = false`): the broker queues QoS 1 messages while the
  ingestor is down. An integration test publishes 30 messages with the ingestor stopped and
  checks all 30 arrive after restart.

### Batching

The writer collects up to `BATCH_MAX` messages or `BATCH_LINGER_MS` (50 ms) and writes them in
**one transaction with one statement**, using `INSERT … SELECT * FROM UNNEST($1::text[], …)`.
That's 8 array parameters whatever the batch size, so there's no 65,535-parameter limit. The
`vehicles.last_seen_at` upsert runs once per vehicle per batch (not per message) in **sorted key
order**, so two writers can never lock rows in opposite orders and deadlock. `GREATEST` keeps a
late batch from moving `last_seen_at` backwards.

It also **flushes early once the batch holds a full broker inflight window** of un-acked QoS 1
messages. More can't arrive until we ack, so lingering would only add idle time (see the
measured results below).

### Backpressure, end to end

`MQTT task → bounded channel (2,000) → writer`. If Postgres slows down, the channel fills, the
MQTT task waits on `send().await` and stops reading from the broker. Our un-acked messages fill
the broker's inflight window, and the broker stops sending. Memory stays bounded at every hop,
and nothing is dropped. A failed batch is retried with backoff and stays un-acked. On shutdown
during a DB outage it's abandoned *un-acked*, so the broker redelivers it later.

### A pure rules engine

```rust
fn step(vehicle_id: &str, state: VehicleState, input: Input, now: EpochMillis, cfg: &RuleConfig)
    -> (VehicleState, Vec<Alert>)
```

There's no I/O and no clock inside: `now` is a parameter. So "battery < 20 % for 29 s → nothing,
30 s → alert" is a table-driven unit test of plain function calls (13 scenarios, microseconds,
no sleeps or mocks).

- **Debounce** (battery < 20 % for 30 s) and **hysteresis** (clears at ≥ 25 %; temperature
  raises > 90 °C, clears ≤ 85 °C), so values wobbling around a threshold don't flood alerts.
- **Two clocks on purpose.** Threshold rules use the *device* timestamp, so a burst of buffered
  data after a dead zone is still judged over 30 s of the vehicle's own time. Offline detection
  uses *server* time, because silence can only be noticed by our own clock.
- Out-of-order samples count as liveness but can't move threshold state backwards.
- **Idempotent persistence**: a partial unique index allows at most one *active* alert per
  `(vehicle, kind)`. A re-raise after a restart is a no-op, and MQTT is published only on a
  real transition.
- **Restart-safe**: at startup the engine is seeded from the DB (last seen + active alerts), so
  a pre-restart alert can still clear, and a vehicle that went silent while we were down is
  flagged.

### Commands: idempotency, races and expiry

- `POST` with `Idempotency-Key` uses `INSERT … ON CONFLICT DO NOTHING` plus a re-select, which
  is race-free. A retry returns the original (200) **without re-publishing**. The same key with
  a different body returns 422.
- Each status change is a conditional `UPDATE … WHERE status IN (…)`, so races resolve in the
  database. An ack arriving before `sent` is recorded still wins. Duplicate and late acks are
  no-ops. An ack is accepted only from the vehicle the command was sent to.
- The vehicle dedups command ids too (QoS 1 can deliver a command twice): it runs a command
  once and re-acks duplicates.
- A sweeper marks commands with no ack after the TTL as `expired` (partial index on in-flight
  rows), so a command to an offline vehicle doesn't stay `sent` forever.

### Staged OTA rollouts (stretch goal)

`POST /rollouts` records the whole plan atomically: targets split into a *canary* slice and the
rest. A controller loop in the API then, for each active rollout, every tick:

1. **dispatches** any target in an active stage that has no command yet, through the same
   idempotent path as `POST /commands`, with key `rollout:{id}`;
2. **tallies** outcomes by joining targets to `commands` (one source of truth: acks and the
   expiry sweeper update commands; rejected, failed and expired all count as failures);
3. **decides** with a pure function, `rules::rollout::decide(stage, canary, full, threshold)`
   → wait | expand | complete | halt;
4. **applies** the decision with a conditional `UPDATE … WHERE status = $from`.

- **Halt rule:** halt once `failed / targeted-so-far` exceeds the threshold. That's the earliest
  moment the breach is *certain* (even if every pending vehicle succeeds), so one early failure
  among 50 pending doesn't trip it, and a doomed canary halts without waiting for stragglers.
- **Canary selection:** vehicles are ordered by a stable FNV-1a hash of `(rollout id, vehicle
  id)`, and the first ⌈pct⌉% become the canary. That's deterministic, unbiased by id order, and
  different per rollout, so the same cars aren't always the guinea pigs.
- **Crash- and replica-safe:** if the API dies between "status = full" and dispatching, the next
  tick dispatches the missing targets. The idempotency key means no vehicle gets an update twice.
  The conditional UPDATE means only one controller wins each transition.

### Separate MQTT connections for consuming and publishing

This was found by the load test (below). rumqttc sends our publishes **and** our PUBACKs
through one ordered queue, and stops reading that queue while its outgoing inflight window is
full. A burst of 1,000+ offline alerts filled it, so the ingestor's PUBACKs got stuck behind
the alerts. The broker, waiting on those acks, stopped delivering, and ingestion froze. Alerts
(ingestor) and commands (API) now go out on their own publish-only connection. A regression
test (`alert_storm.rs`) fails on the old code and passes on the new.

### Indexes (each justified in its migration)

| Index | Serves |
|---|---|
| `telemetry PRIMARY KEY (vehicle_id, msg_id)` | dedup |
| `telemetry (vehicle_id, ts DESC)` | `/latest`, `/history`; the PK can't serve time ranges |
| `vehicles (last_seen_at DESC)` | `/vehicles`, rules restore |
| `alerts UNIQUE (vehicle_id, kind) WHERE cleared_at IS NULL` | one active alert per kind; idempotent raise/clear |
| `alerts (vehicle_id, raised_at DESC)`, `(raised_at DESC)` | `/alerts` |
| `commands UNIQUE (vehicle_id, idempotency_key) WHERE key IS NOT NULL` | idempotent POST |
| `commands (created_at) WHERE status IN ('pending','sent')` | expiry sweep only scans in-flight rows |
| `rollouts (created_at) WHERE status IN ('canary','full')` | controller polls only active rollouts |
| `rollout_targets (rollout_id, stage) WHERE command_id IS NULL` | "undispatched targets of a stage" |

## Measured results

`scripts/loadtest.sh` runs the whole Dockerised pipeline. The simulator runs **inside Docker**
so its clock is the ingestor's clock. Latency = DB commit − device timestamp, recorded by the
ingestor for each newly inserted row. Every run uses a freshly recreated broker, and the
duration timer starts once every vehicle has connected.

**Environment:** Apple M5 laptop, Docker Desktop VM with **2 vCPU / 2 GB RAM**, Postgres 18.7.
`bytebeamio/rumqttd` is amd64-only, so **the broker runs under x86 emulation**. These are
laptop numbers, not a server benchmark.

| | **1× target:** 1,000 vehicles × 1 Hz × 60 s | **4× stress:** 2,000 vehicles × 2 Hz × 60 s |
|---|---|---|
| Unique messages published | 63,134 | 264,639 |
| Replayed duplicates published (5 %) | 3,113 | 13,177 |
| Rows stored | 63,134 | 264,639 |
| **Duplicate rows in DB** | **0** | **0** |
| **Lost** | **0** | **0** |
| Duplicates dropped by the unique constraint | 3,113 | 13,177 |
| **Throughput** (rows ÷ ingest window) | **954 rows/s** (keeps up with the ~1,000/s offered) | **3,634 rows/s** (offered ~4,000/s) |
| **Ingest latency p50 / p95 / p99 / max** (whole run) | **41 / 71 / 77 / 114 ms** | **32 / 66 / 589 / 1,019 ms** |
| Steady state (after 10 s warm-up) p50 / p95 / p99 | 34 / 62 / 67 ms | 28 / 61 / 532 ms |
| Commit duration p50 / p95 | 7 / 12 ms | 3 / 5 ms |
| CPU at midpoint (`docker stats`) | broker 27 %, Postgres 9 %, ingestor 2 % | broker 44 %, Postgres 11 %, ingestor 2 % |

p50 ≈ 35–40 ms is mostly the 50 ms batch linger: a deliberate trade of a few ms of latency for
far fewer transactions. At 4×, p95 holds but p99 rises to ~0.5 s: messages queue at the broker
because one subscriber gets at most 100 un-acked messages in flight (below), while the ingestor
itself idles at 2 % CPU.

### What the load test found (and the fixes)

The first 4× run **stored only 17,530 of 252,566 messages**. Working through it:

1. **Deadlock between publishes and acks.** A burst of 1,000 offline alerts froze ingestion
   about 2 s later. The broker stopped answering even our keepalive pings. Cause: alerts and
   PUBACKs shared rumqttc's request queue (see design decisions). **Fix:** separate publish-only
   connections, plus a regression test. The "lost" messages had actually been held in the
   ingestor's persistent session: that run's row count later rose from 17,530 to 110,096 as the
   backlog drained. Delayed, not lost.
2. **Throughput ceiling of ~1,600 msg/s, then the broker was OOM-killed.** Raising
   `max_inflight_count` changed nothing. A probe client that never acks received **exactly 100**
   messages. rumqttd 0.19 hardcodes its per-subscriber window (`MAX_INFLIGHT = 100`,
   `src/router/iobufs.rs`), and the config value doesn't apply to deliveries. With ack-after-commit
   that caps throughput at ~100 ÷ cycle time, and each cycle was spending ~45 ms waiting out the
   linger with a full window. The backlog grew in broker RAM until the 2 GB VM killed it.
   **Fix:** flush as soon as a batch holds a full window. Result: **1,568 → 3,634 rows/s at 4×,
   0 lost**.
3. **Alert writes**: each alert was its own transaction (one fsync each) inline in the writer
   loop. They're now one transaction per batch of alerts.
4. **Measurement hygiene**: a long latency tail turned out to be a *connection storm* during
   ramp-up (only 706 of 1,000 vehicles connected after 10 s, under emulation), not pipeline
   latency. Now every run gets a fresh broker (rumqttd's RAM grew 122 → 408 MB across runs), a
   200/s connect rate, and a timer that waits for every vehicle to connect. The report shows
   whole-run and steady-state latency separately.

## Testing

| Layer | What's covered |
|---|---|
| Unit (no Docker) | 13 table-driven rule scenarios plus restore and determinism; validation table; topic parsing; histogram quantiles; command handling; simulator physics |
| DB integration (`#[sqlx::test]`, fresh DB per test) | in-batch and cross-batch dedup; `last_seen` never rewinds; latest/history ordering; idempotent alert raise/clear; ack races |
| Pipeline integration (real rumqttd + Postgres) | **replayed messages create zero duplicate rows**; poison messages don't block; no loss across an ingestor restart; alerts raised, published and cleared in order; alert storm doesn't stall ingestion |
| API integration (router in-process + real broker + fake vehicle) | all endpoints, validation, command lifecycle, idempotency key, rejection reasons |
| Rollouts (pure + integration) | decision table, canary selection; healthy rollout canary → full → completed with one OTA per vehicle; failing canary halts and the rest of the fleet gets nothing |

## Limitations

- **One ingestor.** A second ingestor with the same plain subscription would get every message
  (and publish duplicate alerts; a test hit exactly this). MQTT shared subscriptions would split
  the load, but per *message*, which breaks the rules engine's per-vehicle state.
- **Broker durability.** rumqttd keeps sessions and its commit log in RAM. A broker crash loses
  queued messages, and the OOM above lost one run's backlog.
- **Single-subscriber window.** rumqttd's hardcoded 100-message window caps one ack-after-commit
  consumer at roughly 100 ÷ (commit + round trip).
- **Alert delivery isn't transactional.** Alerts are stored, then published. A crash in between
  loses only the MQTT notification (the DB has it).
- **Boot ids trust the device.** `msg_id`'s boot component relies on the device persisting a
  boot counter (or having a sane clock). A device that loses both could still collide.
- **No auth or TLS.** No MQTT credentials or ACLs, no API auth. Topic/payload vehicle-id
  matching is the only spoofing check.
- **Device clocks.** Latency and debounce trust device timestamps. That's fine on one host;
  real fleets need clock-skew handling (validation already rejects > 5 min in the future).
- **Plain Postgres.** No partitioning or retention policy on `telemetry`.

## What I'd do next at Bytebeam scale

1. **Partition by vehicle, then scale out.** Shared subscriptions alone break per-vehicle state.
   Route by `hash(vehicle_id)`: topic sharding (`vehicles/{shard}/{id}/…`) or a log (Kafka or
   Redpanda) between broker and consumers. Ingestors become stateless writers, and the rules
   engine runs per partition, so its state has exactly one owner.
2. **Durable ingestion buffer.** Broker → log → consumers. Ack the device once the message is
   durable in the log, and replay from offsets after any consumer bug.
3. **Time-series storage**: TimescaleDB hypertables or native partitioning by day, compression
   for old chunks, retention policies, and continuous aggregates for dashboards.
4. **Transactional outbox** for alerts and command events: write the event in the same
   transaction, and have a relay publish it. That's the reliable-webhook pattern from payments.
5. **Device identity**: mTLS per vehicle and broker ACLs (a device can only publish
   `vehicles/{its-id}/#`), plus API authn/z and per-tenant isolation.
6. **Observability**: scrape `/metrics` into Prometheus, alert on queue depth, ack lag, DB errors
   and p99 latency, and trace from device timestamp through broker to commit.
7. **OTA beyond this prototype**: here the vehicle's ack *is* the install result. Real OTA
   needs progress reporting (downloading → installing → rebooted → healthy on the new version,
   checked through telemetry), signed artifacts, resumable downloads, more stages (1% → 10% →
   50% → 100%) with soak time between them, and automatic rollback.

## License

MIT. See [LICENSE](LICENSE).
