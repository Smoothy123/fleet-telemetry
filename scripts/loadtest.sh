#!/usr/bin/env bash
# Load test through the full dockerised pipeline:
#   simulator (N vehicles, own MQTT connection each) -> rumqttd -> ingestor -> Postgres
#
# Reports: throughput, ingest latency (device timestamp -> DB commit) p50/p95/p99,
# duplicates sent vs dropped vs stored, and loss.
#
# Usage: scripts/loadtest.sh                     # 1000 vehicles x 1 Hz x 60 s, 5% replays
#        VEHICLES=2000 RATE_HZ=2 scripts/loadtest.sh
#
# The simulator runs *inside* Docker so it shares a clock with the ingestor:
# latency = commit time - sample timestamp needs both on the same clock.
# Requires: docker compose, curl, python3.
set -euo pipefail
cd "$(dirname "$0")/.."

VEHICLES="${VEHICLES:-1000}"
RATE_HZ="${RATE_HZ:-1}"
DURATION="${DURATION:-60}"
DUP_RATE="${DUP_RATE:-0.05}"
SEED="${SEED:-42}"
WARMUP="${WARMUP:-10}"   # seconds of device time excluded from the steady-state figures
RUN="lt$(date +%s)"
OUT="loadtest/results"
mkdir -p "$OUT"

psql() { docker compose exec -T postgres psql -U fleet -d fleet -tA -F' ' -c "$1"; }
count_rows() { psql "SELECT count(*) FROM telemetry WHERE vehicle_id LIKE '${RUN}-%'"; }

echo "==> starting stack (build if needed)"
docker compose up -d --build --wait broker postgres ingestor api >/dev/null
# Demo traffic would skew the numbers.
docker compose stop simulator >/dev/null 2>&1 || true
# Fresh broker each run. rumqttd keeps its commit log and sessions in RAM,
# which grows across runs (122 MB -> 400+ MB observed) and skews later runs.
echo "==> recreating broker and restarting ingestor (clean state, fresh metrics)"
docker compose up -d --force-recreate --wait broker >/dev/null
docker compose restart ingestor api >/dev/null
docker compose up -d --wait ingestor >/dev/null
sleep 2

echo "==> run ${RUN}: ${VEHICLES} vehicles x ${RATE_HZ} Hz x ${DURATION}s, duplicate rate ${DUP_RATE}"
# Resource snapshot at the midpoint (ramp-up takes ~VEHICLES/500 s).
( sleep $(( VEHICLES / 500 + DURATION / 2 )); \
  docker stats --no-stream --format '{{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' \
    | grep '^fleet-telemetry-' > "$OUT/${RUN}-stats.txt" ) &   # only this stack's containers
STATS_PID=$!

docker compose run --rm --no-deps \
  -e LOG_FORMAT=json -e RUST_LOG=info,rumqttc=warn \
  simulator simulator \
  --vehicles "$VEHICLES" --rate-hz "$RATE_HZ" --duration-secs "$DURATION" \
  --duplicate-rate "$DUP_RATE" --id-prefix "$RUN" --seed "$SEED" --connect-rate 200 \
  > "$OUT/${RUN}-simulator.log" 2>&1
wait "$STATS_PID" || true

SENT=$(python3 - "$OUT/${RUN}-simulator.log" <<'PY'
import json, sys
for line in open(sys.argv[1]):
    try: e = json.loads(line)
    except ValueError: continue
    if e.get("message") == "final stats": print(e["telemetry_sent"])
PY
)
echo "==> simulator done (telemetry_sent=${SENT}); waiting for the ingestor to drain"
last=-1; stable=0
for _ in $(seq 1 120); do
  n=$(count_rows)
  if [ "$n" = "$SENT" ]; then break; fi
  if [ "$n" = "$last" ]; then stable=$((stable + 1)); else stable=0; fi
  [ "$stable" -ge 10 ] && break   # no progress for 5 s
  last=$n; sleep 0.5
done

DB=$(psql "SELECT count(*), count(DISTINCT (vehicle_id, msg_id)), count(DISTINCT vehicle_id),
                  extract(epoch FROM max(ingested_at) - min(ingested_at))
           FROM telemetry WHERE vehicle_id LIKE '${RUN}-%'")
# Steady-state latency from the DB (ingested_at = commit-transaction time),
# excluding the first WARMUP seconds. During ramp-up, vehicles sample before
# their connection is established, so those messages wait in the client and
# look "late". That's a connection-storm artefact, not pipeline latency.
STEADY=$(psql "WITH t AS (SELECT ts, extract(epoch FROM ingested_at - ts) * 1000 AS ms
                         FROM telemetry WHERE vehicle_id LIKE '${RUN}-%'),
                    s AS (SELECT ms FROM t WHERE ts >= (SELECT min(ts) FROM t) + interval '${WARMUP} seconds')
               SELECT count(*), round(percentile_cont(0.5) WITHIN GROUP (ORDER BY ms)),
                      round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)),
                      round(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms)), round(max(ms))
               FROM s")
curl -s localhost:9100/metrics > "$OUT/${RUN}-metrics.txt"

python3 - "$RUN" "$OUT" "$VEHICLES" "$RATE_HZ" "$DURATION" "$DUP_RATE" "$DB" "$STEADY" "$WARMUP" <<'PY'
import json, sys, platform, subprocess
run, out, vehicles, rate, duration, dup_rate, db, steady, warmup = sys.argv[1:10]
s_n, s50, s95, s99, smax = steady.split()
rows, distinct, n_vehicles, window = db.split()
rows, distinct, window = int(rows), int(distinct), float(window or 0)

sim = {}
for line in open(f"{out}/{run}-simulator.log"):
    try: e = json.loads(line)
    except ValueError: continue
    if e.get("message") == "final stats": sim = e

metrics = {}
for line in open(f"{out}/{run}-metrics.txt"):
    if line.startswith("#") or not line.strip(): continue
    k, v = line.rsplit(" ", 1); metrics[k] = float(v)
m = lambda k: metrics.get(k, float("nan"))
q = lambda name, p: m(f'{name}{{quantile="{p}"}}')

try: stats = open(f"{out}/{run}-stats.txt").read().strip()
except OSError: stats = "(not captured)"

sent, dups = sim.get("telemetry_sent", 0), sim.get("duplicates_sent", 0)
report = f"""# Load test {run}

| | |
|---|---|
| Host | {platform.system()} {platform.machine()}, Docker (broker under amd64 emulation) |
| Offered load | {vehicles} vehicles x {rate} Hz x {duration} s, duplicate rate {dup_rate} |
| Telemetry published (unique) | {sent} |
| Duplicates published (replays) | {dups} |
| Broker PUBACKs to simulator | {sim.get("pubacks_received", "?")} |
| Rows stored | {rows} |
| Distinct (vehicle_id, msg_id) | {distinct} |
| **Duplicate rows in DB** | **{rows - distinct}** |
| **Lost (published - stored)** | **{sent - rows}** |
| Duplicates dropped by ingestor | {int(m("ingest_telemetry_duplicates_total"))} |
| Invalid / DB errors / stale acks | {int(m("ingest_invalid_total"))} / {int(m("ingest_db_errors_total"))} / {int(m("ingest_acks_stale_total"))} |
| **Throughput (rows / ingest window)** | **{rows / window if window else 0:,.0f} rows/s** over {window:.1f} s |
| **Ingest latency, steady state** (after {warmup} s warm-up, {s_n} rows) p50 / p95 / p99 / max | **{s50} / {s95} / {s99} / {smax} ms** |
| Ingest latency, whole run incl. ramp-up, p50 / p95 / p99 / max | {q("ingest_latency_ms", "0.5"):.0f} / {q("ingest_latency_ms", "0.95"):.0f} / {q("ingest_latency_ms", "0.99"):.0f} / {m("ingest_latency_ms_max"):.0f} ms |
| Commit duration p50 / p95 | {q("ingest_commit_ms", "0.5"):.0f} / {q("ingest_commit_ms", "0.95"):.0f} ms |
| Batch size p50 / p95 | {q("ingest_batch_size", "0.5"):.0f} / {q("ingest_batch_size", "0.95"):.0f} msgs |

Latency = DB commit - device timestamp. Whole-run figures come from the
ingestor's histogram (exact to 1 ms below 100 ms). Steady-state figures come
from the DB (`ingested_at`, the commit transaction's start).

Container snapshot at the midpoint:
```
{stats}
```
"""
open(f"{out}/{run}.md", "w").write(report)
print(report)
PY
echo "==> report saved to ${OUT}/${RUN}.md"
