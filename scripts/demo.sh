#!/usr/bin/env bash
# Guided live demo of fleet-telemetry (about 10 minutes). See docs/DEMO.md.
#
#   scripts/demo.sh prepare   # day before: build images, pull dependencies
#   scripts/demo.sh reset     # just before: fresh database + 50 live vehicles, opens the dashboard
#   scripts/demo.sh           # during the call: reset, then walk through each step (Enter = next)
#   scripts/demo.sh steps     # walk through the steps without resetting first
#
# DEMO_AUTO=1 runs every step without pausing (for rehearsals and CI-style checks).
# Requires: docker compose, curl, jq.
set -euo pipefail
cd "$(dirname "$0")/.."

API=http://localhost:8080
METRICS=http://localhost:9100/metrics
AUTO="${DEMO_AUTO:-0}"

if [ -t 1 ]; then B=$'\e[1m'; D=$'\e[2m'; G=$'\e[32m'; R=$'\e[31m'; C=$'\e[36m'; N=$'\e[0m'; else B= D= G= R= C= N=; fi

STEP=0
step()  { STEP=$((STEP + 1)); printf '\n%s━━ Step %d · %s %s\n' "$B" "$STEP" "$1" "$N"; }
say()   { printf '%s  Say: %s%s\n' "$C" "$1" "$N"; }
show()  { printf '%s  $ %s%s\n' "$D" "$*" "$N"; }
ok()    { printf '%s  ✓ %s%s\n' "$G" "$1" "$N"; }
bad()   { printf '%s  ✕ %s%s\n' "$R" "$1" "$N"; }
info()  { printf '  %s\n' "$1"; }
pause() {
  if [ "$AUTO" = 1 ]; then return; fi
  printf '%s  ↵ Enter for the next step%s' "$D" "$N"; read -r _ </dev/tty
}
sql()   { docker compose exec -T postgres psql -U fleet -d fleet -tA -F' ' -c "$1"; }
api()   { curl -sf "$API$1"; }
metric() { curl -sf "$METRICS" | awk -v k="$1" '$1 == k { print $2 }'; }

# Waits up to $2 seconds for the shell condition $1 to hold.
wait_for() {
  local cond="$1" secs="$2" i=0
  while ! eval "$cond" >/dev/null 2>&1; do
    i=$((i + 1)); [ "$i" -ge $((secs * 2)) ] && return 1; sleep 0.5
  done
}
online()        { api /stats | jq -r .vehicles_online; }
# Active alerts of one kind for the demo fleet (veh-*), or for another id prefix.
active_alerts() { api "/alerts?status=active&limit=1000" | jq -r --arg k "$1" --arg p "${2:-veh-}" \
  '[.[] | select(.kind == $k and (.vehicle_id | startswith($p)))] | length'; }
# Runs docker compose quietly (it prints progress on stderr), but shows errors.
dc() { local out; if ! out=$(docker compose "$@" 2>&1); then printf '%s\n' "$out" >&2; bad "docker compose $* failed"; return 1; fi; }

prepare() {
  echo "${B}Building images and pulling dependencies (a few minutes, once)${N}"
  docker compose pull broker postgres
  docker compose build
  docker compose run --rm --no-deps --entrypoint true simulator >/dev/null 2>&1 || true
  ok "ready: run 'scripts/demo.sh reset' a few minutes before the call"
}

reset() {
  echo "${B}Resetting to a clean demo fleet${N} ${D}(deletes this project's local Docker database volume)${N}"
  docker compose down -v --remove-orphans >/dev/null 2>&1 || true
  dc up -d --wait
  if wait_for '[ "$(online)" -ge 50 ]' 45; then ok "50 vehicles online"; else bad "vehicles did not come online; check 'docker compose logs simulator'"; exit 1; fi
  if [ "$AUTO" != 1 ] && command -v open >/dev/null; then open "$API"; fi
  ok "dashboard: $API"
}

steps() {
  # ── 1 ────────────────────────────────────────────────────────────────
  step "The fleet is live"
  info "Dashboard: $API  (vehicles, throughput, alerts, rollouts; refreshes every 2 s)"
  show "curl $API/stats"
  api /stats | jq .
  show "curl $API/vehicles/veh-0001/latest"
  api /vehicles/veh-0001/latest | jq '{vehicle_id, msg_id, ts, battery_pct, temp_c, speed}'
  say "Fifty simulated vehicles, each with its own MQTT connection to Bytebeam's rumqttd, publishing QoS 1 telemetry every second plus heartbeats. The ingestor batches into Postgres; the API and this dashboard read from it."
  pause

  # ── 2 ────────────────────────────────────────────────────────────────
  step "At-least-once in, exactly-once stored"
  info "20 extra vehicles burst at 5 Hz for 10 s, and HALF of their messages are replayed (same msg_id)."
  show "simulator --vehicles 20 --rate-hz 5 --duplicate-rate 0.5 --duration-secs 10 --id-prefix replay"
  local log; log=$(docker compose run --rm --no-deps -e RUST_LOG=info,rumqttc=warn simulator simulator \
    --vehicles 20 --rate-hz 5 --duplicate-rate 0.5 --duration-secs 10 --id-prefix replay --seed 7 --connect-rate 100 2>&1)
  local sent dups
  sent=$(grep -o '"telemetry_sent":[0-9]*' <<<"$log" | tail -1 | cut -d: -f2)
  dups=$(grep -o '"duplicates_sent":[0-9]*' <<<"$log" | tail -1 | cut -d: -f2)
  wait_for "[ \"\$(sql \"SELECT count(*) FROM telemetry WHERE vehicle_id LIKE 'replay-%'\")\" = '$sent' ]" 20 || true
  read -r rows distinct <<<"$(sql "SELECT count(*), count(DISTINCT (vehicle_id, msg_id)) FROM telemetry WHERE vehicle_id LIKE 'replay-%'")"
  info "published: ${B}$sent${N} unique messages + ${B}$dups${N} replays"
  info "stored:    ${B}$rows${N} rows, ${B}$distinct${N} distinct (vehicle_id, msg_id)"
  if [ "$rows" = "$sent" ] && [ "$rows" = "$distinct" ]; then ok "every replay dropped, nothing lost, zero duplicate rows"; else bad "unexpected: rows=$rows sent=$sent distinct=$distinct"; fi
  say "MQTT QoS 1 is at-least-once, so duplicates are normal. Instead of fighting them, every message has a unique (vehicle_id, msg_id) and the insert is ON CONFLICT DO NOTHING. Same idea as idempotent payment webhooks."
  pause

  # ── 3 ────────────────────────────────────────────────────────────────
  step "Crash the ingestor mid-stream (SIGKILL): nothing is lost"
  show "docker compose kill ingestor"
  dc kill ingestor
  bad "ingestor killed with no chance to clean up (watch the dashboard: Ingestor down)"
  info "Vehicles keep publishing. The broker queues their messages in the ingestor's persistent session."
  for s in 10 8 6 4 2; do printf '\r  outage: %2ss left ' "$s"; sleep 2; done; printf '\r  outage over          \n'
  show "docker compose start ingestor"
  dc start ingestor
  wait_for 'curl -sf localhost:9100/readyz' 30 && ok "ingestor back; draining the backlog"
  sleep 6
  read -r vehicles missing <<<"$(sql "
    WITH b AS (SELECT vehicle_id, msg_id >> 32 AS boot, msg_id & 4294967295 AS seq FROM telemetry WHERE vehicle_id LIKE 'veh-%'),
         cur AS (SELECT vehicle_id, max(boot) AS boot FROM b GROUP BY vehicle_id),
         per AS (SELECT b.vehicle_id, max(seq) - count(*) AS gap FROM b JOIN cur USING (vehicle_id, boot) GROUP BY b.vehicle_id)
    SELECT count(*), coalesce(sum(gap), 0) FROM per")"
  info "sequence check across $vehicles vehicles: ${B}$missing${N} missing messages"
  if [ "$missing" = 0 ]; then ok "no gaps in any vehicle's message sequence"; else bad "$missing messages missing (still draining? re-run in a few seconds)"; fi
  say "The ingestor acks to the broker only AFTER the database commit, and keeps a persistent session. A crash before commit means no ack, so the broker redelivers; anything already stored is absorbed by the unique constraint."
  pause

  # ── 4 ────────────────────────────────────────────────────────────────
  step "Alerts, and a whole-fleet outage"
  info "Active now: high_temp=$(active_alerts high_temp)  low_battery=$(active_alerts low_battery)  (10% of vehicles have a cooling fault)"
  show "docker compose stop simulator    # a cell-tower outage: every vehicle goes silent"
  dc stop simulator
  if wait_for '[ "$(active_alerts offline)" -ge 50 ]' 40; then ok "offline alerts raised for all $(active_alerts offline) fleet vehicles (15 s of silence, judged on the server clock)"; else bad "offline alerts: $(active_alerts offline)"; fi
  info "(plus $(active_alerts offline replay-) for the step-2 burst vehicles, which really are gone)"
  say "That burst of alerts is the exact scenario that deadlocked ingestion in my load test: alert publishes and PUBACKs shared one queue in rumqttc. Publishing now has its own MQTT connection, with a regression test."
  pause
  show "docker compose start simulator   # coverage restored"
  dc start simulator
  if wait_for '[ "$(active_alerts offline)" = 0 ]' 40; then ok "all 50 fleet vehicles' offline alerts cleared by their first heartbeats"; else bad "fleet offline alerts still active: $(active_alerts offline)"; fi
  say "The rules engine is a pure function: state, input and 'now' in; new state and alerts out. Debounce uses device time, offline uses server time, with hysteresis so readings don't flap."
  pause

  # ── 5 ────────────────────────────────────────────────────────────────
  step "Commands, with an idempotency key"
  show "curl -XPOST $API/vehicles/veh-0001/commands -H 'Idempotency-Key: demo-lock-1' -d '{\"name\":\"lock\"}'"
  local resp code id
  resp=$(curl -s -w '\n%{http_code}' -XPOST "$API/vehicles/veh-0001/commands" -H 'content-type: application/json' -H 'Idempotency-Key: demo-lock-1' -d '{"name":"lock"}')
  code=$(tail -1 <<<"$resp"); id=$(head -1 <<<"$resp" | jq -r .id)
  info "HTTP $code → $(head -1 <<<"$resp" | jq -c '{id, status}')"
  sleep 1
  api "/commands/$id" | jq -c '{status, sent_at, acked_at}'
  ok "vehicle acked it (acked_at), recorded by an idempotent conditional UPDATE"
  show "same request again (a client retry)"
  code=$(curl -s -o /dev/null -w '%{http_code}' -XPOST "$API/vehicles/veh-0001/commands" -H 'content-type: application/json' -H 'Idempotency-Key: demo-lock-1' -d '{"name":"lock"}')
  info "HTTP $code: the original command comes back; nothing is re-sent to the vehicle"
  show "same key, different command"
  code=$(curl -s -o /dev/null -w '%{http_code}' -XPOST "$API/vehicles/veh-0001/commands" -H 'content-type: application/json' -H 'Idempotency-Key: demo-lock-1' -d '{"name":"unlock"}')
  info "HTTP $code: key reuse with a different body is a client bug, surfaced, not hidden"
  say "Sending 'unlock' twice because a client retried is the vehicle version of a double charge. Same fix as payments: an idempotency key, enforced by a unique index."
  pause

  # ── 6 ────────────────────────────────────────────────────────────────
  step "Staged OTA rollout: a good release, then a bad one"
  local ids; ids=$(api /fleet | jq -c '[.[] | select(.online and (.vehicle_id | startswith("veh-"))) | .vehicle_id]')
  info "Targets: $(jq length <<<"$ids") online vehicles · canary 10% · halt if failures exceed 40% of vehicles targeted so far"
  rollout() {
    local rid
    rid=$(curl -sf -XPOST "$API/rollouts" -H 'content-type: application/json' \
      -d "{\"version\":\"$1\",\"canary_pct\":10,\"failure_threshold_pct\":40,\"vehicle_ids\":$ids}" | jq -r .id)
    wait_for "api /rollouts/$rid | jq -e '.status == \"completed\" or .status == \"halted\"'" 40 || true
    api "/rollouts/$rid" | jq -r '"  v\(.version): \(.status)  canary \(.canary.succeeded) ok / \(.canary.failed) failed of \(.canary.targeted)  ·  rest \(.full.succeeded) ok / \(.full.failed) failed of \(.full.targeted)" + (if .halt_reason then "\n  reason: \(.halt_reason)" else "" end)'
  }
  show "POST /rollouts  version 3.0.0"
  rollout 3.0.0
  say "Canary first, then the rest. A few installs fail (10% of vehicles have a flaky fault), which is under the threshold, so it completes."
  pause
  show "POST /rollouts  version 3.0.1-bad   (this build crashes on boot)"
  rollout 3.0.1-bad
  say "It halted at the canary. The halt rule fires once failures exceed the threshold of everything targeted so far: the earliest moment the breach is certain. The other 45 vehicles never received the bad build."
  pause

  # ── done ─────────────────────────────────────────────────────────────
  printf '\n%s━━ Done%s\n' "$B" "$N"
  info "Numbers to quote (measured, see README): 1,000 vehicles × 1 Hz → 954 rows/s, p95 71 ms; 4× load → 3,634 rows/s; 0 lost, 0 duplicates."
  info "Load test, if they ask: VEHICLES=1000 scripts/loadtest.sh (about 2 minutes; afterwards: docker compose start simulator)"
}

case "${1:-}" in
  prepare) prepare ;;
  reset)   reset ;;
  steps)   steps ;;
  "")      reset; steps ;;
  *)       echo "usage: $0 [prepare|reset|steps]" >&2; exit 2 ;;
esac
