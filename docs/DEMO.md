# Live demo: run of show

A 10-minute, screen-shared walkthrough. `scripts/demo.sh` drives every step, prints
what to say, and checks each claim on the spot (row counts, sequence gaps, alert
counts), so nothing rests on "trust me".

## Before the call

**The day before (one time, a few minutes):**

```bash
scripts/demo.sh prepare
```

Then rehearse once end to end with `scripts/demo.sh`, and record that rehearsal
(macOS: Cmd+Shift+5) as a fallback video.

**10 minutes before:**

1. Start Docker Desktop. Stop other running containers so the demo has the CPU.
2. Reset to a clean fleet. This wipes this project's local demo database and opens
   the dashboard:
   ```bash
   scripts/demo.sh reset
   ```
3. Arrange the screen: dashboard (`http://localhost:8080`) on the left, terminal on
   the right, terminal font enlarged.
4. Keep the [README](../README.md) and the architecture diagram one tab away.

**During the call:** `scripts/demo.sh steps`. Press Enter to move on; each step
prints a `Say:` line.

## Run of show

| # | Time | What they see | The point |
|---|---|---|---|
| 1 | 1 min | Dashboard: 50 vehicles live, throughput, alerts | One MQTT connection per vehicle, QoS 1, Postgres behind it |
| 2 | 1 min | 20 vehicles burst with 50% replays; rows = unique messages | At-least-once in, exactly-once stored: dedup by unique key |
| 3 | 1.5 min | Ingestor SIGKILLed for 10 s, restarted; 0 sequence gaps | Ack after commit + persistent session; the crash shows up as a latency spike, not loss |
| 4 | 1.5 min | Whole fleet goes silent: 50 offline alerts, then all clear | Pure rules engine; the alert burst that once deadlocked ingestion |
| 5 | 1 min | Command 202 → acked; retry 200; reused key 422 | Idempotency keys, exactly as in payments |
| 6 | 1.5 min | Rollout 3.0.0 completes; 3.0.1-bad halts at the canary | Pure halt rule: earliest moment the breach is certain |
| | rest | Questions, code, the load-test story | Use the talking-points doc |

What the dashboard shows:

- **Throughput** with a 2-minute sparkline.
- **Duplicates dropped**: the unique constraint at work.
- **p95 latency over the last 60 s**: watch it spike after step 3, then recover.
- **The vehicle grid**: overheating vehicles outlined in red, low batteries in amber.
- **Active alerts**.
- **Rollout progress bars**: canary and rest, installed / failed / pending.

## If something goes wrong

| Symptom | Fix |
|---|---|
| `reset` says vehicles did not come online | `docker compose logs simulator broker`; usually Docker is still starting. Run `scripts/demo.sh reset` again. |
| Port 8080, 9100, 1883 or 5432 already in use | Another project's container holds it: `docker ps`, stop it, then `reset`. |
| Dashboard shows "Ingestor down" outside step 3 | `docker compose start ingestor` |
| A step prints ✕ | The script re-checks the real data. Wait a few seconds and run `scripts/demo.sh steps` again, or move on and explain. |
| Docker won't cooperate at all | Play the rehearsal recording, and walk through the README's measured results and architecture. |

Afterwards: `docker compose down` stops everything (add `-v` to delete the demo data).
