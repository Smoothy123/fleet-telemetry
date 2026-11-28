# fleet-telemetry

A connected-vehicle telemetry pipeline in Rust, built on Bytebeam's
[rumqtt](https://github.com/bytebeamio/rumqtt) (rumqttc client and rumqttd broker).

> Work in progress: Phase 1 of 6 (scaffold, broker, simulator). The full README,
> with architecture, design decisions and measured results, arrives in Phase 5.

## Quick start (Phase 1)

```bash
docker compose up -d --wait                      # rumqttd broker and Postgres
cargo run -p simulator -- --vehicles 10          # Ctrl-C to stop
```

Useful simulator flags (each also readable from an env var; see `--help`):

| flag | default | meaning |
|---|---|---|
| `--vehicles` | 10 | virtual vehicles, one MQTT connection each |
| `--rate-hz` | 1.0 | telemetry messages per second per vehicle |
| `--duplicate-rate` | 0.0 | chance per tick of re-sending an earlier message (same `msg_id`) |
| `--duration-secs` | none | stop after N seconds (timer starts once all vehicles are up) |
| `--seed` | time-based | make a run reproducible |

Watch the traffic and send a command:

```bash
docker run --rm --network fleet-telemetry_default eclipse-mosquitto:2 \
  mosquitto_sub -i watcher -h broker -t 'vehicles/#' -v

docker run --rm --network fleet-telemetry_default eclipse-mosquitto:2 \
  mosquitto_pub -i sender -h broker -q 1 -t vehicles/veh-0001/commands \
  -m '{"command_id":"c-1","name":"lock"}'
```

rumqttd rejects auto-generated client ids, so always pass `-i`.

## Topics

| topic | direction | QoS |
|---|---|---|
| `vehicles/{id}/telemetry` | vehicle → cloud | 1 |
| `vehicles/{id}/heartbeat` | vehicle → cloud | 0 |
| `vehicles/{id}/commands` | cloud → vehicle | 1 |
| `vehicles/{id}/acks` | vehicle → cloud | 1 |
| `alerts/{id}` | cloud → subscribers | 1 |
