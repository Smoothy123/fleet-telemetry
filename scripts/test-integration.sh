#!/usr/bin/env bash
# Runs every test, including those that need the real broker and Postgres.
# Plain `cargo test` runs unit tests only. Infrastructure tests are #[ignore]d
# so a fresh clone passes `cargo test` without Docker.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --wait broker postgres

export DATABASE_URL="${DATABASE_URL:-postgres://fleet:fleet@localhost:5432/fleet}"
export MQTT_HOST="${MQTT_HOST:-localhost}"

cargo test --workspace --locked -- --include-ignored "$@"
