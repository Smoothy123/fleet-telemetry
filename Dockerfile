# syntax=docker/dockerfile:1.7
# One image, three binaries (simulator, ingestor, api). Compose picks the
# binary with `command:`.

FROM rust:1.100-slim-trixie AS build
WORKDIR /src

# Install the exact toolchain pinned in rust-toolchain.toml in its own layer,
# so it's cached until the pin changes.
COPY rust-toolchain.toml .
RUN rustup toolchain install && rustc --version

COPY . .
# BuildKit cache mounts keep the cargo registry and target dir between builds
# without baking them into the image layers. The binaries are copied out
# because the cache mount isn't part of the final layer.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bins \
 && mkdir -p /out \
 && cp target/release/simulator target/release/ingestor target/release/api /out/

FROM debian:trixie-slim
# No OpenSSL or CA bundle needed: everything talks plain TCP inside the
# compose network. (TLS to a real broker would add rustls + certificates.)
RUN useradd --system --uid 10001 --no-create-home fleet
COPY --from=build /out/ /usr/local/bin/
USER fleet
ENV LOG_FORMAT=json \
    RUST_LOG=info,rumqttc=warn
