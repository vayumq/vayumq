# Common tasks. `just` lists them. Each recipe is a plain command you can also run by hand.
# Ports: tests and brokers started here use 9792+ by default; override with PORT=... / FUZZ_PORT_BASE=...

export CARGO_INCREMENTAL := "0"
port := env_var_or_default("PORT", "9792")

default:
    @just --list

# Release build of the `vayu` binary (target/release/vayu)
build:
    cargo build --release --locked

# Unit, property and fuzz tests (release mode, as CI)
test:
    FUZZ_PORT_BASE=${FUZZ_PORT_BASE:-9800} cargo test --release --locked

# Protocol fuzzer only (starts brokers on FUZZ_PORT_BASE..+3)
fuzz:
    FUZZ_PORT_BASE=${FUZZ_PORT_BASE:-9800} cargo test --release --locked --test fuzz -- --nocapture

# Client compatibility matrix (Java, Kafka CLI, librdkafka, franz-go, kafkajs in Docker) against a fresh broker
compat: build
    #!/usr/bin/env bash
    set -eu
    dir=$(mktemp -d)
    VAYUMQ_LISTEN=127.0.0.1:{{port}} VAYUMQ_DATA_DIR=$dir target/release/vayu start > $dir.log 2>&1 &
    pid=$!
    trap 'kill $pid; wait $pid 2>/dev/null; rm -rf $dir $dir.log' EXIT
    sleep 1
    BOOTSTRAP=localhost:{{port}} compat/run.sh

# kill -9 crash test: every acked message must survive exactly once
crash:
    PORT={{port}} KILLS=${KILLS:-5} tests/crash.sh

# Load test a running broker (any Kafka-compatible one)
bench bootstrap=("localhost:" + port):
    cargo run --release --locked -- bench -b {{bootstrap}} --num-records 1000000 --record-size 1024 --acks all

# Format code
fmt:
    cargo fmt --all

# Format check, clippy (warnings are errors), dependency audit, spelling
lint:
    cargo fmt --all --check
    cargo clippy --all-targets --locked -- -D warnings
    cargo deny check
    typos

# Build the Docker image
docker:
    docker build -t vayumq .

# Standalone web console for any Kafka-compatible cluster
console bootstrap=("localhost:" + port):
    cargo run --release --locked -- console -b local={{bootstrap}}
