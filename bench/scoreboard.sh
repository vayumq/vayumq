#!/bin/bash
# Head-to-head scoreboard: the same tests against VayuMQ and other Kafka-API brokers, one broker
# at a time, each in Docker with its default durability settings. Writes bench/RESULTS.md.
#   bench/scoreboard.sh                          all brokers
#   bench/scoreboard.sh vayumq kafka             a subset
#   RECORDS=200000 KILLS=3 bench/scoreboard.sh   quicker, smaller run
# Needs Docker and the Rust toolchain. Ports 49010-49069 on 127.0.0.1. Raw logs: the temp dir printed first.
set -u
B=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$B")
BROKERS=${*:-"vayumq kafka redpanda redpanda-fsync automq nisshi iggy"}
RECORDS=${RECORDS:-2000000} KILLS=${KILLS:-10}

# Pinned images (the compat/ and tests/ clients pin their own, same versions).
KAFKA_IMAGE=apache/kafka:4.3.1
DISTROLESS=gcr.io/distroless/cc-debian13@sha256:29ee70762214fe8190cea04ef1c0a84a8365879e047ce8f911ae5a5ab2355fa2
REDPANDA_IMAGE=redpandadata/redpanda:v26.3.1
AUTOMQ_IMAGE=automqinc/automq:1.7.5
MINIO_IMAGE=pgsty/silo:RELEASE.2026-09-16T00-00-00Z@sha256:635197cb9f36d01bee221d34d1c7d7960f6a95c48b0b6c01d99cd13bdae51a46
NISSHI_IMAGE=ghcr.io/nisshi-io/nisshi:0.8.2
POSTGRES_IMAGE=postgres:18@sha256:74935e72241653ca55e0414067e6d8763aceb8a810eb51b452253ec3dcfc4336
IGGY_IMAGE=apache/iggy:0.10.0
IGGY_GW_IMAGE=apache/iggy-kafka-gateway:0.2.0
PY_IMAGE=python:3.12.16-slim CONFLUENT_KAFKA=2.16.2

OUT=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-scoreboard.XXXXXX")
chmod 777 "$OUT"
NET=vayumq-sb-net
STACK=()
stop_stack() { [ ${#STACK[@]} -gt 0 ] && docker rm -f -v "${STACK[@]}" >/dev/null 2>&1; STACK=(); }
trap 'stop_stack; docker rm -f vayumq-sb-probe vayumq-sb-perf >/dev/null 2>&1; docker network rm $NET >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
docker network create $NET >/dev/null 2>&1
echo "scoreboard: brokers [$BROKERS], raw logs in $OUT"

run() { # name image args... : detached container on our network, port published on 127.0.0.1 only
  local name=$1; shift
  STACK+=("$name")
  docker run -d --name "$name" --network $NET "$@" >/dev/null
}
wait_exec() { # container seconds cmd...: retry a readiness command inside a container
  local c=$1 n=$2; shift 2
  for _ in $(seq $((n * 5))); do docker exec "$c" "$@" >/dev/null 2>&1 && return 0; sleep 0.2; done; return 1
}

declare -A PORTS=([vayumq]=49010 [kafka]=49020 [redpanda]=49030 [redpanda-fsync]=49035 [automq]=49040 [nisshi]=49050
  [iggy]=49060 [iggy-persisted]=49065)
# The -fsync/-persisted variants are the same broker with its fsync-before-ack setting switched on.
# Each start_<broker> sets KILL (containers crashed by the crash test), IMAGES, FSYNC (default
# durability of an acks=all ack, from each project's docs/config, see RESULTS.md notes).
start_vayumq() {
  KILL=vayumq-sb-vayumq IMAGES=$DISTROLESS
  FSYNC="yes: fsync before ack (DESIGN.md, src/data.rs make_durable)"
  run vayumq-sb-vayumq -p 127.0.0.1:$PORT:$PORT -v "$ROOT/target/release/vayu:/vayu:ro" --entrypoint /vayu \
    -e VAYUMQ_LISTEN=0.0.0.0:$PORT -e VAYUMQ_DATA_DIR=/tmp/data "$DISTROLESS" start
}
start_kafka() {
  KILL=vayumq-sb-kafka IMAGES=$KAFKA_IMAGE
  FSYNC="no: page cache, log.flush.interval.messages=Long.MAX_VALUE; relies on replication"
  run vayumq-sb-kafka -p 127.0.0.1:$PORT:$PORT \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:$PORT,CONTROLLER://:49021 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:$PORT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:49021 \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_LOG_RETENTION_BYTES=1073741824 "$KAFKA_IMAGE"
}
start_redpanda() {
  KILL=vayumq-sb-$b IMAGES=$REDPANDA_IMAGE
  # Not the image's default --overprovisioned: rpk turns it into --unsafe-bypass-fsync=true.
  # Not --mode dev-container either. Both are for laptops, not production.
  run vayumq-sb-$b -p 127.0.0.1:$PORT:$PORT "$REDPANDA_IMAGE" redpanda start \
    --smp 4 --memory 2G --reserve-memory 0M --node-id 0 --check=false \
    --kafka-addr PLAINTEXT://0.0.0.0:$PORT --advertise-kafka-addr PLAINTEXT://localhost:$PORT
}
start_redpanda-fsync() {
  start_redpanda || return 1
  wait_exec vayumq-sb-$b 60 rpk cluster config set write_caching_default false || return 1
}
start_automq() {
  KILL=vayumq-sb-automq IMAGES="$AUTOMQ_IMAGE $MINIO_IMAGE"
  FSYNC="ack after WAL write to object storage (here MinIO, single drive)"
  run vayumq-sb-automq-minio -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin "$MINIO_IMAGE" server /data
  wait_exec vayumq-sb-automq-minio 60 mc alias set local http://localhost:9000 minioadmin minioadmin || return 1
  docker exec vayumq-sb-automq-minio mc mb local/automq-data local/automq-ops >/dev/null
  local s3='region=us-east-1&endpoint=http://vayumq-sb-automq-minio:9000&pathStyle=true'
  run vayumq-sb-automq -p 127.0.0.1:$PORT:$PORT -e KAFKA_S3_ACCESS_KEY=minioadmin -e KAFKA_S3_SECRET_KEY=minioadmin \
    -e "KAFKA_HEAP_OPTS=-Xms1g -Xmx4g -XX:MetaspaceSize=96m -XX:MaxDirectMemorySize=1G" "$AUTOMQ_IMAGE" \
    /opt/automq/kafka/bin/kafka-server-start.sh /opt/automq/kafka/config/kraft/server.properties \
    --override cluster.id=3D4fXN-yS1-vsQ8aJ_q4Mg --override node.id=0 \
    --override listeners=PLAINTEXT://:$PORT,CONTROLLER://:9093 \
    --override advertised.listeners=PLAINTEXT://localhost:$PORT \
    --override controller.quorum.voters=0@localhost:9093 --override controller.quorum.bootstrap.servers=localhost:9093 \
    --override "s3.data.buckets=0@s3://automq-data?$s3" --override "s3.ops.buckets=1@s3://automq-ops?$s3" \
    --override "s3.wal.path=0@s3://automq-data?$s3" --override log.retention.bytes=1073741824
}
start_nisshi() {
  KILL=vayumq-sb-nisshi IMAGES="$NISSHI_IMAGE $POSTGRES_IMAGE"
  FSYNC="Postgres commit (synchronous_commit=on, fsync) - their production engine"
  run vayumq-sb-nisshi-db -e POSTGRES_PASSWORD=postgres "$POSTGRES_IMAGE" postgres -c max_connections=300
  wait_exec vayumq-sb-nisshi-db 60 pg_isready --host=localhost -U postgres || return 1
  run vayumq-sb-nisshi -p 127.0.0.1:$PORT:$PORT "$NISSHI_IMAGE" broker \
    --listener-url tcp://0.0.0.0:$PORT/ --advertised-listener-url tcp://localhost:$PORT \
    --storage-engine postgres://postgres:postgres@vayumq-sb-nisshi-db
}
start_iggy() {
  KILL="vayumq-sb-$b vayumq-sb-$b-gw" IMAGES="$IGGY_IMAGE $IGGY_GW_IMAGE"
  FSYNC="no: default topic durability 'replicated' (no stable-storage barrier before ack)"
  run vayumq-sb-$b --cap-add SYS_NICE --security-opt seccomp=unconfined --ulimit memlock=-1:-1 \
    -e IGGY_NODE_ADVERTISED_ADDRESS=vayumq-sb-$b \
    -e IGGY_ROOT_USERNAME=iggy -e IGGY_ROOT_PASSWORD=iggy-scoreboard -e IGGY_TCP_ADDRESS=0.0.0.0:8090 \
    -e IGGY_HTTP_ADDRESS=0.0.0.0:3000 -e IGGY_QUIC_ADDRESS=0.0.0.0:8080 -e IGGY_WEBSOCKET_ADDRESS=0.0.0.0:8092 "$IGGY_IMAGE"
  run vayumq-sb-$b-gw -p 127.0.0.1:$PORT:$PORT -e IGGY_KAFKA_BIND_ADDR=0.0.0.0:$PORT -e IGGY_KAFKA_ADVERTISED_HOST=localhost \
    -e IGGY_KAFKA_BRIDGE_ENABLED=true -e IGGY_KAFKA_IGGY_ADDR=vayumq-sb-$b:8090 -e IGGY_KAFKA_IGGY_USERNAME=iggy \
    -e IGGY_KAFKA_IGGY_PASSWORD=iggy-scoreboard -e IGGY_KAFKA_IDEMPOTENT_PRODUCERS=true \
    -e IGGY_KAFKA_TOPIC_DURABILITY="${IGGY_DURABILITY:-replicated}" "$IGGY_GW_IMAGE"
}
# Not in the default list: gateway 0.2.0 refuses IGGY_KAFKA_TOPIC_DURABILITY ("unknown Kafka gateway env var"),
# which only newer gateway builds accept. Run `bench/scoreboard.sh iggy-persisted` after bumping IGGY_GW_IMAGE.
start_iggy-persisted() {
  IGGY_DURABILITY=persisted start_iggy
  FSYNC="yes: IGGY_KAFKA_TOPIC_DURABILITY=persisted (stable-storage barrier before ack)"
}

py() { docker run --rm --network host -v "$B:/b:ro" -v "$OUT:/out" -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps "$@"; }
py "$PY_IMAGE" sh -c "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$CONFLUENT_KAFKA"
for i in $KAFKA_IMAGE $DISTROLESS $REDPANDA_IMAGE $AUTOMQ_IMAGE $MINIO_IMAGE $NISSHI_IMAGE $POSTGRES_IMAGE $IGGY_IMAGE $IGGY_GW_IMAGE; do
  docker image inspect "$i" >/dev/null 2>&1 || docker pull -q "$i" >/dev/null
done
case " $BROKERS " in *" vayumq "*) (cd "$ROOT" && ~/.cargo/bin/cargo build -q --release 2>/dev/null) || exit 1 ;; esac

mib() { awk '{v=$1; u=$1; gsub(/[0-9.]/,"",u); gsub(/[A-Za-z]/,"",v); f=(u=="GiB")?1024:(u=="KiB")?1/1024:(u=="B")?1/1048576:1; printf "%.0f", v*f}'; }
perf() { # topic extra-props... -> "msgs/s|MB/s|p99 ms"
  local t=$1 log=$D/$1.log; shift
  py "$PY_IMAGE" python /b/probe.py create "localhost:$PORT" "$t" 3 > "$log" 2>&1
  timeout -k 10 900 docker run --rm --name vayumq-sb-perf --network host "$KAFKA_IMAGE" /opt/kafka/bin/kafka-producer-perf-test.sh \
    --topic "$t" --num-records "$RECORDS" --record-size 100 --throughput -1 \
    --producer-props bootstrap.servers=localhost:$PORT acks=all "$@" >> "$log" 2>&1
  grep "99th" "$log" | tail -1 |
    sed -E 's/.*, ([0-9]+)[0-9.]* records\/sec \(([0-9.]+) MB\/sec\).* ([0-9]+) ms 99th.*/\1|\2|\3/; t; s/.*/failed|-|-/'
}

ROWS=()
for b in $BROKERS; do
  D=$OUT/$b; mkdir -p "$D"; chmod 777 "$D"
  echo "== $b"
  # 1. startup: the probe container is already up and waiting, so its own start-up isn't counted
  PORT=${PORTS[$b]}
  rm -f "$OUT/go"
  docker run -d --name vayumq-sb-probe --network host -v "$B:/b:ro" -v "$OUT:/out" -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" \
    -e PYTHONPATH=/deps "$PY_IMAGE" python /b/probe.py startup "localhost:$PORT" /out/go >/dev/null
  sleep 2
  touch "$OUT/go"; T0=$(date +%s.%N)
  if ! start_$b > "$D/start.log" 2>&1; then
    echo "  failed to start, see $D/start.log"; ROWS+=("$b|did not start (see raw logs)"); stop_stack; continue
  fi
  if [ "$(timeout 300 docker wait vayumq-sb-probe)" = 0 ]; then
    STARTUP=$(awk -v t0="$T0" '{printf "%.1f s", $1 - t0}' <(docker logs vayumq-sb-probe 2>/dev/null))
  else
    STARTUP="no produce in 300 s"
  fi
  docker rm -f vayumq-sb-probe >/dev/null 2>&1
  echo "  startup to first produce: $STARTUP"
  for c in "${STACK[@]}"; do docker logs "$c" > "$D/$c.startup.log" 2>&1; done
  if [[ $b == redpanda* ]]; then
    FSYNC="write_caching_default=$(docker exec vayumq-sb-$b rpk cluster config get write_caching_default 2>&1 | tr -d '\n') (true = ack before fsync)"
  fi
  # 2. idle memory and image size (whole stack, dependencies included)
  sleep 10
  RSS=0; for c in "${STACK[@]}"; do
    m=$(docker stats --no-stream --format '{{.MemUsage}}' "$c" | cut -d/ -f1 | mib); RSS=$((RSS + m)); echo "  idle $c: $m MiB"
  done
  SIZE=0; for i in $IMAGES; do SIZE=$((SIZE + $(docker image inspect --format '{{.Size}}' "$i") / 1000000)); done
  [ "$b" = vayumq ] && SIZE="$((SIZE + $(stat -c %s "$ROOT/target/release/vayu") / 1000000)) (binary $(($(stat -c %s "$ROOT/target/release/vayu") / 1000000)) MB + distroless/cc)"
  # 3. client compatibility (raw per-scenario table)
  BOOTSTRAP=localhost:$PORT timeout -k 10 900 "$ROOT/compat/run.sh" > "$D/compat.log" 2>&1
  sed -n '/^client /,/^$/p' "$D/compat.log" > "$D/compat.table"
  COMPAT=$(awk 'NR>1 && NF {for (i=2; i<=NF; i++) if ($i != "-") {n++; if ($i=="PASS"||$i=="XPASS") p++}} END {printf "%d/%d", p, n}' "$D/compat.table")
  echo "  compat: $COMPAT"
  # 4. throughput and p99 latency
  P1=$(perf "perf-default-$b"); P2=$(perf "perf-batched-$b" batch.size=65536 linger.ms=10)
  echo "  perf default: $P1   batched: $P2"
  # 5. crash test
  CONTAINER="$KILL" BOOTSTRAP=localhost:$PORT KILLS=$KILLS timeout -k 10 1800 "$ROOT/tests/crash.sh" > "$D/crash.log" 2>&1
  CRASH=$(grep -E '^(PASS|FAIL)' "$D/crash.log" | tail -1 | sed 's/ (read.*//; s/order_violations/order_viol/')
  [ -z "$CRASH" ] && CRASH="did not finish: $(grep -v '^%' "$D/crash.log" | tail -1)"
  echo "  crash: $CRASH"
  for c in "${STACK[@]}"; do docker logs "$c" > "$D/$c.log" 2>&1; done
  stop_stack
  ROWS+=("$b|$COMPAT|$P1|$P2|$CRASH|$SIZE|$RSS|$STARTUP|$FSYNC")
done

# RESULTS.md
{
  echo "# VayuMQ scoreboard"
  echo
  echo "**PRELIMINARY - $(date -u +%Y-%m-%d)**: measured on a shared developer machine while other jobs (compilers, other"
  echo "brokers) were running, so throughput, latency and startup numbers are noisy. Rerun on a quiet machine with"
  echo "\`bench/scoreboard.sh\` (one command) before quoting any number. Host: $(nproc) CPUs, $(free -g | awk '/Mem:/{print $2}') GiB RAM,"
  echo "kernel $(uname -r), load average at end $(cut -d' ' -f1-3 /proc/loadavg). Records per perf run: $RECORDS. Crash kills: $KILLS."
  echo
  echo "| Broker | Compat (PASS/cells) | Default: msg/s, MB/s, p99 ms | batch 64K linger 10: msg/s, MB/s, p99 ms | Crash test ($KILLS x kill -9) | Image MB | Idle RSS MiB | Start to first produce | fsync before ack? |"
  echo "|---|---|---|---|---|---|---|---|---|"
  for r in "${ROWS[@]}"; do
    IFS='|' read -r b c a1 a2 a3 b1 b2 b3 cr sz rss st fs <<< "$r"
    if [ -z "$a1" ]; then echo "| $b | $c | | | | | | | |"; continue; fi
    echo "| $b | $c | $a1, $a2, $a3 | $b1, $b2, $b3 | $cr | $sz | $rss | $st | $fs |"
  done
  echo
  echo "## Raw compatibility results per broker"
  echo
  echo "\`BOOTSTRAP=localhost:PORT compat/run.sh\`. In this mode run.sh still applies its XFAIL list (only \`--kafka\` ignores it),"
  echo "so XFAIL means FAIL and XPASS means PASS; the compat column counts PASS + XPASS over all cells."
  for b in $BROKERS; do
    [ -f "$OUT/$b/compat.table" ] || continue
    echo; echo "### $b"; echo; echo '```'; cat "$OUT/$b/compat.table"; sed -n '/^Non-PASS details:/,/^$/p' "$OUT/$b/compat.log"; echo '```'
  done
  echo
  echo "## Raw perf and crash output"
  for b in $BROKERS; do
    [ -d "$OUT/$b" ] || continue
    echo; echo "### $b"; echo; echo '```'
    grep -h "99th" "$OUT/$b"/perf-*.log 2>/dev/null
    grep -E "^(Crash test|kill |producer:|PASS|FAIL|first lost)" "$OUT/$b/crash.log" 2>/dev/null
    echo '```'
  done
  echo
  cat "$B/notes.md"
} > "$B/RESULTS.md"
echo "wrote $B/RESULTS.md (raw logs: $OUT)"
