#!/bin/bash
# Rolling upgrade from the previous release (N-1) under load: three nodes start on the released
# binary (OLD_VERSION, downloaded from GitHub releases), an idempotent acks=all producer and a
# consumer group run the whole time, and each node in turn is stopped (SIGTERM), restarted on the
# binary built from this tree and given time to rejoin the ISR before the next one. Then: every
# acked record is there exactly once and in order, the consumer read every acked record, and the
# replicas are byte-identical.
#   PORT_BASE=39092 DATA=/var/tmp/vayu-upgrade tests/upgrade.sh
# Env: OLD_VERSION (default 0.2.0), RATE msgs/s (default 2000), VAYU_BIN (prebuilt binary).
set -uo pipefail
source "$(dirname "$0")/lib-cluster.sh"
OLD_VERSION=${OLD_VERSION:-0.2.0} RATE=${RATE:-2000}
RUST_LOG=${RUST_LOG:-warn},vayu::cluster=info
export RATE
NEW=${VAYU_BIN:-$VAYU} OLD=$ROOT/target/upgrade/vayu-$OLD_VERSION
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-upgrade.XXXXXX") || exit 1
chmod 777 "$WORK"
TOPIC=upgrade-$(date +%s)
PRODUCER=vayu-upgrade-producer-$$ CONSUMER=vayu-upgrade-consumer-$$
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
describe() { "$NEW" topic describe "$1" -b "localhost:$(client_port 3)" 2>/dev/null; }
settled() { # every partition of $1 has 3 replicas in its ISR
  describe "$1" | awk -F'\t' '$3 ~ /^Partition: / { n++; i=$6; sub("Isr: ", "", i); if (split(i, b, ",") == 3) ok++ } END { exit !(n > 0 && n == ok) }'
}
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0 -1"; }
all_acking() { # every partition must ack a record sent after this checkpoint
  local sent t0=$SECONDS
  read -r sent _ < <(progress)
  until [ "$(progress | cut -d' ' -f3)" -ge "$sent" ]; do
    [ $((SECONDS - t0)) -lt 30 ] || fail "producer stuck on at least one partition: $(progress)"
    sleep 0.2
  done
}
consumed() { cut -d' ' -f2 "$WORK/consumed" 2>/dev/null || echo 0; }

if [ -z "${VAYU_BIN:-}" ]; then
  mkdir -p "$ROOT/target" || exit 1
  lock="$ROOT/target/build.lock"
  if [ -f "$ROOT/../briefs/build.lock" ]; then lock=$(realpath "$ROOT/../briefs/build.lock"); fi
  (cd "$ROOT" && CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 flock "$lock" cargo build -q --release --locked) || exit 1
fi
[ -x "$NEW" ] || fail "missing binary $NEW"
if [ ! -x "$OLD" ]; then
  mkdir -p "$(dirname "$OLD")"
  curl -fsSL "https://github.com/vayumq/vayumq/releases/download/v$OLD_VERSION/vayu-x86_64-unknown-linux-gnu.tar.gz" |
    tar -xzO --wildcards '*vayu' > "$OLD" && chmod +x "$OLD" || fail "download of v$OLD_VERSION"
fi
"$OLD" version | grep -q "$OLD_VERSION" || fail "$OLD is not $OLD_VERSION"

mkdir -p "$DATA" || exit 1
DATA=$(mktemp -d "$DATA/upgrade.XXXXXX") || exit 1
trap 'nodes_kill_all' EXIT
VAYU=$OLD
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Upgrade test: released $OLD_VERSION -> this tree, topic $TOPIC, work dir $WORK, ports from $PB"

py_setup || exit 1
for _ in $(seq 100); do RF=3 py "$PY_IMAGE" python /t/crash.py create "$BOOTSTRAP" "$TOPIC" /work >/dev/null 2>&1 && break; sleep 0.5; done
for _ in $(seq 120); do settled "$TOPIC" && break; sleep 0.5; done
settled "$TOPIC" || fail "initial ISR not full"
trap 'nodes_kill_all; docker rm -f "$PRODUCER" "$CONSUMER" >/dev/null 2>&1' EXIT
RF=3 py -e UPGRADE=1 --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
py --name "$CONSUMER" "$PY_IMAGE" python /t/crash.py consume "$BOOTSTRAP" "$TOPIC" /work > "$WORK/consumer.log" 2>&1 &
CONSUMER_JOB=$!
all_acking
sleep 10
echo "load running on $OLD_VERSION: sent/acked/slowest partition sequence $(progress)"

case $OLD_VERSION in 0.1.* | 0.2.*) PRE_LEASE=true ;; *) PRE_LEASE=false ;; esac
# Leave the old controller up while the first two upgraded leaders serve traffic.
controller=$("$NEW" cluster status -b "$BOOTSTRAP" | awk '/^controller: / {print $2}')
[[ $controller =~ ^[123]$ ]] || fail "unknown controller: $controller"
order=()
for i in $NODES; do [ "$i" = "$controller" ] || order+=("$i"); done
VAYU=$NEW
for i in "${order[@]}" "$controller"; do
  kill -TERM "${PID[$i]}" || fail "node $i exited before upgrade"
  wait "${PID[$i]}" 2>/dev/null
  PID[$i]=
  node_start "$i"
  wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not restart on the new binary"
  t0=$SECONDS
  until settled "$TOPIC" && settled __consumer_offsets; do
    [ $((SECONDS - t0)) -gt 120 ] && { describe "$TOPIC"; fail "ISR not full 120 s after upgrading node $i"; }
    sleep 0.5
  done
  before=$(consumed) t0=$SECONDS
  until [ "$(consumed)" -gt "$before" ]; do [ $((SECONDS - t0)) -gt 60 ] && fail "consumer stuck after upgrading node $i"; sleep 0.5; done
  sleep 5
  all_acking
  echo "node $i upgraded, ISR full; sent/acked/slowest partition sequence $(progress), consumed $(consumed)"
  # Only an old version without leases (before 0.3.0) must keep them off until every node is new.
  if $PRE_LEASE && [ "$i" != "$controller" ] && grep -Eq 'leader leases enabled|leader lease expired' "$WORK"/n*.log; then
    fail "leases enforced during mixed-version operation"
  fi
done

# The expired counter is also exported at zero before finalization. Check apply on each node.
for i in $NODES; do
  for _ in $(seq 60); do grep -q 'leader leases enabled at metadata level' "$WORK/n$i.log" && break; sleep 0.5; done
  grep -q 'leader leases enabled at metadata level' "$WORK/n$i.log" || fail "node $i never enabled leases"
done
all_acking
touch "$WORK/stop"
wait "$PRODUCER_JOB" || { cat "$WORK/producer.log"; fail "producer failed or some requests never succeeded"; }
cat "$WORK/producer.log"
[ -s "$WORK/acked" ] || fail "producer wrote no ack log"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"
t0=$SECONDS
until [ "$(consumed)" -ge "$(wc -l < "$WORK/acked")" ]; do [ $((SECONDS - t0)) -gt 90 ] && break; sleep 1; done
touch "$WORK/stop_consume"
wait $CONSUMER_JOB || { cat "$WORK/consumer.log"; fail "the consumer missed acked records"; }
tail -1 "$WORK/consumer.log"
nodes_kill_all
replicas_identical "$TOPIC" || fail "replicas differ"
echo "PASS: rolling upgrade $OLD_VERSION -> this tree, leases enabled on all nodes, every send acked, 0 lost or duplicated, consumer read every ack, replicas byte-identical"
