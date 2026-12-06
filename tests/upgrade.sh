#!/bin/bash
# Rolling upgrade from the previous release (N-1) under load: three nodes start on the released
# binary (OLD_VERSION, downloaded from GitHub releases), an idempotent acks=all producer and a
# consumer group run the whole time, and each node in turn is stopped (SIGTERM), restarted on the
# binary built from this tree and given time to rejoin the ISR before the next one. Then: every
# acked record is there exactly once and in order, the consumer read every acked record, and the
# replicas are byte-identical.
#   PORT_BASE=39092 DATA=/var/tmp/vayu-upgrade tests/upgrade.sh
# Env: OLD_VERSION (default 0.1.0), RATE msgs/s (default 2000).
set -u
source "$(dirname "$0")/lib-cluster.sh"
OLD_VERSION=${OLD_VERSION:-0.1.0} RATE=${RATE:-2000}
export RATE
NEW=$VAYU OLD=$ROOT/target/upgrade/vayu-$OLD_VERSION
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-upgrade.XXXXXX")
chmod 777 "$WORK"
TOPIC=upgrade-$(date +%s)
PRODUCER=vayu-upgrade-producer-$$ CONSUMER=vayu-upgrade-consumer-$$
trap 'nodes_kill_all; docker rm -f $PRODUCER $CONSUMER >/dev/null 2>&1' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
describe() { "$NEW" topic describe "$1" -b "localhost:$(client_port 3)" 2>/dev/null; }
settled() { # every partition of $1 has 3 replicas in its ISR
  describe "$1" | awk -F'\t' '$3 ~ /^Partition: / { n++; i=$6; sub("Isr: ", "", i); if (split(i, b, ",") == 3) ok++ } END { exit !(n > 0 && n == ok) }'
}
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0"; }
consumed() { cut -d' ' -f2 "$WORK/consumed" 2>/dev/null || echo 0; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
if [ ! -x "$OLD" ]; then
  mkdir -p "$(dirname "$OLD")"
  curl -fsSL "https://github.com/vayumq/vayumq/releases/download/v$OLD_VERSION/vayu-x86_64-unknown-linux-gnu.tar.gz" |
    tar -xzO --wildcards '*vayu' > "$OLD" && chmod +x "$OLD" || fail "download of v$OLD_VERSION"
fi
"$OLD" version | grep -q "$OLD_VERSION" || fail "$OLD is not $OLD_VERSION"

rm -rf "$DATA"
VAYU=$OLD
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Upgrade test: released $OLD_VERSION -> this tree, topic $TOPIC, work dir $WORK, ports from $PB"

py_setup || exit 1
for _ in $(seq 100); do RF=3 py "$PY_IMAGE" python /t/crash.py create "$BOOTSTRAP" "$TOPIC" /work >/dev/null 2>&1 && break; sleep 0.5; done
for _ in $(seq 120); do settled "$TOPIC" && break; sleep 0.5; done
RF=3 py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
py --name "$CONSUMER" "$PY_IMAGE" python /t/crash.py consume "$BOOTSTRAP" "$TOPIC" /work > "$WORK/consumer.log" 2>&1 &
CONSUMER_JOB=$!
for _ in $(seq 300); do [ "$(progress | cut -d' ' -f2)" -gt 0 ] && break; sleep 0.2; done
sleep 10
echo "load running on $OLD_VERSION: sent/acked $(progress)"

VAYU=$NEW
for i in $NODES; do
  kill -TERM "${PID[$i]}" && wait "${PID[$i]}" 2>/dev/null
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
  echo "node $i upgraded, ISR full again in $((SECONDS - t0)) s; sent/acked $(progress), consumed $(consumed)"
  sleep 5
done

touch "$WORK/stop"
wait $PRODUCER_JOB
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
echo "PASS: rolling upgrade $OLD_VERSION -> this tree under load; 0 acked records lost or duplicated, consumer read every ack, replicas byte-identical"
