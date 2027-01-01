#!/bin/bash
# Rolling upgrade from the previous release (N-1) under load: three nodes start on the released
# binary (OLD_VERSION, downloaded from GitHub releases), an idempotent acks=all producer and a
# consumer group run the whole time, and each node in turn is stopped (SIGTERM), restarted on the
# binary built from this tree and given time to rejoin the ISR before the next one. Then: every
# acked record is there exactly once and in order, the consumer read every acked record, and the
# replicas are byte-identical.
#   PORT_BASE=39092 DATA=/var/tmp/vayu-upgrade tests/upgrade.sh
#   OLD_VERSION="0.2.0 0.3.1" ROLLBACK=1 tests/upgrade.sh   # the whole chain, with rollbacks
# Env: OLD_VERSION (default 0.2.0; a list starts on the first and rolls through each in turn),
# ROLLBACK=1 (on the last hop: upgrade two nodes, roll them back to the last release, then upgrade
# all; once the new level is finalized, the old binary must refuse to start on a node's data and
# the node must come back on the new one; if the last release already has this tree's level, it
# must instead run on the node's data and rejoin), RATE msgs/s (default 2000), VAYU_BIN (prebuilt binary).
set -uo pipefail
source "$(dirname "$0")/lib-cluster.sh"
OLD_VERSION=${OLD_VERSION:-0.2.0} RATE=${RATE:-2000} ROLLBACK=${ROLLBACK:-0}
RUST_LOG=${RUST_LOG:-warn},vayumq::cluster=info
export RATE
read -ra VERSIONS <<< "$OLD_VERSION"
NEW=${VAYU_BIN:-$VAYU}
bin() { echo "$ROOT/target/upgrade/vayu-$1"; }
# This tree's metadata level: a node logs "metadata level N -> LEVEL" when the cluster finalizes it.
LEVEL=$(grep -oP '^pub const LEVEL: u32 = \K[0-9]+' "$ROOT/src/cluster/meta.rs")
FINALIZED="cluster: metadata level [0-9]* -> $LEVEL\b"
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
  (cd "$ROOT" && CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 flock "$lock" cargo build -q --release --locked) || exit 1
fi
[ -x "$NEW" ] || fail "missing binary $NEW"
for v in "${VERSIONS[@]}"; do
  OLD=$(bin "$v")
  if [ ! -x "$OLD" ]; then
    mkdir -p "$(dirname "$OLD")"
    curl -fsSL "https://github.com/vayumq/vayumq/releases/download/v$v/vayu-x86_64-unknown-linux-gnu.tar.gz" |
      tar -xzO --wildcards '*vayu' > "$OLD" && chmod +x "$OLD" || fail "download of v$v"
  fi
  "$OLD" version | grep -q "$v" || fail "$OLD is not $v"
done
LAST=${VERSIONS[-1]}

mkdir -p "$DATA" || exit 1
DATA=$(mktemp -d "$DATA/upgrade.XXXXXX") || exit 1
trap 'nodes_kill_all' EXIT
VAYU=$(bin "${VERSIONS[0]}")
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
echo "Upgrade test: released $OLD_VERSION -> this tree, topic $TOPIC, work dir $WORK, ports from $PB"

# The level the first release finalized (0 before levels, or not yet logged): a hop to the same
# level has nothing to finalize.
for _ in $(seq 20); do grep -q 'cluster: metadata level' "$WORK/n1.log" && break; sleep 0.5; done
START_LEVEL=$(grep -oP 'cluster: metadata level [0-9]+ -> \K[0-9]+' "$WORK/n1.log" | tail -1)
START_LEVEL=${START_LEVEL:-0}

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
echo "load running on ${VERSIONS[0]}: sent/acked/slowest partition sequence $(progress)"

order() { # the non-controller nodes, then the controller (left on the old binary longest)
  local controller
  controller=$("$NEW" cluster status -b "$BOOTSTRAP" | awk '/^controller: / {print $2}')
  [[ $controller =~ ^[123]$ ]] || fail "unknown controller: $controller"
  for i in $NODES; do [ "$i" = "$controller" ] || echo "$i"; done
  echo "$controller"
}
roll() { # binary label node...: restart each node on the binary, wait until the cluster settles
  local to=$1 label=$2 i t0 before
  shift 2
  VAYU=$to
  for i in "$@"; do
    if [ -n "${PID[$i]}" ]; then
      kill -TERM "${PID[$i]}" || fail "node $i exited before moving to $label"
      wait "${PID[$i]}" 2>/dev/null
      PID[$i]=
    fi
    node_start "$i"
    wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not restart on $label"
    t0=$SECONDS
    until settled "$TOPIC" && settled __consumer_offsets; do
      [ $((SECONDS - t0)) -gt 120 ] && { describe "$TOPIC"; fail "ISR not full 120 s after moving node $i to $label"; }
      sleep 0.5
    done
    before=$(consumed) t0=$SECONDS
    until [ "$(consumed)" -gt "$before" ]; do [ $((SECONDS - t0)) -gt 60 ] && fail "consumer stuck after moving node $i to $label"; sleep 0.5; done
    sleep 5
    all_acking
    echo "node $i on $label, ISR full; sent/acked/slowest partition sequence $(progress), consumed $(consumed)"
    # Only an old version without leases (before 0.3.0) must keep them off until every node is new.
    # The last node of a full roll is the old controller: leases may start once it is new.
    if $PRE_LEASE && { [ $# -lt 3 ] || [ "$i" != "${*: -1}" ]; } && grep -Eq 'leader leases enabled|leader lease expired' "$WORK"/n*.log; then
      fail "leases enforced during mixed-version operation"
    fi
  done
}
pre_lease() { case $1 in 0.1.* | 0.2.*) echo true ;; *) echo false ;; esac; }

from=${VERSIONS[0]}
for v in "${VERSIONS[@]:1}"; do
  PRE_LEASE=$(pre_lease "$from")
  mapfile -t nodes < <(order)
  roll "$(bin "$v")" "$v" "${nodes[@]}"
  for i in $NODES; do # the new release finalizes its level (each release since 0.3 enables leases)
    for _ in $(seq 60); do grep -q 'leader leases enabled at metadata level' "$WORK/n$i.log" && break; sleep 0.5; done
    grep -q 'leader leases enabled at metadata level' "$WORK/n$i.log" || fail "node $i: $v never finalized its level"
  done
  from=$v
  START_LEVEL=$(grep -ohP 'cluster: metadata level [0-9]+ -> \K[0-9]+' "$WORK"/n*.log | sort -n | tail -1)
done
PRE_LEASE=$(pre_lease "$from")
mapfile -t nodes < <(order)
if [ "$ROLLBACK" = 1 ]; then
  # Mid-upgrade rollback: the level can't move while a node runs the old release, so the two
  # upgraded nodes can go back to it.
  roll "$NEW" "this tree" "${nodes[0]}" "${nodes[1]}"
  [ "$START_LEVEL" -lt "$LEVEL" ] && grep -q "$FINALIZED" "$WORK"/n*.log && fail "level finalized while node ${nodes[2]} runs $LAST"
  roll "$(bin "$LAST")" "$LAST (rollback)" "${nodes[0]}" "${nodes[1]}"
  echo "rolled nodes ${nodes[0]} and ${nodes[1]} back to $LAST"
  mapfile -t nodes < <(order)
fi
roll "$NEW" "this tree" "${nodes[@]}"

# The expired counter is also exported at zero before finalization. Check apply on each node.
for i in $NODES; do
  for _ in $(seq 60); do grep -q 'leader leases enabled at metadata level' "$WORK/n$i.log" && break; sleep 0.5; done
  grep -q 'leader leases enabled at metadata level' "$WORK/n$i.log" || fail "node $i never enabled leases"
done
if [ "$ROLLBACK" = 1 ] && [ "$START_LEVEL" -ge "$LEVEL" ]; then
  # Same level as the last release: nothing was finalized, so a node can still go back to it and
  # must rejoin on the data this tree wrote.
  i=${nodes[0]}
  roll "$(bin "$LAST")" "$LAST (rollback at the same level $LEVEL)" "$i"
  roll "$NEW" "this tree (after the rollback)" "$i"
elif [ "$ROLLBACK" = 1 ]; then
  # After finalization: the old release must refuse the node's data (it exits, Kafka refuses to
  # start below the finalized metadata.version) and the node comes back on the new binary.
  for i in $NODES; do
    for _ in $(seq 60); do grep -q "$FINALIZED" "$WORK/n$i.log" && break; sleep 0.5; done
    grep -q "$FINALIZED" "$WORK/n$i.log" || fail "node $i never applied the new level"
  done
  i=${nodes[0]}
  kill -TERM "${PID[$i]}" && wait "${PID[$i]}" 2>/dev/null
  PID[$i]=
  VAYU=$(bin "$LAST") node_start "$i"
  old=${PID[$i]} t0=$SECONDS
  while kill -0 "$old" 2>/dev/null; do
    [ $((SECONDS - t0)) -gt 60 ] && fail "$LAST kept running on node $i's data at the new level"
    sleep 0.5
  done
  wait "$old" && fail "$LAST exited 0 on node $i's data at the new level"
  tail -n 20 "$WORK/n$i.log" | grep -q 'run a newer VayuMQ' || fail "$LAST stopped without saying why: $(tail -n 3 "$WORK/n$i.log")"
  echo "$LAST refused node $i's data: $(grep -o 'cluster metadata is at level.*' "$WORK/n$i.log" | tail -1)"
  PID[$i]=
  roll "$NEW" "this tree (after the refused rollback)" "$i"
fi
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
echo "PASS: rolling upgrade ${OLD_VERSION// / -> } -> this tree$([ "$ROLLBACK" = 1 ] && { [ "$START_LEVEL" -ge "$LEVEL" ] && echo ", rollbacks mid-roll and after (same level $LEVEL)" || echo ", rollbacks before and after finalization"; }), leases enabled on all nodes, every send acked, 0 lost or duplicated, consumer read every ack, replicas byte-identical"
