#!/bin/bash
# Controlled shutdown under load: an idempotent acks=all producer writes to every partition while
# each node in turn (the controller last) is stopped with SIGTERM. The node must hand its
# leaderships over before it exits, so every partition acks a record sent after the SIGTERM within
# STALL_MAX seconds (a crash waits for the 5 s session timeout first). Each node is restarted and
# rejoins every ISR. Then: every acked record exactly once and in order, replicas byte-identical.
#   PORT_BASE=44092 tests/controlled-shutdown.sh
set -uo pipefail
source "$(dirname "$0")/lib-cluster.sh"
STALL_MAX=${STALL_MAX:-3} RATE=${RATE:-2000}
export RATE
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-shutdown.XXXXXX") || exit 1
chmod 777 "$WORK"
DATA=$WORK/data
TOPIC=shutdown-$$ PRODUCER=vayu-shutdown-producer-$$
trap 'nodes_kill_all; docker rm -f "$PRODUCER" >/dev/null 2>&1; [ -n "${KEEP:-}" ] || rm -rf "$WORK"' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; for i in $NODES; do echo "--- n$i"; tail -n 6 "$WORK/n$i.log"; done; KEEP=1; exit 1; }
describe() { # ask any running node
  local i
  for i in $NODES; do [ -n "${PID[$i]:-}" ] && "$VAYU" topic describe "$1" -b "localhost:$(client_port "$i")" 2>/dev/null && return; done
}
settled() { # every partition of $1 has 3 replicas in its ISR
  describe "$1" | awk -F'\t' '$3 ~ /^Partition: / { n++; i=$6; sub("Isr: ", "", i); if (split(i, b, ",") == 3) ok++ } END { exit !(n > 0 && n == ok) }'
}
progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0 -1"; }
slowest() { progress | cut -d' ' -f3; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=2 flock "${BUILD_LOCK:-$ROOT/target/.build.lock}" cargo build -q --release) || exit 1
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
py_setup || exit 1
for _ in $(seq 100); do RF=3 py "$PY_IMAGE" python /t/crash.py create "$BOOTSTRAP" "$TOPIC" /work >/dev/null 2>&1 && break; sleep 0.5; done
for _ in $(seq 120); do settled "$TOPIC" && break; sleep 0.5; done
settled "$TOPIC" || fail "initial ISR not full"
RF=3 py -e UPGRADE=1 --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!
for _ in $(seq 100); do [ "$(slowest)" -ge 0 ] 2>/dev/null && break; sleep 0.2; done
sleep 5

controller=$("$VAYU" cluster status -b "localhost:$(client_port 1)" | awk '/^controller: / {print $2}')
[[ $controller =~ ^[123]$ ]] || fail "unknown controller: $controller"
order=()
for i in $NODES; do [ "$i" = "$controller" ] || order+=("$i"); done
worst=0
for i in "${order[@]}" "$controller"; do
  leads=$(describe "$TOPIC" | grep -c "Leader: $i	")
  t0=$(date +%s.%N)
  kill -TERM "${PID[$i]}" || fail "node $i already exited"
  # Every partition must ack a record sent after the SIGTERM: the producer rewrites its progress
  # each second, so the first rewrite after the kill counts records sent after it.
  until [ "$(echo "$(stat -c %.3Y "$WORK/progress") > $t0" | bc)" = 1 ]; do sleep 0.05; done
  read -r sent _ < <(progress)
  until [ "$(slowest)" -ge "$sent" ]; do
    [ "$(echo "$(date +%s.%N) - $t0 > 30" | bc)" = 1 ] && fail "a partition stalled 30 s after stopping node $i: $(progress)"
    sleep 0.1
  done
  stall=$(echo "$(date +%s.%N) - $t0" | bc)
  for _ in $(seq 150); do kill -0 "${PID[$i]}" 2>/dev/null || break; sleep 0.1; done
  kill -0 "${PID[$i]}" 2>/dev/null && fail "node $i still running 15 s after SIGTERM"
  wait "${PID[$i]}"
  rc=$?
  PID[$i]=
  [ "$rc" = 0 ] || fail "node $i exited $rc after SIGTERM"
  grep -q 'controlled shutdown: leaderships moved' "$WORK/n$i.log" || fail "node $i did not finish a controlled shutdown"
  printf 'node %s (led %s partitions%s): SIGTERM -> every partition acking again in %.1f s\n' \
    "$i" "$leads" "$([ "$i" = "$controller" ] && echo ", controller")" "$stall"
  [ "$(echo "$stall > $worst" | bc)" = 1 ] && worst=$stall
  node_start "$i"
  wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not restart"
  t1=$SECONDS
  until settled "$TOPIC"; do [ $((SECONDS - t1)) -gt 60 ] && fail "ISR not full 60 s after restarting node $i"; sleep 0.5; done
done
[ "$(echo "$worst > $STALL_MAX" | bc)" = 1 ] && fail "worst stall ${worst}s > ${STALL_MAX}s"

touch "$WORK/stop"
wait "$PRODUCER_JOB" || { cat "$WORK/producer.log"; fail "producer failed"; }
cat "$WORK/producer.log"
verify_topic "$TOPIC" || fail "acked data lost or duplicated"
nodes_kill_all
replicas_identical "$TOPIC" || fail "replicas differ"
echo "PASS: SIGTERM on each node (controller last) moved its leaderships; worst stall ${worst}s; 0 lost or duplicated; replicas identical"
