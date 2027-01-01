#!/bin/bash
# Crash test: kill -9 the broker N times while an idempotent acks=all producer writes numbered
# messages, then verify every acknowledged message is present exactly once, in order.
#   tests/crash.sh                                     build VayuMQ (release), run it on :23092, kill it KILLS times
#   CONTAINER="c1 [c2]" BOOTSTRAP=host:port tests/crash.sh  crash existing Docker container(s): docker kill -s KILL, docker start
#   POWERCUT=1 CONTAINER=c BOOTSTRAP=host:port tests/crash.sh  power cuts in a tests/powercut container (LazyFS)
# Env: PORT (default 23092), KILLS (default 10), SEED (random), RATE msgs/s (default 20000), UP_MIN/UP_MAX seconds of
# uptime between kills (default 1-4), START_ARGS extra broker flags (e.g. --durability-log journal). Exits 0 on PASS.
set -u
T=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$T")
KILLS=${KILLS:-10} SEED=${SEED:-$RANDOM} UP_MIN=${UP_MIN:-1} UP_MAX=${UP_MAX:-4}
RANDOM=$SEED
PY_IMAGE=python:3.12.16-slim CONFLUENT_KAFKA=2.16.2 # same pins as compat/
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-crash.XXXXXX")
chmod 777 "$WORK"
TOPIC=crash-$(date +%s)
PRODUCER=vayumq-crash-producer-$$
CLEANUP=("docker rm -f $PRODUCER >/dev/null 2>&1")
trap 'for c in "${CLEANUP[@]}"; do eval "$c"; done' EXIT
trap 'exit 130' INT TERM

wait_port() { for _ in $(seq "$2"); do (exec 3<>"/dev/tcp/${1%:*}/${1##*:}") 2>/dev/null && return 0; sleep 0.2; done; return 1; }

if [ -n "${CONTAINER:-}" ]; then
  : "${BOOTSTRAP:?set BOOTSTRAP with CONTAINER}"
  start_broker() { # unquoted: may list several containers, started in order; retried, since docker can
    # refuse a start right after a kill ("unit ... was already loaded")
    for _ in $(seq 20); do docker start $CONTAINER >/dev/null 2>&1 && return; sleep 0.5; done
    docker start $CONTAINER >/dev/null
  }
  kill_broker() { docker kill -s KILL $CONTAINER >/dev/null; }
  if [ -n "${POWERCUT:-}" ]; then # tests/powercut: the container stays up and restarts the broker itself
    start_broker() { :; }
    kill_broker() { docker exec $CONTAINER /powercut.sh; }
  fi
  TARGET="container $CONTAINER"
else
  PORT=${PORT:-23092} # PORT=... to run beside another broker
  BOOTSTRAP=localhost:$PORT
  (cd "$ROOT" && ~/.cargo/bin/cargo build -q --release) || exit 1
  DATA=$WORK/data
  start_broker() {
    VAYUMQ_LISTEN=0.0.0.0:$PORT VAYUMQ_DATA_DIR=$DATA "$ROOT/target/release/vayu" start ${START_ARGS:-} >> "$WORK/broker.log" 2>&1 &  # old builds ignore "start"
    PID=$!
  }
  kill_broker() { kill -9 "$PID"; wait "$PID" 2>/dev/null; }
  start_broker
  CLEANUP+=('kill -9 $PID 2>/dev/null')
  TARGET="VayuMQ (target/release/vayu)"
fi
echo "Crash test: $TARGET at $BOOTSTRAP, $KILLS kills, seed $SEED, work dir $WORK"
wait_port "$BOOTSTRAP" 300 || { echo "broker not reachable"; exit 1; }

py() { # mode
  docker run --rm --network host -v "$T:/t:ro" -v "$WORK:/work" -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" \
    -e PYTHONPATH=/deps -e RATE="${RATE:-20000}" "$@"
}
# install confluent-kafka into the shared compat volume once
py "$PY_IMAGE" sh -c "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$CONFLUENT_KAFKA" || exit 1
py --name "$PRODUCER" "$PY_IMAGE" python /t/crash.py produce "$BOOTSTRAP" "$TOPIC" /work > "$WORK/producer.log" 2>&1 &
PRODUCER_JOB=$!

progress() { cat "$WORK/progress" 2>/dev/null || echo "0 0"; }
for _ in $(seq 600); do [ "$(progress | cut -d' ' -f2)" -gt 0 ] && break; sleep 0.2; done
for i in $(seq "$KILLS"); do
  sleep "$((UP_MIN + RANDOM % (UP_MAX - UP_MIN + 1))).$((RANDOM % 10))"
  read -r sent acked < <(progress)
  kill_broker
  printf 'kill %2d/%d: sent=%-8s acked=%s\n' "$i" "$KILLS" "$sent" "$acked"
  sleep "0.$((RANDOM % 10))"
  start_broker
  wait_port "$BOOTSTRAP" 600 || { echo "broker did not come back after kill $i"; exit 1; }
done
sleep 3 # let the producer get a few acks from the last incarnation
touch "$WORK/stop"
wait $PRODUCER_JOB
cat "$WORK/producer.log"
[ -s "$WORK/acked" ] || { echo "FAIL: producer wrote no ack log"; exit 1; }
py "$PY_IMAGE" python /t/crash.py verify "$BOOTSTRAP" "$TOPIC" /work
RC=$?
kill_broker 2>/dev/null; rm -rf "${DATA:-/nonexistent}"
[ $RC = 0 ] && rm -rf "$WORK" || echo "logs kept in $WORK"
exit $RC
