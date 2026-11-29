#!/bin/bash
# The real run behind the video: broker, Indian e-commerce load, console captures, terminal sessions,
# kill -9, CDC, Apache Kafka, and the proof reruns. Outputs land in /var/tmp/vayu-video/*.txt and
# docs/demo/captures/*.cast; docs/demo/src/collect_numbers.py turns them into docs/demo/numbers.json.
#   docs/demo/src/shoot/shoot.sh                      every phase, from an empty data dir
#   docs/demo/src/shoot/shoot.sh resume crash cdc      only some phases, on the existing data dir
# Phases: banner load tour detail crash cdc finish bench proof kafka (resume = start the broker + a short live load)
# Needs: docker, node + `npm ci` in docs/demo/src, google-chrome, a release `vayu` (VAYU=path, default target/release/vayu).
# Work dirs: /var/tmp/vayu-demo (broker data, ~1 GB) and /var/tmp/vayu-video (console frames, results).
# Ports: broker 9492, console 9480, Apache Kafka 9493, Postgres 55462, crash test 9494.
set -u
S=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$S/../../../.." && pwd)
D=/var/tmp/vayu-demo V=/var/tmp/vayu-video
CAPS=$V/caps CASTS=$REPO/docs/demo/captures
VAYU=${VAYU:-$REPO/target/release/vayu}
PHASES=${*:-banner load tour detail crash cdc finish bench proof kafka}
mkdir -p "$D/bin" "$D/work" "$D/sessions" "$CAPS" "$CASTS"
chmod 777 "$D/work"
cp "$VAYU" "$D/bin/vayu"
cp "$S"/bin/* "$D/bin/"
cp "$S"/lib.sh "$S"/session-*.sh "$D/sessions/" # run from here: nothing on screen points into the repo
cp "$S/../workload.py" "$D/work/"
cp "$S/bulk-changes.sql" "$D/"
export VAYU_TESTS=$REPO/tests VAYU_SHOOT=$S
LOG=$V/shoot.log
log() { echo "[$(date +%T)] $*" | tee -a "$LOG"; }
rec() { python3 "$S/../record.py" "$CASTS/$1.cast" "$2" "$3" "${@:4}"; }
cap() { node "$S/../capture.mjs" "$S/shots/$1.json" "$CAPS/$1" 2>&1 | tee -a "$LOG"; }
PY() { docker run --rm --network host -v $D/work:/work -v vayumq-compat-py-2.16.2:/deps -e PYTHONPATH=/deps python:3.12.16-slim python /work/workload.py "$@"; }
broker() { (cd $D && { VAYUMQ_LISTEN=0.0.0.0:9492 VAYU_CONSOLE_CONFIG=$D/console.toml PGPASSWORD=vayu-demo nohup bin/vayu start --console 127.0.0.1:9480 >> broker.log 2>&1 & echo $! > broker.pid; }); }
stop_broker() { [ -s $D/broker.pid ] && kill "$(cat $D/broker.pid)" 2>/dev/null; sleep 2; }
wait_port() { for _ in $(seq 600); do (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0; sleep 0.2; done; return 1; }
load_wait() {
  for c in clicks orders profiles; do while docker ps -q --filter name=vayu-demo-load-$c | grep -q .; do sleep 2; done; done
  touch $D/work/stop-consumers
  while docker ps -q --filter name=vayu-demo-load- | grep -q .; do sleep 1; done
}
cleanup() { docker rm -f vayu-demo-pg vayu-demo-kafka vayu-demo-acked $(docker ps -aq --filter name=vayu-demo-load-) >/dev/null 2>&1; stop_broker; }
trap cleanup EXIT
has() { [[ " $PHASES " == *" $1 "* ]]; }

if has load; then
  stop_broker
  rm -rf "$D/data" "$D/broker.log" "$D/work/counts.log" "$D/work/stop-consumers" "$D/acked"
  : > "$LOG"
  cp "$S/console.toml" "$D/console.toml"; chmod 600 "$D/console.toml"
fi
if has banner; then
  log "banner"   # its own empty data dir; 132 columns so the wordmark doesn't wrap
  rm -rf "$D/fresh"; mkdir -p "$D/fresh"
  (cd $D && rec start 132 32 --max 6 -- bash sessions/session-start.sh)
  rm -rf "$D/fresh"
fi
if has load; then
  log "broker + topics + backfill"
  broker; wait_port 9492
  PY setup localhost:9492 | tee -a "$LOG"
  for s in clicks orders profiles; do PY produce localhost:9492 $s 0 ${BACKFILL:-15} & done; wait
  log "live load"
  (cd $D && SECS=${LIVE:-480} bash "$S/run-load.sh" >/dev/null)
  sleep 25
fi
if has resume; then
  log "resume: broker on the existing data + ${LIVE:-150} s of live load"
  broker; wait_port 9492; sleep 3
  (cd $D && SECS=${LIVE:-150} bash "$S/run-load.sh" >/dev/null)
  sleep 25
fi
if has tour; then
  for k in k1-overview k2-topics k3-messages k4-groups k5-schedule; do log "capture $k"; cap $k; done
fi
if has detail; then log "capture k3b-detail"; cap k3b-detail; fi
if has crash; then
  log "crash"
  $D/bin/vayu topic delete payments.ledger -b localhost:9492 >/dev/null 2>&1 # numbered records start at 0 again
  cap k6b-crash &
  sleep 4
  (cd $D && rec crash 110 26 -- bash sessions/session-crash.sh)
  wait
  log "crash verify: $(cat $D/acked/verify.txt)"
fi
if has cdc; then
  log "cdc"
  docker rm -f vayu-demo-pg >/dev/null 2>&1
  docker run -d --rm --name vayu-demo-pg -p 55462:5432 -e POSTGRES_USER=cdc -e POSTGRES_PASSWORD=vayu-demo -e POSTGRES_DB=shop \
    postgres:17.12-alpine -c wal_level=logical >/dev/null
  until docker exec vayu-demo-pg pg_isready -h 127.0.0.1 -U cdc -d shop >/dev/null 2>&1; do sleep 1; done
  sleep 2
  $D/bin/vayu cdc remove shop -b localhost:9492 >/dev/null 2>&1 # a connector left by an earlier run
  docker exec -i -e PGPASSWORD=vayu-demo vayu-demo-pg psql -q -h 127.0.0.1 -U cdc -d shop < "$S/cdc-setup.sql"
  cap k7-cdc &
  sleep 3
  (cd $D && rec cdc 110 26 -- bash sessions/session-cdc.sh)
  wait
  log "cdc verify: $(tr '\n' ' ' < $D/cdc-verify.txt)"
  docker rm -f vayu-demo-pg >/dev/null 2>&1
fi
if has finish; then
  log "wait for the load to finish"
  load_wait
  log "counts:"; tee -a "$LOG" < $D/work/counts.log
  du -sb $D/data > $V/datadir.txt
fi
if has bench; then
  log "bench"
  $D/bin/vayu bench -b localhost:9492 --topic bench --num-records 1000000 --record-size 1024 --acks all 2>&1 | tee $V/bench.txt | tail -4
  date -Iseconds >> $V/bench.txt
fi
if has proof; then
  log "compat suite against this broker"
  (cd "$REPO" && BOOTSTRAP=localhost:9492 compat/run.sh) > $V/compat.txt 2>&1; tail -12 $V/compat.txt | tee -a "$LOG"
  date -Iseconds >> $V/compat.txt
fi
stop_broker
if has proof; then
  log "crash test, 5 kills (tests/crash.sh with this binary instead of cargo build)"
  mkdir -p $V/crashroot/target/release
  ln -sfn "$REPO/tests" $V/crashroot/tests
  cp $D/bin/vayu $V/crashroot/target/release/vayu
  sed 's#(cd "$ROOT" \&\& ~/.cargo/bin/cargo build -q --release) || exit 1#: prebuilt#; s#^T=.*#T='"$REPO"'/tests#; s#^ROOT=.*#ROOT='"$V"'/crashroot#' "$REPO/tests/crash.sh" > $V/crash-prebuilt.sh
  (KILLS=5 PORT=9494 TMPDIR=$V bash $V/crash-prebuilt.sh) > $V/proof-crash.txt 2>&1; tail -3 $V/proof-crash.txt | tee -a "$LOG"
  date -Iseconds >> $V/proof-crash.txt
  rm -rf $V/crashroot $V/crash-prebuilt.sh
fi
if has kafka; then
  log "Apache Kafka + standalone console"
  docker run -d --rm --name vayu-demo-kafka -p 9493:9092 -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9094 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9493 \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9094 \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 apache/kafka:4.3.1 >/dev/null
  wait_port 9493; sleep 8
  docker run --rm --network host -v vayumq-compat-py-2.16.2:/deps -e PYTHONPATH=/deps python:3.12.16-slim python -c "
from confluent_kafka.admin import AdminClient, NewTopic
a = AdminClient({'bootstrap.servers': 'localhost:9493'})
[f.result(30) for f in a.create_topics([NewTopic('orders', 6, 1), NewTopic('payments', 6, 1), NewTopic('clickstream', 12, 1)]).values()]"
  rm -f $D/work/stop-consumers
  K() { docker run -d --rm --name "vayu-demo-load-$1" --network host -v $D/work:/work -v vayumq-compat-py-2.16.2:/deps -e PYTHONPATH=/deps -e NO_SCHEDULE=1 -e OUT=/work/kafka python:3.12.16-slim python /work/workload.py "${@:2}" >/dev/null; }
  mkdir -p $D/work/kafka; chmod 777 $D/work/kafka
  K k1 produce localhost:9493 clicks 8000 70
  K k2 produce localhost:9493 orders 1500 70
  K k3 consume localhost:9493 order-fulfilment orders 0
  K k4 consume localhost:9493 analytics clickstream 3000
  sleep 20
  (cd $D && rec kafka 110 26 --max 40 -- bash sessions/session-kafka.sh) &
  sleep 6
  cap k8-kafka
  wait
  touch $D/work/stop-consumers
fi
log "done: $PHASES"
