#!/bin/bash
# VayuMQ client-compatibility suite. See compat/README.md.
#   compat/run.sh                        build + start VayuMQ on :19092 (PORT=...), run every client
#   BOOTSTRAP=host:port compat/run.sh    run against an already-running broker
#   compat/run.sh --kafka                start real Apache Kafka on :29092 (PORT=...) as a baseline, run, clean up
#   CLIENTS="python go" compat/run.sh    run a subset
#   VAYU_BIN=path compat/run.sh          start a prebuilt broker instead of building this tree
set -u
C=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$C")

# Expected failures ("not yet" rows), as client/scenario globs. Remove an entry to make it required.
XFAIL=""

CLIENTS=${CLIENTS:-"java-cli java java-2.8 java-3.0 java-3.6 java-3.7 python python-1.9 go node"}
SCENARIOS="a-connect b-create c-produce d-consume e-group f-perf g-txn"

KAFKA_IMAGE=apache/kafka:4.3.1
JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk # the kafka image ships a JRE that can't run .java sources
# java-2.8 ... run java/Compat.java on an older kafka-clients jar from Maven Central: version:sha256
OLD_JAVA="2.8.2:0351de6b808f551e4c6cf230a83984d653e14776cc0f4621e7a3eab377e2f621
  3.0.2:18661864d84e6c2c06e56c4a927a17bd95e29d99ad90ea71cbd3f3092bb864a7
  3.6.2:91f7cc26498fc11f4adfe4ada8229fc7cfbe991aef25ed583a92c78d6310de90
  3.7.2:caac34d6f3e441621533e27ddd7e5fe9c316b048e21b7673a94235dec8a55bed"
SLF4J=1.7.36:d3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0
MAVEN=https://repo1.maven.org/maven2
PY_IMAGE=python:3.12.16-slim CONFLUENT_KAFKA=2.16.2
OLD_PY_IMAGE=python:3.10.19-slim OLD_CONFLUENT_KAFKA=1.9.2 # python-1.9: no 1.9 wheels for 3.12
GO_IMAGE=golang:1.26.11 # franz-go version pinned in go/go.mod
NODE_IMAGE=node:22.23.5-slim KAFKAJS=2.2.4

OUT=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-compat.XXXXXX")
CLEANUP=()
cleanup() { for c in "${CLEANUP[@]}"; do eval "$c"; done; }
trap cleanup EXIT
trap 'exit 130' INT TERM

wait_port() { # host:port, seconds
  for _ in $(seq "$2"); do (exec 3<>"/dev/tcp/${1%:*}/${1##*:}") 2>/dev/null && return 0; sleep 1; done
  echo "broker at $1 not reachable" >&2; return 1
}

if [ "${1:-}" = --kafka ]; then
  PORT=${PORT:-29092} # controller on PORT+1
  BOOTSTRAP=localhost:$PORT
  KC=vayumq-compat-kafka-$$
  docker run -d --rm --name "$KC" --network host \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:$PORT,CONTROLLER://:$((PORT + 1)) \
    -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:$PORT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:$((PORT + 1)) \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    "$KAFKA_IMAGE" > /dev/null || exit 1
  CLEANUP+=("docker logs $KC > $OUT/broker.log 2>&1; docker rm -f $KC > /dev/null")
  wait_port "$BOOTSTRAP" 60 || exit 1
  sleep 3 # listener opens slightly before the controller has elected itself
  TARGET="Apache Kafka ($KAFKA_IMAGE)"
  XFAIL="" # the baseline must pass everything: that is what proves the tests are right
elif [ -n "${BOOTSTRAP:-}" ]; then
  TARGET="external broker"
else
  PORT=${PORT:-19092} # PORT=... to run beside another broker
  BOOTSTRAP=localhost:$PORT
  VAYU=${VAYU_BIN:-$ROOT/target/debug/vayu}
  [ -n "${VAYU_BIN:-}" ] || (cd "$ROOT" && ~/.cargo/bin/cargo build -q) || { echo "cargo build failed" >&2; exit 1; }
  DATA=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-data.XXXXXX")
  VAYUMQ_LISTEN=0.0.0.0:$PORT VAYUMQ_DATA_DIR=$DATA "$VAYU" start > "$OUT/broker.log" 2>&1 &
  PID=$!
  CLEANUP+=("kill $PID 2>/dev/null; wait $PID 2>/dev/null; rm -rf $DATA")
  wait_port "$BOOTSTRAP" 30 || exit 1
  # The port answering is not enough: another process may hold it and ours exited.
  kill -0 "$PID" 2>/dev/null || { echo "VayuMQ did not start:" >&2; cat "$OUT/broker.log" >&2; exit 1; }
  TARGET="VayuMQ $("$VAYU" --version | cut -d' ' -f2) (pid $PID)"
fi
echo "Target: $TARGET at $BOOTSTRAP   logs: $OUT"

# dk <client> <docker run args...>: run a client container with the suite mounted read-only.
dk() {
  local name=vayumq-compat-$1-$$; shift
  CLEANUP+=("docker rm -f $name > /dev/null 2>&1")
  timeout -k 10 400 docker run --rm --network host --name "$name" -v "$C:/compat:ro" "$@"
}

run_client() { # client topic
  local B=$BOOTSTRAP T=$2
  case $1 in
    java-cli) dk "$1" --entrypoint bash "$KAFKA_IMAGE" /compat/java/cli.sh "$B" "$T" ;;
    java) # kafka-clients + deps copied once from the kafka image into a volume
      local libs=vayumq-compat-kafkalibs-${KAFKA_IMAGE##*:}
      docker run --rm -u 0 -v "$libs:/libs" --entrypoint sh "$KAFKA_IMAGE" -c '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }'
      dk "$1" -v "$libs:/libs:ro" "$JDK_IMAGE" java -cp '/libs/*' /compat/java/Compat.java "$B" "$T" ;;
    java-*) # the same program on an older kafka-clients jar, downloaded once into a volume and checked
      local e v sha libs
      e=$(echo "$OLD_JAVA" | grep -o "${1#java-}\.[0-9]*:[0-9a-f]*") || { echo "unknown client $1"; return 1; }
      v=${e%%:*} sha=${e#*:} libs=vayumq-compat-kafkaclients-${e%%:*}
      docker run --rm -v "$libs:/libs" -w /libs "$JDK_IMAGE" sh -c "[ -e done ] || {
        curl -fsSO $MAVEN/org/apache/kafka/kafka-clients/$v/kafka-clients-$v.jar &&
        curl -fsSO $MAVEN/org/slf4j/slf4j-api/${SLF4J%%:*}/slf4j-api-${SLF4J%%:*}.jar &&
        printf '%s  %s\n' $sha kafka-clients-$v.jar ${SLF4J#*:} slf4j-api-${SLF4J%%:*}.jar | sha256sum -c --quiet &&
        touch done; }" || return 1
      dk "$1" -v "$libs:/libs:ro" "$JDK_IMAGE" java -cp '/libs/*' /compat/java/Compat.java "$B" "$T" ;;
    python) dk "$1" -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps "$PY_IMAGE" sh -c \
      "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$CONFLUENT_KAFKA; exec python /compat/python/compat.py $B $T" ;;
    python-1.9) dk "$1" -v "vayumq-compat-py-$OLD_CONFLUENT_KAFKA:/deps" -e PYTHONPATH=/deps "$OLD_PY_IMAGE" sh -c \
      "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$OLD_CONFLUENT_KAFKA; exec python /compat/python/compat.py $B $T" ;;
    go) dk "$1" -v vayumq-compat-go:/root/.cache -e GOMODCACHE=/root/.cache/mod -e GOFLAGS=-mod=readonly \
      -w /compat/go "$GO_IMAGE" go run . "$B" "$T" ;;
    node) dk "$1" -v "vayumq-compat-node-$KAFKAJS:/deps" -e NODE_PATH=/deps/node_modules "$NODE_IMAGE" sh -c \
      "[ -d /deps/node_modules/kafkajs ] || npm install -s --prefix /deps kafkajs@$KAFKAJS; exec node /compat/node/compat.js $B $T" ;;
  esac
}

RUN=$(date +%s)
JOBS=()
for c in $CLIENTS; do run_client "$c" "compat-$c-$RUN" > "$OUT/$c.log" 2>&1 & JOBS+=($!); done
wait "${JOBS[@]}" # not bare wait: the broker is a background job too

FAILED=0 DETAILS=""
printf '\n%-10s' client; for s in $SCENARIOS; do printf ' %-10s' "$s"; done; echo
for c in $CLIENTS; do
  printf '%-10s' "$c"
  for s in $SCENARIOS; do
    line=$(grep -m1 "^RESULT $s " "$OUT/$c.log")
    if [ -z "$line" ]; then
      case $s/$c in # scenarios only some clients run
        f-perf/java-cli | g-txn/java | g-txn/java-[0-9]*) ;;
        f-perf/* | g-txn/*) printf ' %-10s' -; continue ;;
      esac
      line="RESULT $s FAIL no result (client crashed or timed out, see $OUT/$c.log)"
    fi
    st=$(echo "$line" | cut -d' ' -f3) detail=$(echo "$line" | cut -d' ' -f4-)
    xf=0; for g in $XFAIL; do case "$c/$s" in $g) xf=1 ;; esac; done
    if [ $xf = 1 ]; then case $st in PASS) st=XPASS ;; FAIL) st=XFAIL ;; esac; fi
    [ "$st" = FAIL ] && FAILED=1
    [ "$st" != PASS ] && DETAILS+="  $c/$s $st: $detail"$'\n'
    printf ' %-10s' "$st"
  done
  echo
done
[ -n "$DETAILS" ] && printf '\nNon-PASS details:\n%s' "$DETAILS"
echo
[ $FAILED = 0 ] && echo "OK (XFAIL = expected 'not yet'; XPASS = remove it from XFAIL in run.sh)" || echo "FAILED"
exit $FAILED
