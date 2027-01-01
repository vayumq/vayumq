# Helpers for the cluster tests (tests/cluster.sh, tests/failover.sh, tests/cluster-ops.sh); source
# it, don't run it. Node i (1..3, and 4+ for nodes added later) serves Kafka clients on
# 29092+100*i (29192, 29292, 29392) and cluster traffic on the next port (29193, ...), with its data
# in $DATA/n$i. Env: DATA (default /var/tmp/vayu-repl), PORT_BASE (default 29092) to run beside
# another cluster. Nodes not in the first three start with --join (`vayu cluster add-node` adds them).
T=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ROOT=$(dirname "$T")
VAYU=${VAYU_BIN:-$ROOT/target/release/vayu}
DATA=${DATA:-/var/tmp/vayu-repl}
NODES="1 2 3"
PB=${PORT_BASE:-29092}
PEERS=1@127.0.0.1:$((PB + 101)),2@127.0.0.1:$((PB + 201)),3@127.0.0.1:$((PB + 301))
BOOTSTRAP=localhost:$((PB + 100)),localhost:$((PB + 200)),localhost:$((PB + 300))
PY_IMAGE=python:3.12.16-slim CONFLUENT_KAFKA=2.16.2 # same pins as compat/
declare -A PID

client_port() { echo $((PB + 100 * $1)); }
internal_port() { echo $((PB + 100 * $1 + 1)); }

wait_port() { for _ in $(seq "$2"); do (exec 3<>"/dev/tcp/${1%:*}/${1##*:}") 2>/dev/null && return 0; sleep 0.2; done; return 1; }

node_start() { # node
  local i=$1 peers=$PEERS join=
  mkdir -p "$DATA/n$i"
  case ",$PEERS," in *",$i@"*) ;; *) peers="$PEERS,$i@127.0.0.1:$(internal_port "$i")" join=--join ;; esac
  # LISTEN_PROTO (e.g. SASL_PLAINTEXT) and START_ARGS (extra flags) for tests that need them;
  # CLUSTER_LISTEN=1 binds the internal port while --peers names a proxy (tests/partition.sh).
  # shellcheck disable=SC2086
  RUST_LOG=${RUST_LOG:-info} "$VAYU" start --listen "${LISTEN_PROTO:+$LISTEN_PROTO://}0.0.0.0:$(client_port "$i")" \
    --advertised-host localhost --data-dir "$DATA/n$i" --node-id "$i" --peers "$peers" $join ${START_ARGS:-} \
    ${CLUSTER_LISTEN:+--cluster-listen 127.0.0.1:$(internal_port "$i")} >> "$WORK/n$i.log" 2>&1 &
  PID[$i]=$!
}

node_kill() { # node: kill -9, only the process this script started
  local i=$1
  [ -n "${PID[$i]:-}" ] || return 0
  kill -9 "${PID[$i]}" 2>/dev/null
  wait "${PID[$i]}" 2>/dev/null
  PID[$i]=
}

nodes_kill_all() { for i in $NODES; do node_kill "$i"; done; }

# The node leading a partition, from the metadata of a live node other than $3 (a node that just
# restarted may answer from stale metadata for a moment), e.g. leader_of topic 0 [skip-node]
# The coordinator partition of KEY (a group or transactional id) among N: Kafka's
# Utils.abs(key.hashCode()) % N (src/cluster.rs partition_for). ASCII keys.
coord_partition() {
  local h=0 i c
  for ((i = 0; i < ${#1}; i++)); do printf -v c '%d' "'${1:i:1}"; h=$(((h * 31 + c) & 0xFFFFFFFF)); done
  ((h >= 0x80000000)) && h=$((h - 0x100000000))
  ((h == -2147483648)) && h=0
  echo $(((h < 0 ? -h : h) % $2))
}
# The partition of TOPIC (__consumer_offsets, __transaction_state) that coordinates KEY.
coord_part() {
  local i n
  for i in $NODES; do
    [ -n "${PID[$i]:-}" ] || continue
    n=$("$VAYU" topic describe "$1" -b "localhost:$(client_port "$i")" 2>/dev/null | grep -c $'\tPartition: ') && [ "$n" -gt 0 ] &&
      { coord_partition "$2" "$n"; return 0; }
  done
  return 1
}
leader_of() {
  local i
  for i in $NODES; do
    [ -n "${PID[$i]:-}" ] && [ "$i" != "${3:-}" ] || continue
    "$VAYU" topic describe "$1" -b "localhost:$(client_port "$i")" 2>/dev/null |
      awk -F'\t' -v p="Partition: $2" '$3 == p { sub("Leader: ", "", $4); if ($4 >= 0) { print $4; f=1; exit } } END { exit !f }' && return 0
  done
  return 1
}

py() { # docker run args...: confluent-kafka in the compat volume, host network
  docker run --rm --network host -v "$T:/t:ro" -v "$WORK:/work" -v "vayumq-compat-py-$CONFLUENT_KAFKA:/deps" \
    -e PYTHONPATH=/deps -e RATE="${RATE:-5000}" -e RF="${RF:-3}" "$@"
}

# Check every acked record of $1 (tests/crash.py verify). A verdict (PASS/FAIL line) is final; a
# client that could not read at all (e.g. a Raft quorum still electing after restarts, while a node
# still answers from its last metadata) is retried for up to a minute instead of reported as loss.
verify_topic() { # topic
  local out try
  for try in $(seq 12); do
    out=$(py "$PY_IMAGE" python /t/crash.py verify "$BOOTSTRAP" "$1" /work 2>&1)
    if echo "$out" | grep -q '^PASS: acked='; then echo "$out" | grep '^PASS: '; return 0; fi
    if echo "$out" | grep -q '^FAIL: acked='; then echo "$out" | grep -E '^(FAIL: |first lost)'; return 1; fi
    echo "verify: cluster not serving yet (try $try): $(echo "$out" | grep -o 'KafkaError{[^}]*}' | head -1)"
    sleep 5
  done
  echo "$out" | tail -3
  return 1
}

py_setup() {
  py "$PY_IMAGE" sh -c "[ -d /deps/confluent_kafka ] || pip install -q --root-user-action=ignore --target /deps confluent-kafka==$CONFLUENT_KAFKA"
}

# Byte-identical replicas: for every partition dir of the topic, the .log files of all nodes match.
replicas_identical() { # topic
  local d p sums first=1 out=0
  for d in "$DATA"/n1/"$1"-*; do
    p=$(basename "$d")
    sums=$(for i in $NODES; do (cd "$DATA/n$i/$p" 2>/dev/null && cat ./*.log 2>/dev/null | sha256sum | cut -c1-16); done | sort -u)
    sizes=$(for i in $NODES; do cat "$DATA/n$i/$p"/*.log 2>/dev/null | wc -c; done | tr '\n' ' ')
    if [ "$(echo "$sums" | wc -l)" = 1 ]; then echo "  $p: identical on all nodes ($sizes bytes)"; else echo "  $p: DIFFERENT ($sizes bytes)"; out=1; fi
    first=0
  done
  [ $first = 0 ] || { echo "  no partitions of $1 found"; out=1; }
  return $out
}

# VAYU_BIN: a prebuilt broker instead of building this tree.
ops_build() {
  if [ -n "${VAYU_BIN:-}" ]; then VAYU=$VAYU_BIN; return; fi
  (cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release)
}

ops_wait() {
  local start=$SECONDS
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS - start >= 60)); then echo "Timed out waiting for $*" >&2; return 1; fi
    sleep 0.3
  done
}

ops_ready() {
  "$VAYU" cluster status -b "$1" | grep "^$2 .*voter .*localhost:.*maintenance=off" >/dev/null
}

# As in upgrade.sh, wait for this tree's finalized metadata level.
ops_finalized() {
  local level
  level=$(sed -n 's/^pub const LEVEL: u32 = \([0-9]*\);$/\1/p' "$ROOT/src/cluster/meta.rs")
  [ -n "$level" ] && grep -q "cluster: metadata level [0-9]* -> $level\b" "$WORK/n1.log"
}
