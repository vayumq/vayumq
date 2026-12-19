#!/usr/bin/env bash
# Scrape a three-broker cluster through partition and coordinator SIGKILL failover, then check
# scheduled delivery across a standalone restart. Follows tests/failover.sh's per-node PID tracking.
# Run after cargo build (override VAYU_BIN to use another binary). Needs curl and Python 3.
set -euo pipefail
source "$(dirname "$0")/lib-cluster.sh"
VAYU=${VAYU_BIN:-$ROOT/target/debug/vayu}
[ -x "$VAYU" ] || { echo "Build vayu first with cargo build"; exit 1; }

WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-metrics.XXXXXX")
kill_node() {
  local i=$1
  if [ -n "${PID[$i]:-}" ]; then
    kill -9 "${PID[$i]}" 2>/dev/null || true
    wait "${PID[$i]}" 2>/dev/null || true
    unset "PID[$i]"
  fi
}
cleanup() {
  local status=$?
  for i in 1 2 3 4; do kill_node "$i"; done
  if [ "$status" -ne 0 ]; then
    # KEEP_LOGS=dir keeps every node's full log of a failed run.
    if [ -n "${KEEP_LOGS:-}" ]; then mkdir -p "$KEEP_LOGS" && cp "$WORK"/node-*.log "$KEEP_LOGS"/; fi
    for log in "$WORK"/node-*.log; do
      if [ -f "$log" ]; then tail -60 "$log" >&2; fi
    done
  fi
  rm -rf -- "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*" >&2; exit 1; }

# Hold all reservations until every port is allocated, then bind only to loopback.
read -r -a ports < <(python3 - <<'PY'
import socket
sockets = [socket.socket() for _ in range(12)]
for sock in sockets:
    sock.bind(("127.0.0.1", 0))
ports = [sock.getsockname()[1] for sock in sockets]
assert not ({5432, 8080} & set(ports))
print(*ports)
PY
)
client_port() { echo "${ports[3 * ($1 - 1)]}"; }
internal_port() { echo "${ports[3 * ($1 - 1) + 1]}"; }
console_port() { echo "${ports[3 * ($1 - 1) + 2]}"; }
bootstrap() { echo "127.0.0.1:$(client_port "$1")"; }
PEERS="1@127.0.0.1:$(internal_port 1),2@127.0.0.1:$(internal_port 2),3@127.0.0.1:$(internal_port 3)"

start_node() {
  local i=$1
  shift
  "$VAYU" start --listen "$(bootstrap "$i")" --advertised-host 127.0.0.1 \
    --data-dir "$WORK/data-$i" --console "127.0.0.1:$(console_port "$i")" \
    --console-config "$WORK/console.toml" "$@" >>"$WORK/node-$i.log" 2>&1 &
  PID[$i]=$!
}
start_cluster_node() { start_node "$1" --node-id "$1" --peers "$PEERS"; }
scrape() { curl --noproxy '*' -fsS --max-time 3 "http://127.0.0.1:$(console_port "$1")/metrics" 2>/dev/null; }
sample() { scrape "$1" | awk -v sample="$2" 'index($0, sample " ") == 1 { print $NF }'; }
value_is() { local value; value=$(sample "$1" "$2") && [ "$value" = "$3" ]; }
value_over() { local value; value=$(sample "$1" "$2") && [ "${value:-0}" -gt "$3" ]; }
has_cluster_sample() {
  local i
  for i in $NODES; do
    if [ -n "${PID[$i]:-}" ] && value_is "$i" "$1" "$2"; then return 0; fi
  done
  return 1
}
leader_total_is() {
  local i value total=0
  for i in $NODES; do
    if [ -n "${PID[$i]:-}" ]; then
      value=$(sample "$i" "vayu_leader_partitions{node_id=\"$i\"}") || return 1
      [ -n "$value" ] || return 1
      total=$((total + value))
    fi
  done
  [ "$total" -eq "$1" ]
}
eventually() {
  local deadline=$((SECONDS + 45))
  until "$@"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out waiting for $*"
    sleep 0.25
  done
}

# Use the Kafka wire API for commits by a simple (generation -1) consumer. Use the internal
# request framing only to exercise the lag RPC's empty and invalid input handling.
wire() {
  local mode=$1 node=$2
  shift 2
  python3 - "$mode" "$(client_port "$node")" "$(internal_port "$node")" "$@" <<'PY'
import json
import socket
import struct
import sys

mode, client, internal, *args = sys.argv[1:]
def frame(port, body):
    with socket.create_connection(("127.0.0.1", int(port)), timeout=2) as sock:
        sock.sendall(struct.pack(">i", len(body)) + body)
        with sock.makefile("rb") as stream:
            size = stream.read(4)
            return stream.read(struct.unpack(">i", size)[0]) if size else b""

def string(value):
    return struct.pack(">h", len(value)) + value

def request(key, version, body):
    response = frame(client, struct.pack(">hhi", key, version, 17) + string(b"metrics") + body)
    assert struct.unpack_from(">i", response)[0] == 17, response
    return response[4:]

if mode == "coordinator":
    response = request(10, 1, string(b"metrics-group") + b"\0")
    _, error, message_len = struct.unpack_from(">ihh", response)
    if error:
        sys.exit(1)
    print(struct.unpack_from(">i", response, 8 + max(0, message_len))[0])
elif mode == "fetch":
    # OffsetFetch v1 for one partition: print the committed offset (-1: none).
    topic, partition = args[0].encode(), int(args[1])
    response = request(9, 1, string(b"metrics-group") + struct.pack(">i", 1) + string(topic) + struct.pack(">ii", 1, partition))
    assert struct.unpack_from(">i", response)[0] == 1
    size, = struct.unpack_from(">h", response, 4)
    at = 6 + size + 4
    _, offset = struct.unpack_from(">iq", response, at)
    size, = struct.unpack_from(">h", response, at + 12)
    error, = struct.unpack_from(">h", response, at + 14 + max(0, size))
    assert error == 0, error
    print(offset)
elif mode == "commit":
    grouped = {}
    for topic, partition, offset in zip(args[::3], args[1::3], args[2::3]):
        grouped.setdefault(topic.encode(), []).append((int(partition), int(offset)))
    body = string(b"metrics-group") + struct.pack(">ihqi", -1, 0, -1, len(grouped))
    for topic, parts in grouped.items():
        body += string(topic) + struct.pack(">i", len(parts))
        for partition, offset in parts:
            body += struct.pack(">iqh", partition, offset, 0)
    response = request(8, 2, body)
    assert struct.unpack_from(">i", response)[0] == len(grouped)
    at = 4
    for _ in grouped:
        size, = struct.unpack_from(">h", response, at)
        at += 2 + size
        count, = struct.unpack_from(">i", response, at)
        at += 4
        for _ in range(count):
            partition, error = struct.unpack_from(">ih", response, at)
            assert error == 0, (partition, error)
            at += 6
elif mode == "bad-client":
    assert frame(client, b"") == b""
    assert frame(client, struct.pack(">hhi", 32767, 0, 0)) == b""
    assert frame(client, struct.pack(">h", 18)) == b""
elif mode == "rpc-not-ready":
    assert frame(internal, b"\x13[]") == b""
elif mode == "rpc-limits":
    assert frame(internal, b"\x13[]") == b"[]"
    assert frame(internal, b"\x13{") == b""
    entry = dict(topic="missing", partition=0, id="00000000-0000-0000-0000-000000000000", epoch=0)
    body = json.dumps([entry] * 4096).encode()
    assert json.loads(frame(internal, b"\x13" + body)) == [None] * 4096
    assert frame(internal, b"\x13" + body[:-1] + b"," + json.dumps(entry).encode() + b"]") == b""
    assert frame(internal, b"\x13" + b" " * (2 << 20) + b"[]") == b""
else:
    raise ValueError(mode)
PY
}

start_cluster_node 1
eventually scrape 1 >/dev/null
wire rpc-not-ready 1
for i in 2 3; do start_cluster_node "$i"; done
for i in $NODES; do eventually value_is "$i" "vayu_leader_partitions{node_id=\"$i\"}" 0; done
eventually has_cluster_sample vayu_offline_partitions 0
wire rpc-limits 1

leader_total() {
  local i value total=0
  for i in $NODES; do
    value=$(sample "$i" "vayu_leader_partitions{node_id=\"$i\"}") || return 1
    total=$((total + ${value:-0}))
  done
  echo "$total"
}
# Internal topics also have leaders: scheduler and CDC state (created in the background at
# startup) and group offsets (created by FindCoordinator). Count them before the test topics,
# once the total holds still for 3 s.
leader_total_settled() {
  local a b c
  a=$(leader_total) && sleep 1.5 && b=$(leader_total) && sleep 1.5 && c=$(leader_total) &&
    [ "$a" = "$b" ] && [ "$b" = "$c" ] && [ "$a" -gt 0 ] && BASE=$a
}
# FindCoordinator creates the group offsets topic: look it up first.
eventually wire coordinator 1 >/dev/null
coordinator=$(wire coordinator 1)
offsets_replicated() { # the partition of metrics-group
  "$VAYU" topic describe __consumer_offsets -b "$(bootstrap "$coordinator")" |
    awk -F'\t' -v p="Partition: $(coord_part __consumer_offsets metrics-group)" '$3 == p && $5 ~ /^Replicas: [0-9]+,[0-9]+,[0-9]+$/ && $6 ~ /^Isr: [0-9]+,[0-9]+,[0-9]+$/ { ok=1 } END { exit !ok }'
}
eventually offsets_replicated
eventually leader_total_settled
echo "internal partition leaders: $BASE"
TOPIC=metrics-rf3
SINGLE=metrics-rf1
eventually "$VAYU" -b "$(bootstrap 1)" topic create "$TOPIC" --partitions 3 --replication-factor 3 --if-not-exists
eventually "$VAYU" -b "$(bootstrap 1)" topic create "$SINGLE" --partitions 3 --replication-factor 1 --if-not-exists
eventually value_is "$coordinator" vayu_consumer_group_lag_truncated 0
eventually leader_total_is "$((BASE + 6))"

remote=-1 local_part=-1
for p in 0 1 2; do
  l=$(leader_of "$TOPIC" "$p") || fail "$TOPIC-$p has no leader"
  if [ "$l" = "$coordinator" ]; then local_part=$p; else remote=$p; victim=$l; fi
done
[ "$remote" -ge 0 ] && [ "$local_part" -ge 0 ] || fail "expected local and remote leaders for $TOPIC"
single_part=-1
for p in 0 1 2; do
  if [ "$(leader_of "$SINGLE" "$p")" = "$victim" ]; then single_part=$p; fi
done
[ "$single_part" -ge 0 ] || fail "no RF=1 partition led by $victim"

printf '%s\n' one two three | "$VAYU" -b "$(bootstrap "$victim")" produce "$TOPIC" --partition "$remote"
records=$("$VAYU" -b "$(bootstrap "$victim")" consume "$TOPIC" --partition "$remote" --from-beginning --max-messages 3 --timeout-ms 1000)
[ "$records" = $'one\ntwo\nthree' ] || fail "unexpected records fetched from $TOPIC-$remote"
wire commit "$coordinator" "$TOPIC" "$remote" 1 "$TOPIC" "$local_part" 0 "$SINGLE" "$single_part" 0
lag_remote="vayu_consumer_group_lag{group=\"metrics-group\",topic=\"$TOPIC\",partition=\"$remote\"}"
lag_local="vayu_consumer_group_lag{group=\"metrics-group\",topic=\"$TOPIC\",partition=\"$local_part\"}"
lag_single="vayu_consumer_group_lag{group=\"metrics-group\",topic=\"$SINGLE\",partition=\"$single_part\"}"
eventually value_is "$coordinator" "$lag_remote" 2
value_is "$coordinator" "$lag_local" 0 || fail "lag missing for coordinator-local leader"
value_is "$coordinator" "$lag_single" 0 || fail "lag missing for RF=1 partition"
value_is "$victim" "$lag_remote" "" || fail "lag exposed on the non-coordinator"
value_over "$victim" vayu_bytes_in_total 0 || fail "missing produce bytes"
value_over "$victim" vayu_bytes_out_total 0 || fail "missing fetch bytes"
value_over "$victim" 'vayu_requests_total{api="Produce"}' 0 || fail "missing Produce request count"
value_over "$victim" 'vayu_request_latency_seconds_bucket{api="Fetch",le="+Inf"}' 0 || fail "missing Fetch latency"
before=$(sample "$victim" 'vayu_requests_total{api="ApiVersions"}')
wire bad-client "$victim"
eventually value_is "$victim" 'vayu_requests_total{api="ApiVersions"}' "$((${before:-0} + 1))"

offline="vayu_partition_offline{topic=\"$SINGLE\",partition=\"$single_part\"}"
under_replicated="vayu_partition_under_replicated{topic=\"$TOPIC\",partition=\"$remote\"}"
shrinks=$(sample "$coordinator" vayu_isr_shrinks_total)
expands=$(sample "$coordinator" vayu_isr_expands_total)
kill_node "$victim"
eventually value_is "$coordinator" "$lag_single" ""
eventually has_cluster_sample "$offline" 1
eventually has_cluster_sample "$under_replicated" 1
eventually leader_total_is "$((BASE + 5))"
new_leader=$(leader_of "$TOPIC" "$remote")
[ "$new_leader" != "$victim" ] || fail "leader did not move for $TOPIC-$remote"
eventually value_is "$coordinator" "$lag_remote" 2
eventually value_over "$coordinator" vayu_isr_shrinks_total "$shrinks"
shrunk=$(sample "$coordinator" vayu_isr_shrinks_total)
echo "PASS: killed leader $victim, $TOPIC-$remote moved to $new_leader, and $SINGLE-$single_part went offline"

start_cluster_node "$victim"
eventually has_cluster_sample "$offline" 0
eventually has_cluster_sample "$under_replicated" 0
eventually leader_total_is "$((BASE + 6))"
eventually value_over "$coordinator" vayu_isr_expands_total "$expands"
eventually value_over "$victim" vayu_isr_shrinks_total "$((shrunk - 1))"
eventually value_is "$coordinator" "$lag_single" 0

# The data partition and the group's __consumer_offsets partition rejoin independently. As in failover.sh,
# restore the full ISR before testing the next single-broker failure.
eventually offsets_replicated
kill_node "$coordinator"
coordinator_moved() {
  current=$(wire coordinator "$victim") && [ "$current" != "$coordinator" ]
}
eventually coordinator_moved
eventually value_is "$current" "$lag_remote" 2
eventually value_is "$current" "$lag_local" 0
start_cluster_node "$coordinator"
eventually value_over "$coordinator" vayu_isr_shrinks_total "$((shrunk - 1))"
value_is "$coordinator" "$lag_remote" "" || fail "old coordinator exposed stale lag for $TOPIC-$remote"
echo "PASS: killed group coordinator $coordinator, lag recovered on $current using durable commits"

# Deletion must retire the entire topic, including lag at the replicated coordinator.
"$VAYU" -b "$(bootstrap "$current")" topic delete "$TOPIC"
absent() {
  local body
  body=$(scrape "$1") && [[ $body != *"topic=\"$TOPIC\""* ]]
}
eventually leader_total_is "$((BASE + 3))"
for i in $NODES; do eventually absent "$i"; done
eventually "$VAYU" -b "$(bootstrap "$current")" topic create "$TOPIC" --partitions 3 --replication-factor 3 --if-not-exists
eventually leader_total_is "$((BASE + 6))"
eventually value_is "$current" vayu_consumer_group_lag_truncated 0
value_is "$current" "$lag_remote" "" || fail "stale lag after recreating $TOPIC-$remote"
# ...and the group's committed offsets: the new topic starts with none (Kafka:
# GroupCoordinator.onPartitionsDeleted).
no_commit() { [ "$(wire fetch "$1" "$TOPIC" "$remote")" = -1 ]; }
eventually no_commit "$current"
echo "PASS: deleting $TOPIC dropped metrics-group's committed offsets"

start_node 4
eventually value_is 4 vayu_schedule_delivered_total 0
eventually "$VAYU" -b "$(bootstrap 4)" topic create delayed --partitions 1 --if-not-exists
printf '%s\n' scheduled | "$VAYU" -b "$(bootstrap 4)" produce delayed --deliver-after 12s
eventually value_is 4 vayu_schedule_pending 1
kill_node 4
start_node 4
eventually value_is 4 vayu_schedule_delivered_total 1
eventually value_is 4 vayu_schedule_pending 0
before=$(sample 4 'vayu_requests_total{api="Produce"}')
printf '%s\n' no-ack | "$VAYU" -b "$(bootstrap 4)" produce delayed --acks 0
eventually value_is 4 'vayu_requests_total{api="Produce"}' "$((${before:-0} + 1))"
echo "PASS: scheduled record survived a kill and was delivered after restart"
