#!/bin/bash
# Share groups (KIP-932) under failures: produce N records, consume them with several Java
# KafkaShareConsumers in one share group while nodes are killed -9 and restarted, then check:
#   - every "ok" record was accepted (no loss), no delivery was accepted twice, and no delivery came
#     after the accepted one (a late ACCEPT of an older, expired delivery succeeds as in Kafka);
#   - records held by consumers that crashed without acknowledging were delivered again;
#   - "reject" records were not delivered again after a successful REJECT;
#   - "poison" records (always released) stopped after share.delivery.count.limit (5) deliveries;
#   - kafka-share-groups.sh --describe shows the group with its start offsets at the log end.
#   tests/share-groups.sh            3 nodes: kills the group coordinator and partition leaders
#   SINGLE=1 tests/share-groups.sh   1 node: kills and restarts it
# Env: DATA (default /var/tmp/vayu-share-e2e, wiped), PORT_BASE (default 29092), N records (3000),
# WORK_MS per record and worker (20).
# Containers are named vayu-share-*; Java runs from eclipse-temurin with kafka-clients from the
# apache/kafka image (copied once into a volume, as compat/run.sh).
set -u
DATA=${DATA:-/var/tmp/vayu-share-e2e}
source "$(dirname "$0")/lib-cluster.sh"
N=${N:-3000}
WORK_MS=${WORK_MS:-20} # each worker spends this long per record, so the kills land mid-run
KAFKA_IMAGE=apache/kafka:4.3.1
JDK_IMAGE=eclipse-temurin:21.0.13.1_2-jdk
LIBS=vayumq-compat-kafkalibs-${KAFKA_IMAGE##*:}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayu-share.XXXXXX")
chmod 777 "$WORK"
TOPIC=jobs-$(date +%s)
GROUP=workers-$$
C=vayu-share-$$
trap 'touch $WORK/stop 2>/dev/null; nodes_kill_all; [ -n "${SPID:-}" ] && kill -9 $SPID 2>/dev/null; docker ps -aq --filter name=$C | xargs -r docker rm -f >/dev/null' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
if [ -n "${SINGLE:-}" ]; then
  BOOTSTRAP=localhost:$PB
  single_start() {
    RUST_LOG=${RUST_LOG:-info} "$VAYU" start --listen "0.0.0.0:$PB" --advertised-host localhost --data-dir "$DATA/single" >> "$WORK/single.log" 2>&1 &
    SPID=$!
    wait_port "localhost:$PB" 100 || fail "node did not start"
  }
  single_start
  echo "1 node up (pid $SPID), work dir $WORK"
else
  for i in $NODES; do node_start "$i"; done
  for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
  echo "3 nodes up (pids ${PID[1]} ${PID[2]} ${PID[3]}), work dir $WORK"
fi

docker run --rm --name "$C-libs" -u 0 -v "$LIBS:/libs" --entrypoint sh "$KAFKA_IMAGE" -c '[ -e /libs/done ] || { cp /opt/kafka/libs/* /libs && touch /libs/done; }' || exit 1
java() { # name args...
  local name=$1; shift
  docker run --rm --network host --name "$C-$name" -v "$LIBS:/libs:ro" -v "$T:/t:ro" -v "$WORK:/work" \
    "$JDK_IMAGE" java -cp '/libs/*' /t/ShareWorker.java "$@"
}
kafka_tool() { # name tool args...
  local name=$1; shift
  docker run --rm --network host --name "$C-$name" --entrypoint "/opt/kafka/bin/$1" "$KAFKA_IMAGE" "${@:2}"
}

RF=3; [ -n "${SINGLE:-}" ] && RF=1
java setup setup "$BOOTSTRAP" "$TOPIC" "$GROUP" 3 $RF || fail "setup"
java produce produce "$BOOTSTRAP" "$TOPIC" "$N" || fail "produce"

# Workers: w1..w3 run throughout; c1..c3 crash (halt without acknowledging) after some records.
WORKERS=()
for w in 1 2 3; do java "w$w" consume "$BOOTSTRAP" "$TOPIC" "$GROUP" "/work/w$w.log" -1 "$WORK_MS" > "$WORK/w$w.out" 2>&1 & WORKERS+=($!); done
for w in 1 2 3; do java "c$w" consume "$BOOTSTRAP" "$TOPIC" "$GROUP" "/work/c$w.log" $((40 * w)) "$WORK_MS" > "$WORK/c$w.out" 2>&1 & WORKERS+=($!); done

accepted() { cat "$WORK"/*.log 2>/dev/null | awk '$2 == "ACK" && $4 == "ACCEPT" && $5 == "ok" {print $3}' | sort -u | wc -l; }
want=$(seq 0 $((N - 1)) | awk '$1 % 50 != 7 && $1 % 20 != 3' | wc -l)
KILLS=0
for _ in $(seq 60); do [ "$(accepted)" -gt 0 ] && break; sleep 1; done # the JVMs start and join
sleep 3
echo "accepted so far: $(accepted)/$want"
if [ -n "${SINGLE:-}" ]; then
  for round in 1 2; do
    kill -9 "$SPID"; wait "$SPID" 2>/dev/null; KILLS=$((KILLS + 1))
    echo "killed -9 the node (round $round)"
    sleep 2
    single_start
    sleep 8
    echo "accepted so far: $(accepted)/$want"
  done
else
  for round in 1 2; do
    coord=$(leader_of __consumer_offsets "$(coord_part __consumer_offsets "$GROUP")") || fail "no coordinator"
    node_kill "$coord"; KILLS=$((KILLS + 1))
    echo "killed -9 node $coord (group and share coordinator)"
    sleep 6
    node_start "$coord"
    sleep 6
    echo "accepted so far: $(accepted)/$want"
    lead=$(leader_of "$TOPIC" $((round % 3))) || fail "no leader"
    node_kill "$lead"; KILLS=$((KILLS + 1))
    echo "killed -9 node $lead (leader of $TOPIC-$((round % 3)))"
    sleep 6
    node_start "$lead"
    sleep 6
    echo "accepted so far: $(accepted)/$want"
  done
fi

# Wait until every ok record is accepted and every poison record was delivered for the 5th time.
poison_left() {
  cat "$WORK"/*.log 2>/dev/null | awk -v n="$N" '$2 == "GOT" && $4 > c[$3] { c[$3] = $4 }
    END { for (i = 7; i < n; i += 50) if (c["k" i] < 5) left++; print left + 0 }'
}
for _ in $(seq 120); do
  [ "$(accepted)" -ge "$want" ] && [ "$(poison_left)" = 0 ] && break
  sleep 2
done
echo "accepted: $(accepted)/$want"
touch "$WORK/stop"
wait "${WORKERS[@]}"
sleep 2
kafka_tool describe kafka-share-groups.sh --bootstrap-server "$BOOTSTRAP" --describe --group "$GROUP" > "$WORK/describe" 2>&1
cat "$WORK/describe"
grep -q "$GROUP.*$TOPIC" "$WORK/describe" || fail "kafka-share-groups.sh --describe does not show the group"
# All 3 partitions are done: their start offsets add up to the N records produced.
starts=$(awk -v t="$TOPIC" '$2 == t { s += $4; n++ } END { print n "/" s }' "$WORK/describe")
[ "$starts" = "3/$N" ] || fail "start offsets (partitions/sum) $starts, want 3/$N"
kafka_tool list kafka-share-groups.sh --bootstrap-server "$BOOTSTRAP" --list > "$WORK/list" 2>&1
grep -qx "$GROUP" "$WORK/list" || fail "kafka-share-groups.sh --list: $(cat "$WORK/list")"
echo "kafka-share-groups.sh --list shows $GROUP"

cat "$WORK"/w*.log "$WORK"/c*.log | sort -s -n -k1,1 > "$WORK/all"
python3 - "$WORK/all" "$N" "$KILLS" "$WORK" <<'EOF' || fail "verification"
import glob, sys
from collections import defaultdict
path, n, kills, work = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
got, ok, unknown = defaultdict(int), defaultdict(list), defaultdict(int)
maxcount = defaultdict(int)
after_ok = []
# A worker logs GOT when it processes a record, possibly long after fetching it (and after its
# lock ran out and the record went elsewhere), so order deliveries by delivery count, not log time.
# The record is done at its highest successfully acknowledged delivery d: no delivery above d may
# exist. A late ACCEPT/REJECT of an older delivery after that succeeds without effect, as in Kafka
# (SharePartition skips batches below the start offset); it is counted, not failed.
done, finals = {}, defaultdict(list)
for log in glob.glob(f"{work}/w*.log") + glob.glob(f"{work}/c*.log"):
    last = {}
    for line in open(log):
        f = line.split()[1:]
        if len(f) >= 3 and f[0] == "GOT":
            last[f[1]] = int(f[2])
        elif len(f) >= 4 and f[0] == "ACK" and f[3] == "ok" and f[2] != "RELEASE" and f[1] in last:
            done[f[1]] = max(done.get(f[1], 0), last[f[1]])
            finals[f[1]].append(last[f[1]])
for line in open(path):
    f = line.split()[1:]
    if not f:
        continue
    if f[0] == "GOT":
        k = f[1]
        if k in done and int(f[2]) > done[k] and k not in after_ok:
            after_ok.append(k)
        got[k] += 1
        maxcount[k] = max(maxcount[k], int(f[2]))
    elif f[0] == "ACK":
        k, t, st = f[1], f[2], f[3]
        if st == "ok":
            ok[k].append(t)
        else:
            unknown[k] += 1
bad = []
kind = lambda i: "poison" if i % 50 == 7 else "reject" if i % 20 == 3 else "ok"
counts = defaultdict(int)
redelivered = 0
for i in range(n):
    k = f"k{i}"
    acc = [t for t in ok[k] if t == "ACCEPT"]
    rej = [t for t in ok[k] if t == "REJECT"]
    counts[kind(i)] += 1
    if got[k] > 1:
        redelivered += 1
    if len(finals[k]) != len(set(finals[k])):
        bad.append(f"{k}: one delivery acknowledged twice {sorted(finals[k])}")
    if kind(i) == "ok":
        if not acc and not unknown[k]:
            bad.append(f"{k} never accepted (delivered {got[k]} times)")
    elif kind(i) == "reject":
        if not rej and not unknown[k]:
            bad.append(f"{k} never rejected")
    else:
        if got[k] > 5 + kills:
            bad.append(f"poison {k} delivered {got[k]} times (limit 5, {kills} kills)")
        # (a consumer that crashed may have been handed a delivery it never logged)
        if maxcount[k] != 5:
            bad.append(f"poison {k}: last delivery count {maxcount[k]}, want 5")
ack_unknown = sum(1 for k in unknown if not ok[k])
stale = sum(len(v) - 1 for v in finals.values() if v)
print(f"records: {dict(counts)}; delivered more than once: {redelivered}; acks with unknown outcome only: {ack_unknown}; late acks of expired deliveries: {stale}")
print(f"poison: deliveries seen {sorted(set(got[f'k{i}'] for i in range(n) if kind(i) == 'poison'))}, last delivery count {sorted(set(maxcount[f'k{i}'] for i in range(n) if kind(i) == 'poison'))}")
# Records a crashed consumer received but never acknowledged went to another consumer.
crashed_held = set()
for f in glob.glob(f"{work}/c*.log"):
    lines = [l.split()[1:] for l in open(f)]
    if not any(l == ["CRASH"] for l in lines):
        continue
    held = {l[1] for l in lines if l[0] == "GOT"} - {l[1] for l in lines if l[0] == "ACK"}
    crashed_held |= held
lost = [k for k in crashed_held if got[k] < 2 and kind(int(k[1:])) != "poison"]
print(f"records held by crashed consumers: {len(crashed_held)}, delivered again: {len(crashed_held) - len(lost)}")
if not crashed_held:
    bad.append("no crashed consumer held records")
if lost:
    bad.append(f"held by a crashed consumer, never delivered again: {lost[:5]}")
if after_ok:
    bad.append(f"delivered again after a successful ACCEPT/REJECT: {after_ok[:5]} ({len(after_ok)})")
for b in bad[:20]:
    print("BAD:", b)
sys.exit(1 if bad else 0)
EOF
[ "$(accepted)" -ge "$want" ] || fail "only $(accepted)/$want accepted"

# read_committed (share.isolation.level): only committed transactional records are delivered.
TX=$TOPIC-txn
java txsetup setup "$BOOTSTRAP" "$TX" "$GROUP-rc" 1 $RF read_committed || fail "setup $TX"
java txproduce txproduce "$BOOTSTRAP" "$TX" 200 || fail "produce $TX"
rm -f "$WORK/stop"
java rc consume "$BOOTSTRAP" "$TX" "$GROUP-rc" /work/rc.log -1 0 > "$WORK/rc.out" 2>&1 &
RC=$!
for _ in $(seq 60); do
  [ "$(awk '$2 == "ACK" && $5 == "ok"' "$WORK/rc.log" 2>/dev/null | wc -l)" -ge 100 ] && break
  sleep 1
done
sleep 3 # anything aborted would show up now
touch "$WORK/stop"
wait $RC
got_c=$(awk '$2 == "GOT"' "$WORK/rc.log" | awk '{print $3}' | sed 's/k//' | awk 'int($1 / 10) % 2 == 0' | sort -u | wc -l)
got_a=$(awk '$2 == "GOT"' "$WORK/rc.log" | awk '{print $3}' | sed 's/k//' | awk 'int($1 / 10) % 2 == 1' | sort -u | wc -l)
echo "read_committed: committed records delivered $got_c/100, aborted delivered $got_a"
[ "$got_c" = 100 ] && [ "$got_a" = 0 ] || fail "read_committed share group"
echo "PASS: share group on $([ -n "${SINGLE:-}" ] && echo 1 node || echo 3 nodes), $N records, $KILLS kill -9s"
nodes_kill_all; rm -rf "$WORK" "$DATA"
