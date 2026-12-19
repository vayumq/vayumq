#!/bin/bash
# MCP on a 3-node cluster, over stdio (`vayu mcp`, driven by tests/mcp_stdio.py): every tool must
# reach the partition leader or group coordinator it needs, not just the bootstrap broker.
#   1. A 6-partition RF=3 topic (leaders spread over 3 nodes), 600 records: consume and
#      describe_topic see all of them; search_messages finds one record on any partition.
#   2. cluster_health is healthy with 3 brokers; after kill -9 of one node it reports the
#      under-replicated partitions (degraded), and consume still reads all 600 records.
#   tests/mcp-cluster.sh            builds target/release/vayu first
# Env: DATA (default /var/tmp/vayu-repl-mcp, wiped), PORT_BASE (default 38292).
set -u
export DATA=${DATA:-/var/tmp/vayu-repl-mcp} PORT_BASE=${PORT_BASE:-38292}
source "$(dirname "$0")/lib-cluster.sh"
cd "$ROOT" && cargo build --release --locked -q || exit 1
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-mcp-cluster.XXXXXX")
trap 'nodes_kill_all' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
pass() { echo "PASS: $*"; }

# Tool calls as JSON lines on stdin -> one result line each.
mcp() { python3 "$T/mcp_stdio.py" "$VAYU" mcp -b "$BOOTSTRAP" --allow-writes --config "$WORK/none.toml"; }
q() { python3 -c "import json,sys; v=[json.loads(l) for l in sys.stdin]; print(eval(sys.argv[1], {'v': v}))" "$1"; }

rm -rf "$DATA"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done

out=$(echo '{"tool": "create_topic", "args": {"topic": "spread", "partitions": 6, "replication_factor": 3}}' | mcp)
for _ in $(seq 50); do [ "$(echo "$out" | q 'v[0]["ok"]')" = True ] && break; sleep 0.2
  out=$(echo '{"tool": "create_topic", "args": {"topic": "spread", "partitions": 6, "replication_factor": 3}}' | mcp); done
full_isr() {
  "$VAYU" topic describe "$1" -b "localhost:$(client_port 1)" 2>/dev/null |
    awk -F'\t' '$3 ~ /^Partition: / { n++; if ($6 ~ /^Isr: [0-9]+,[0-9]+,[0-9]+$/) ok++ } END { exit !(n > 0 && n == ok) }'
}
for _ in $(seq 100); do full_isr spread && break; sleep 0.2; done
full_isr spread || fail "spread not fully replicated"
leaders=$(for p in 0 1 2 3 4 5; do leader_of spread $p; done | sort -u | wc -l)
[ "$leaders" -ge 2 ] || fail "partition leaders not spread over nodes ($leaders distinct)"
seq 1 600 | sed 's/.*/{"n": &}/' | "$VAYU" produce spread -b "localhost:$(client_port 1)" || fail "produce"

out=$(mcp <<'EOF'
{"tool": "consume", "args": {"topic": "spread", "from_beginning": true, "max_records": 500, "max_bytes": 1048576}}
{"tool": "consume", "args": {"topic": "spread", "partition": 5, "from_beginning": true, "max_records": 500, "max_bytes": 1048576}}
{"tool": "describe_topic", "args": {"topic": "spread"}}
{"tool": "search_messages", "args": {"topic": "spread", "json_path": "n", "equals": "599", "from_beginning": true}}
{"tool": "cluster_health", "args": {}}
EOF
)
[ "$(echo "$out" | q 'all(r["ok"] for r in v)')" = True ] || fail "a call failed: $out"
[ "$(echo "$out" | q 'v[0]["result"]["count"]')" = 500 ] || fail "consume: not capped at 500"
[ "$(echo "$out" | q 'v[2]["result"]["messages"]')" = 600 ] || fail "describe_topic: $(echo "$out" | q 'v[2]')"
[ "$(echo "$out" | q 'v[3]["result"]["count"]')" = 1 ] || fail "search: $(echo "$out" | q 'v[3]')"
[ "$(echo "$out" | q 'v[4]["result"]["status"]')" = healthy ] || fail "health: $(echo "$out" | q 'v[4]')"
[ "$(echo "$out" | q 'len(v[4]["result"]["brokers"])')" = 3 ] || fail "health: not 3 brokers"
# Page through every partition with `next`, as an agent would: all 600 records, each once.
read_all() { # -> number of distinct (partition, offset) read, paging 100 at a time
  python3 - "$VAYU" "$BOOTSTRAP" "$WORK/none.toml" "$T/mcp_stdio.py" <<'PY'
import json, subprocess, sys, time
vayu, bootstrap, cfg, client = sys.argv[1:]
seen = set()
for p in range(6):
    offset = 0
    while True:
        req = {"tool": "consume", "args": {"topic": "spread", "partition": p, "offset": offset, "max_records": 100, "max_bytes": 1048576}}
        for _ in range(50):  # leaders of a killed node move first
            out = subprocess.run(["python3", client, vayu, "mcp", "-b", bootstrap, "--config", cfg],
                                 input=json.dumps(req) + "\n", capture_output=True, text=True).stdout
            r = json.loads(out)
            if r["ok"]:
                break
            time.sleep(0.3)
        res = r["result"]
        for x in res["records"]:
            assert (p, x["offset"]) not in seen, ("duplicate", p, x["offset"])
            seen.add((p, x["offset"]))
        if res["count"] == 0 or res["next"][str(p)] >= res["end"][str(p)]:
            break
        offset = res["next"][str(p)]
print(len(seen))
PY
}
total=$(read_all)
[ "$total" = 600 ] || fail "consume, paging every partition: $total of 600"
pass "3 nodes, leaders on $leaders nodes: consume paged (600/600, none twice), describe_topic, search, cluster_health healthy"

victim=2
node_kill $victim
for _ in $(seq 100); do
  h=$(echo '{"tool": "cluster_health", "args": {}}' | mcp)
  # Right after the kill a partition may briefly sit below min ISR (critical) until the surviving
  # follower rejoins the new leader's ISR; then all 6 stay under-replicated (degraded).
  [ "$(echo "$h" | q 'v[0]["result"]["status"]')" = degraded ] && break
  sleep 0.3
done
[ "$(echo "$h" | q 'v[0]["result"]["status"]')" = degraded ] || fail "health after kill: $h"
# The internal scheduler and CDC topics are under-replicated too; count the test topic's.
[ "$(echo "$h" | q 'sum(p["topic"] == "spread" for p in v[0]["result"]["under_replicated"]["partitions"])')" = 6 ] ||
  fail "under-replicated: $h"
total=$(read_all)
[ "$total" = 600 ] || fail "consume after kill: $total of 600"
pass "node $victim killed: cluster_health degraded (6 under-replicated), consume still 600/600"
rm -rf "$WORK" "$DATA"
