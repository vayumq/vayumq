#!/bin/bash
# MCP end-to-end test with the official MCP Inspector CLI (an independent MCP client) against a
# real broker, served by `vayu mcp --http`:
#   1. tools/list shows all 12 tools (writes enabled).
#   2. create_topic, produce and consume work; a masking rule from the console settings hides a
#      card number in what the agent reads, and search_messages finds records by JSON field.
#   3. cluster_health reports a single healthy node.
#   4. reset_group_offsets plans by default and commits only with dry_run=false; diagnose_group
#      then reports the group's lag with no consumers running as critical.
#   5. delete_topic refuses a wrong confirm and deletes with the right one.
#   6. The audit log has one line per call, with record data redacted.
#   7. With SASL, each HTTP Basic user runs as itself: ACLs let one user read a topic, not another.
#   tests/mcp.sh            builds target/release/vayu first; needs Docker (node:22-slim)
# Env: PORT (default 38092; MCP on PORT+1 and +2, a SASL broker on PORT+3), INSPECTOR (npm version, pinned).
# The npm cache lives in the Docker volume vayu-mcp-test-npm (docker volume rm it to clear).
set -u
cd "$(dirname "$0")/.."
cargo build --release --locked -q || exit 1
VAYU=$PWD/target/release/vayu
PORT=${PORT:-38092}
MCP_URL=http://127.0.0.1:$((PORT + 1))/mcp
INSPECTOR=${INSPECTOR:-2.17.0}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-mcp.XXXXXX")
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null && wait "$p" 2>/dev/null; done; }
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
pass() { echo "PASS: $*"; }

# Masking rules for the MCP server (passed with --config).
mkdir -p "$WORK/vayu"
cat > "$WORK/vayu/console.toml" <<'EOF'
[[mask]]
pattern = ''
field = "card"
topic = "orders"
EOF
chmod 600 "$WORK/vayu/console.toml"

"$VAYU" start --listen "127.0.0.1:$PORT" --advertised-host 127.0.0.1 --data-dir "$WORK/data" > "$WORK/broker.log" 2>&1 &
PIDS+=($!)
"$VAYU" mcp --http "127.0.0.1:$((PORT + 1))" -b "127.0.0.1:$PORT" --allow-writes --audit-log "$WORK/audit.log" \
  --config "$WORK/vayu/console.toml" > "$WORK/mcp.log" 2>&1 &
PIDS+=($!)
for p in $PORT $((PORT + 1)); do
  for _ in $(seq 100); do (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null && break; sleep 0.1; done
done
"$VAYU" start --mcp 2>&1 | grep -q "vayu mcp --http" || fail "vayu start --mcp not refused with a hint"

# One MCP call through the Inspector: mcp METHOD [tool [json-args]] -> the JSON result on stdout.
mcp() {
  local args=(--cli "$MCP_URL" --transport http --method "$1")
  [ $# -ge 2 ] && args+=(--tool-name "$2")
  [ $# -ge 3 ] && args+=(--tool-args-json "$3")
  docker run --rm --network host -v vayu-mcp-test-npm:/root/.npm node:22-slim npx -y "@modelcontextprotocol/inspector@$INSPECTOR" "${args[@]}" 2>>"$WORK/inspector.log"
}
# The tool's text result, parsed as JSON; exits non-zero when the call failed (isError).
call() { mcp tools/call "$@" | python3 -c '
import json, sys
r = json.load(sys.stdin)
t = r["content"][0]["text"]
print(t)
sys.exit(1 if r.get("isError") else 0)'; }
field() { python3 -c "import json,sys; v=json.load(sys.stdin); print(eval(sys.argv[1], {'v': v}))" "$1"; }

tools=$(mcp tools/list | python3 -c 'import json,sys; print(" ".join(sorted(t["name"] for t in json.load(sys.stdin)["tools"])))')
want="cluster_health consume create_topic delete_topic describe_group describe_topic diagnose_group list_groups list_topics produce reset_group_offsets search_messages"
[ "$tools" = "$want" ] || fail "tools/list: got '$tools'"
pass "tools/list: all 12 tools"

call create_topic '{"topic": "orders", "partitions": 3}' >/dev/null || fail "create_topic"
for i in $(seq 1 30); do
  printf '{"order": %d, "customer": {"id": %d}, "card": "4111-1111-1111-%04d"}\n' "$i" $((i % 3)) "$i"
done | "$VAYU" produce orders -b "127.0.0.1:$PORT" || fail "produce with the CLI"
call produce '{"topic": "orders", "key": "k", "value": "{\"order\": 31, \"customer\": {\"id\": 7}, \"card\": \"4111-0000-0000-0031\"}"}' >/dev/null ||
  fail "produce through MCP"
out=$(call consume '{"topic": "orders", "from_beginning": true, "max_records": 100}') || fail "consume: $out"
[ "$(echo "$out" | field 'v["count"]')" = 31 ] || fail "consume: expected 31 records: $out"
echo "$out" | grep -q 4111 && fail "consume: card number not masked"
echo "$out" | grep -q '••••' || fail "consume: no masked field"
pass "create_topic, produce, consume (31 records, card numbers masked)"

out=$(call search_messages '{"topic": "orders", "json_path": "customer.id", "equals": "1", "from_beginning": true}') || fail "search: $out"
[ "$(echo "$out" | field 'v["count"]')" = 10 ] || fail "search: expected 10 matches: $out"
[ "$(echo "$out" | field 'v["scanned"]')" = 31 ] || fail "search: expected 31 scanned: $out"
out=$(call search_messages '{"topic": "orders", "text": "4111"}') || fail "search text: $out"
[ "$(echo "$out" | field 'v["count"]')" = 0 ] || fail "search finds masked data: $out"
call search_messages '{"topic": "orders"}' >/dev/null && fail "search without a filter accepted"
pass "search_messages: by JSON field (10 of 31), masked text not findable, filter required"

out=$(call cluster_health) || fail "cluster_health: $out"
[ "$(echo "$out" | field 'v["status"]')" = healthy ] || fail "cluster_health: $out"
pass "cluster_health: healthy"

out=$(call reset_group_offsets '{"group": "billing", "to": "earliest", "topic": "orders"}') || fail "reset plan: $out"
[ "$(echo "$out" | field 'v["executed"]')" = False ] || fail "reset executed without dry_run=false: $out"
out=$(call describe_group '{"group": "billing"}')
echo "$out" | grep -q '"committed"' && fail "dry run committed offsets: $out"
out=$(call reset_group_offsets '{"group": "billing", "to": "earliest", "topic": "orders", "dry_run": false}') || fail "reset: $out"
[ "$(echo "$out" | field 'v["executed"]')" = True ] || fail "reset not executed: $out"
out=$(call diagnose_group '{"group": "billing", "sample_seconds": 0}') || fail "diagnose: $out"
[ "$(echo "$out" | field 'v["lag"]')" = 31 ] || fail "diagnose: expected lag 31: $out"
echo "$out" | field 'v["findings"][0]["severity"]' | grep -qx critical || fail "diagnose: not critical: $out"
echo "$out" | grep -q "No consumers are running" || fail "diagnose: $out"
pass "reset_group_offsets (dry run, then execute) and diagnose_group (lag 31, no consumers: critical)"

call delete_topic '{"topic": "orders", "confirm": "order"}' >/dev/null && fail "delete_topic with a wrong confirm"
call list_topics '{}' | grep -q '"orders"' || fail "orders gone after a refused delete"
call delete_topic '{"topic": "orders", "confirm": "orders"}' >/dev/null || fail "delete_topic"
pass "delete_topic: wrong confirm refused, right confirm deletes"

lines=$(wc -l < "$WORK/audit.log")
calls=$(grep -c '"tool"' "$WORK/audit.log")
[ "$lines" = 14 ] && [ "$lines" = "$calls" ] || fail "audit log: $lines lines, $calls entries"
python3 - "$WORK/audit.log" <<'PY' || fail "audit log entries"
import json, sys
es = [json.loads(l) for l in open(sys.argv[1])]
assert all(e["principal"] == "ANONYMOUS" and e["transport"] == "http" for e in es), "principal/transport"
assert any(e["tool"] == "delete_topic" and not e["ok"] and "confirm" in e["error"] for e in es), "refused delete"
assert all(e["ms"] >= 0 and e["ts_ms"] > 0 for e in es), "timing"
PY
# Record contents never appear (the search text "4111" does: arguments are logged by design).
grep -q -e 4111-0000-0000-0031 -e '"order": 31' "$WORK/audit.log" && fail "record data in the audit log"
[ "$(stat -c %a "$WORK/audit.log")" = 600 ] || fail "audit log is not mode 600"
pass "audit log: $lines entries, refusals included, no record data, mode 600"

# With SASL, each HTTP request's Basic login becomes that user's own cluster login, so ACLs apply
# per user: a SASL broker with ACLs where alice may read topic secret and bob may not.
SP=$((PORT + 3))
for u in admin alice bob; do
  VAYU_USER_PASSWORD=$u-pw "$VAYU" user add "$u" --data-dir "$WORK/sasl" &>/dev/null || fail "add user $u"
done
"$VAYU" start --listen "SASL_PLAINTEXT://127.0.0.1:$SP" --advertised-host 127.0.0.1 --data-dir "$WORK/sasl" \
  --authorizer --super-users User:admin > "$WORK/sasl-broker.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 100); do (exec 3<>"/dev/tcp/127.0.0.1/$SP") 2>/dev/null && break; sleep 0.1; done
admin() { VAYU_PASSWORD=admin-pw "$VAYU" "$@" -b "127.0.0.1:$SP" --sasl-mechanism SCRAM-SHA-512 --username admin; }
admin topic create secret >/dev/null || fail "create secret"
echo '{"pin": 1234}' | admin produce secret || fail "produce to secret"
admin acl add --allow-principal User:alice --operation Read --operation Describe --topic secret &>/dev/null ||
  fail "acl for alice"
VAYU_PASSWORD=admin-pw "$VAYU" mcp --http "127.0.0.1:$((PORT + 2))" -b "127.0.0.1:$SP" \
  --sasl-mechanism SCRAM-SHA-512 --username admin > "$WORK/mcp-auth.log" 2>&1 &
PIDS+=($!)
for _ in $(seq 100); do (exec 3<>"/dev/tcp/127.0.0.1/$((PORT + 2))") 2>/dev/null && break; sleep 0.1; done
# as USER:PASS TOOL ARGS -> "401", or the tool result: {"error": bool, "text": ...}
as() {
  python3 - "http://127.0.0.1:$((PORT + 2))/mcp" "$@" <<'PY'
import base64, json, sys, urllib.error, urllib.request
url, login, tool, args = sys.argv[1:]
hdr = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
if login:
    hdr["Authorization"] = "Basic " + base64.b64encode(login.encode()).decode()
def post(body):
    r = urllib.request.urlopen(urllib.request.Request(url, json.dumps(body).encode(), hdr))
    data = [l[5:] for l in r.read().decode().splitlines() if l.startswith("data:") and l[5:].strip()]
    return r, json.loads(data[-1]) if data else None
try:
    r, _ = post({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
        "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}})
except urllib.error.HTTPError as e:
    print(e.code); sys.exit()
hdr["Mcp-Session-Id"] = r.headers["Mcp-Session-Id"]
post({"jsonrpc": "2.0", "method": "notifications/initialized"})
_, res = post({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": tool, "arguments": json.loads(args)}})
res = res["result"]
print(json.dumps({"error": bool(res.get("isError")), "text": res["content"][0]["text"]}))
PY
}
read_secret='{"topic": "secret", "from_beginning": true}'
[ "$(as "" consume "$read_secret")" = 401 ] || fail "no login accepted"
[ "$(as bob:wrong consume "$read_secret")" = 401 ] || fail "wrong password accepted"
out=$(as alice:alice-pw consume "$read_secret")
echo "$out" | grep -q '"error": false' && echo "$out" | grep -q 1234 || fail "alice cannot read secret: $out"
out=$(as bob:bob-pw consume "$read_secret")
echo "$out" | grep -q '"error": true' || fail "bob read secret: $out"
echo "$out" | grep -q 1234 && fail "bob saw the record: $out"
pass "HTTP logins per user: none and wrong refused (401); ACLs let alice read secret and deny bob"
rm -rf "$WORK"
