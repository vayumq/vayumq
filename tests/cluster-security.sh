#!/bin/bash
# 3-node security test: users (SCRAM) and ACLs are the same on every node, whichever node a change
# goes through, and survive restarts without stale copies coming back.
#   1. Before the cluster first starts, node 1 has user admin and node 3 user stale, created
#      offline (`vayu user add --data-dir`). Each node merges its files once: both work everywhere.
#   2. alice, created through node 2, logs in on nodes 1 and 3.
#   3. An ACL added through node 3 lets alice write through node 1; removed through node 2, it stops.
#   4. stale, deleted through node 1, stays deleted after node 3 (which brought it) restarts.
#   tests/cluster-security.sh          builds target/release/vayu first
# Env: DATA (default /var/tmp/vayu-repl-sec, wiped).
set -u
export DATA=${DATA:-/var/tmp/vayu-repl-sec}
source "$(dirname "$0")/lib-cluster.sh"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-cluster-sec.XXXXXX")
trap 'nodes_kill_all' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
pass() { echo "PASS: $*"; }
export LISTEN_PROTO=SASL_PLAINTEXT START_ARGS="--authorizer --super-users User:admin"

as() { # user password command...: run a vayu client command as that user
  local u=$1 p=$2; shift 2
  VAYU_SASL_MECHANISM=SCRAM-SHA-512 VAYU_USERNAME=$u VAYU_PASSWORD=$p "$VAYU" "$@"
}
node() { echo "localhost:$(client_port "$1")"; }
# Retries for up to 10 s: a change is acknowledged once committed, other nodes apply it a moment later.
eventually() { for _ in $(seq 50); do "$@" >/dev/null 2>&1 && return 0; sleep 0.2; done; return 1; }
never() { for _ in $(seq 15); do "$@" >/dev/null 2>&1 && return 1; sleep 0.2; done; return 0; }
login() { as "$1" "$2" topic list -b "$(node "$3")"; }
write() { echo "m" | as alice alice-pw produce sec -b "$(node "$1")"; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
VAYU_USER_PASSWORD=admin-pw "$VAYU" user add admin --data-dir "$DATA/n1" >/dev/null || fail "offline add admin"
VAYU_USER_PASSWORD=stale-pw "$VAYU" user add stale --data-dir "$DATA/n3" >/dev/null || fail "offline add stale"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "$(node "$i")" 100 || fail "node $i did not start"; done
echo "3 nodes up (pids ${PID[1]} ${PID[2]} ${PID[3]}), work dir $WORK"

for i in $NODES; do
  eventually login admin admin-pw "$i" || fail "admin (from node 1's file) cannot log in on node $i"
  eventually login stale stale-pw "$i" || fail "stale (from node 3's file) cannot log in on node $i"
done
pass "pre-cluster users of nodes 1 and 3 merged: both log in on all 3 nodes"

VAYU_USER_PASSWORD=alice-pw as admin admin-pw user add alice -b "$(node 2)" >/dev/null || fail "add alice via node 2"
for i in 1 3; do eventually login alice alice-pw "$i" || fail "alice cannot log in on node $i"; done
never login alice wrong-pw 1 || fail "alice logs in with a wrong password"
pass "user added through node 2 logs in on nodes 1 and 3 (and not with a wrong password)"

eventually as admin admin-pw topic create sec --partitions 3 --replication-factor 3 -b "$(node 1)" || fail "create topic"
never write 1 || fail "alice writes without an ACL"
as admin admin-pw acl add --allow-principal User:alice --operation Write --topic sec -b "$(node 3)" >/dev/null ||
  fail "add ACL via node 3"
eventually write 1 || fail "alice cannot write through node 1 after the ACL was added through node 3"
as admin admin-pw acl remove --allow-principal User:alice --operation Write --topic sec -b "$(node 2)" >/dev/null ||
  fail "remove ACL via node 2"
for _ in $(seq 50); do write 1 >/dev/null 2>&1 || break; sleep 0.2; done
never write 1 || fail "alice still writes after the ACL was removed through node 2"
pass "ACL added through node 3 is enforced via node 1; removed through node 2, writes stop"

as admin admin-pw user delete stale -b "$(node 1)" >/dev/null || fail "delete stale via node 1"
for i in $NODES; do never login stale stale-pw "$i" || fail "stale still logs in on node $i"; done
node_kill 3
node_start 3
wait_port "$(node 3)" 100 || fail "node 3 did not restart"
eventually login admin admin-pw 3 || fail "admin cannot log in on restarted node 3"
for i in $NODES; do never login stale stale-pw "$i" || fail "stale came back on node $i after node 3 restarted"; done
grep -q '"stale"' "$DATA/n3/users.json" && fail "node 3's users.json still has stale"
grep -q '"alice"' "$DATA/n3/users.json" || fail "node 3's users.json does not mirror the cluster"
pass "deleted user stays deleted after the node that brought it restarts; its file mirrors the cluster"
echo "ALL PASS"
