#!/bin/bash
# Delegation tokens (KIP-48) on a 3-node SASL/SCRAM cluster with --authorizer, driven by Apache
# Kafka's own tools (apache/kafka:4.3.1):
#   1. alice creates a token through node 1 (kafka-delegation-tokens.sh); node 3 describes it,
#   2. a producer logs in with the token (tokenauth=true) through node 2 and writes as alice; a
#      token-authenticated client may not create tokens,
#   3. bob does not see alice's token until he has DESCRIBE_TOKENS on User:alice,
#   4. renewed through node 2, expired through node 3: the token no longer logs in,
#   5. a token with a 3 s max lifetime is removed by the controller's expiry check.
#   PORT_BASE=39092 DATA=/var/tmp/vayu-tokens tests/delegation-tokens.sh
set -u
export DATA=${DATA:-/var/tmp/vayu-tokens}
source "$(dirname "$0")/lib-cluster.sh"
KAFKA_IMAGE=apache/kafka:4.3.1
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-tokens.XXXXXX")
chmod 777 "$WORK"
trap 'nodes_kill_all' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
pass() { echo "PASS: $*"; }
export LISTEN_PROTO=SASL_PLAINTEXT START_ARGS="--authorizer --super-users User:admin --delegation-token-expiry-check-interval-ms 1000"
export VAYUMQ_DELEGATION_TOKEN_SECRET_KEY=secret-$$-$RANDOM

kafka() { # tool args...
  local tool=$1
  shift
  timeout -k 5 120 docker run --rm --network host -v "$WORK:/work" "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" "$@"
}
node() { echo "localhost:$(client_port "$1")"; }
props() { # file username password [extra jaas options]
  cat > "$WORK/$1.properties" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$2" password="$3"${4:-};
EOF
}
tokens() { # user node args...: kafka-delegation-tokens.sh as that user through that node
  kafka kafka-delegation-tokens.sh --bootstrap-server "$(node "$2")" --command-config "/work/$1.properties" "${@:3}" 2>&1
}
# Alice's tokens. Without --owner-principal the tool sends an empty owner list, which Kafka
# answers with no tokens (KafkaApis.handleDescribeTokensRequest ownersListEmpty); so do we.
describe() { tokens "$1" "$2" --describe --owner-principal User:alice; }
eventually() { for _ in $(seq 50); do "$@" >/dev/null 2>&1 && return 0; sleep 0.2; done; return 1; }
produce() { # properties node: one record to tok, the producer's JSON events
  kafka kafka-verifiable-producer.sh --bootstrap-server "$(node "$2")" --command-config "/work/$1.properties" \
    --topic tok --max-messages 1 2>&1
}

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
for u in admin alice bob; do
  props "$u" "$u" "$u-pw"
  VAYU_USER_PASSWORD=$u-pw "$VAYU" user add "$u" --data-dir "$DATA/n1" >/dev/null || fail "add user $u"
done
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "$(node "$i")" 100 || fail "node $i did not start"; done
echo "3 nodes up, work dir $WORK"
for _ in $(seq 60); do
  kafka kafka-topics.sh --bootstrap-server "$(node 1)" --command-config /work/admin.properties --create --topic tok \
    --partitions 1 --replication-factor 3 >/dev/null 2>&1 && break
  sleep 1
done
kafka kafka-acls.sh --bootstrap-server "$(node 1)" --command-config /work/admin.properties --add \
  --allow-principal User:alice --producer --topic tok >/dev/null || fail "ACL for alice"

# 1. Create through node 1, describe through node 3.
out=$(tokens alice 1 --create --max-life-time-period -1 --renewer-principal User:bob)
read -r ID HMAC < <(echo "$out" | awk 'f && NF { print $1, $2; exit } /^TOKENID/ { f = 1 }')
[ -n "${HMAC:-}" ] || fail "create: $out"
check() { describe alice 3 | grep -q "$ID"; }
eventually check || fail "node 3 does not describe $ID: $(describe alice 3)"
describe alice 3 | grep -q "Total number of tokens : 1" || fail "describe"
tokens alice 3 --describe | grep -q "Total number of tokens : 0" || fail "an empty owner list matched tokens"
pass "alice's token $ID, created through node 1, is described by node 3"

# 2. Log in with the token.
props token "$ID" "$HMAC" ' tokenauth="true"'
echo "max.block.ms=10000" >> "$WORK/token.properties"
out=$(produce token 2)
echo "$out" | grep -q '"acked":1' || fail "producer with the token: $out"
out=$(tokens token 1 --create --max-life-time-period -1)
echo "$out" | grep -qi "not allowed" || fail "a token-authenticated client created a token: $out"
pass "a producer logged in with the token writes as alice; with a token no new token can be created"

# 3. Describe needs owner, renewer or DESCRIBE_TOKENS. bob is a renewer: a token without him.
out=$(tokens alice 1 --create --max-life-time-period -1)
read -r ID2 _ < <(echo "$out" | awk 'f && NF { print $1, $2; exit } /^TOKENID/ { f = 1 }')
describe bob 2 | grep -q "$ID2" && fail "bob sees alice's token without DESCRIBE_TOKENS"
describe bob 2 | grep -q "$ID" || fail "bob, a renewer, does not see $ID"
kafka kafka-acls.sh --bootstrap-server "$(node 1)" --command-config /work/admin.properties --add \
  --allow-principal User:bob --operation DescribeTokens --user-principal User:alice >/dev/null || fail "DescribeTokens ACL"
check2() { describe bob 2 | grep -q "$ID2"; }
eventually check2 || fail "bob does not see $ID2 with DESCRIBE_TOKENS on User:alice"
pass "bob sees alice's tokens only as a renewer or with DESCRIBE_TOKENS on User:alice"

# 4. Renew through node 2 (as the renewer bob), expire through node 3.
tokens bob 2 --renew --hmac "$HMAC" --renew-time-period 60000 | grep -q "Completed renew operation" || fail "renew"
tokens alice 3 --expire --hmac "$HMAC" --expiry-time-period -1 | grep -q "Completed expire operation" || fail "expire"
gone() { ! describe alice 1 | grep -q "$ID"; }
eventually gone || fail "node 1 still has $ID"
out=$(produce token 2)
echo "$out" | grep -q '"acked":1' && fail "the expired token still logs in"
pass "renewed through node 2, expired through node 3; the token no longer logs in"

# 5. The controller removes a token past its max lifetime (check interval 1 s).
out=$(tokens alice 1 --create --max-life-time-period 3000)
read -r ID3 _ < <(echo "$out" | awk 'f && NF { print $1, $2; exit } /^TOKENID/ { f = 1 }')
[ -n "${ID3:-}" ] || fail "create: $out"
sleep 5
for i in $NODES; do describe alice "$i" | grep -q "$ID3" && fail "node $i still has $ID3 after its max lifetime"; done
pass "a token past its max lifetime is removed by the controller on every node"
grep -qi panic "$WORK"/n*.log && fail "a node log has a panic"
nodes_kill_all
rm -rf "$DATA" "$WORK"
echo "ALL PASS"
