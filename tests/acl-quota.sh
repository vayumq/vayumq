#!/bin/bash
# ACLs and connection quotas, driven by Apache Kafka's own tools (apache/kafka:4.3.1), on one
# SASL/SCRAM node with --authorizer, listening on a non-loopback host address so the CIDR checks
# have something to tell apart:
#   1. kafka-acls.sh (as super user admin) lets alice produce to topics prefixed acl- from
#      127.0.0.0/8 only: kafka-verifiable-producer as alice from $HOST_IP is refused.
#   2. A second ALLOW from $HOST_IP/24 (CIDR host, KIP-1276) lets her produce to acl-ok; a literal
#      DENY Write on acl-secret still refuses that topic (DENY beats the prefix ALLOW). The
#      producer's ack and a consumer show the record in acl-ok and nothing in acl-secret.
#   3. kafka-acls.sh --list shows the bindings with their hosts; --remove takes alice's away.
#   4. --max-connections-per-ip 6: a 7th connection from the same address is closed at once.
#   5. kafka-configs.sh --entity-type ips sets connection_creation_rate=2 for $HOST_IP: of a burst
#      of 6 connections the first are served, the rest are held and closed; describe shows the
#      quota, delete removes it.
#   PORT=29492 tests/acl-quota.sh      Env: HOST_IP (default: the first of hostname -I), VAYU_BIN
#   (default target/release/vayu; built when missing).
set -u
ROOT=$(cd "$(dirname "$0")/.." && pwd)
KAFKA_IMAGE=apache/kafka:4.3.1
PORT=${PORT:-29492}
# The host's primary address: a container on the host network that connects to docker0's address
# can reach the broker from this one instead, so the ACL hosts would not match.
HOST_IP=${HOST_IP:-$(hostname -I | awk '{ print $1 }')}
B=$HOST_IP:$PORT
VAYU=${VAYU_BIN:-$ROOT/target/release/vayu}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-acl-quota.XXXXXX")
chmod 777 "$WORK"
DATA=$WORK/data
PID=
cleanup() {
  [ -n "$PID" ] && kill "$PID" 2>/dev/null && wait "$PID" 2>/dev/null
  docker ps -aq --filter "name=vayumq-aclq-$$" | xargs -r docker rm -f >/dev/null
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
pass() { echo "PASS: $*"; }

[ -x "$VAYU" ] || (cd "$ROOT" && cargo build -q --release) || exit 1
for u in admin alice; do
  cat > "$WORK/$u.properties" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$u" password="$u-pw";
EOF
  VAYU_USER_PASSWORD=$u-pw "$VAYU" user add "$u" --data-dir "$DATA" >/dev/null || fail "add user $u"
done
"$VAYU" start --listen "SASL_PLAINTEXT://$B" --advertised-host "$HOST_IP" --data-dir "$DATA" \
  --authorizer --super-users User:admin --max-connections-per-ip 6 > "$WORK/broker.log" 2>&1 &
PID=$!
for _ in $(seq 50); do (exec 3<>"/dev/tcp/$HOST_IP/$PORT") 2>/dev/null && break; sleep 0.2; done
echo "broker pid $PID on $B, work dir $WORK"

n=0
kafka() { # tool args...: one of Kafka's tools in a throwaway container, sharing the host network
  local tool=$1
  shift
  n=$((n + 1))
  timeout -k 5 120 docker run --rm --network host --name "vayumq-aclq-$$-$n" -v "$WORK:/work" "$KAFKA_IMAGE" \
    "/opt/kafka/bin/$tool" "$@"
}
admin() { kafka "$1" --bootstrap-server "$B" --command-config /work/admin.properties "${@:2}"; }
acls() { admin kafka-acls.sh "$@"; }
produce() { # user topic: one record; the producer's JSON events ("acked":1, or the send error)
  kafka kafka-verifiable-producer.sh --bootstrap-server "$B" --command-config "/work/$1.properties" \
    --topic "$2" --max-messages 1 2>&1
}
records() { # topic: how many records it holds, read as admin
  kafka kafka-console-consumer.sh --bootstrap-server "$B" --command-config /work/admin.properties --topic "$1" \
    --from-beginning --timeout-ms 8000 2>/dev/null | wc -l
}

for t in acl-ok acl-secret; do
  admin kafka-topics.sh --create --topic "$t" --partitions 1 >/dev/null || fail "create $t"
done

# 1. Allowed from loopback only; alice comes from $HOST_IP.
acls --add --allow-principal User:alice --allow-host 127.0.0.0/8 --producer --topic acl- \
  --resource-pattern-type prefixed >/dev/null || fail "kafka-acls --add (127.0.0.0/8)"
out=$(produce alice acl-ok)
echo "$out" | grep -q TopicAuthorizationException || fail "alice produced from $HOST_IP with an ACL for 127.0.0.0/8: $out"
pass "an ALLOW for 127.0.0.0/8 does not cover a client at $HOST_IP"

# 2. CIDR ALLOW for her network, literal DENY on one topic.
NET=${HOST_IP%.*}.0/24
acls --add --allow-principal User:alice --allow-host "$NET" --producer --topic acl- \
  --resource-pattern-type prefixed >/dev/null || fail "kafka-acls --add ($NET)"
acls --add --deny-principal User:alice --operation Write --topic acl-secret >/dev/null || fail "kafka-acls --add deny"
out=$(produce alice acl-ok)
echo "$out" | grep -q '"acked":1' || fail "alice refused on acl-ok: $out"
[ "$(records acl-ok)" = 1 ] || fail "acl-ok does not hold alice's one record"
out=$(produce alice acl-secret)
echo "$out" | grep -q TopicAuthorizationException || fail "alice wrote acl-secret despite the DENY: $out"
[ "$(records acl-secret)" = 0 ] || fail "a record reached acl-secret"
pass "ALLOW from $NET lets alice produce to acl-ok; the DENY on acl-secret wins over the prefix ALLOW"

# 3. List and remove.
list=$(acls --list --topic acl- --resource-pattern-type prefixed)
for h in 127.0.0.0/8 "$NET"; do
  echo "$list" | grep -q "principal=User:alice, host=$h, operation=WRITE, permissionType=ALLOW" || fail "list: no $h: $list"
done
acls --list --topic acl-secret | grep -q "operation=WRITE, permissionType=DENY" || fail "list: no DENY"
acls --remove --force --allow-principal User:alice --allow-host "$NET" --producer --topic acl- \
  --resource-pattern-type prefixed >/dev/null || fail "kafka-acls --remove"
out=$(produce alice acl-ok)
echo "$out" | grep -q TopicAuthorizationException || fail "alice still produces after --remove: $out"
pass "kafka-acls.sh lists the CIDR bindings; after --remove alice is refused again"

# open_conns COUNT: open COUNT idle connections on fds 10..; held() then tells which are still open.
open_conns() {
  for i in $(seq "$1"); do eval "exec $((9 + i))<>/dev/tcp/$HOST_IP/$PORT" || return 1; done
}
held() { # COUNT: how many of the open fds have not been closed by the broker within 1.5 s
  local i open=0 pids=()
  for i in $(seq "$1"); do
    timeout 1.5 cat <&$((9 + i)) >/dev/null 2>&1 &
    pids+=($!)
  done
  for p in "${pids[@]}"; do
    wait "$p"
    [ $? -eq 124 ] && open=$((open + 1))
  done
  echo "$open"
}
close_conns() { for i in $(seq "$1"); do eval "exec $((9 + i))>&-"; done; }

# 4. Per-IP connection limit.
open_conns 7 || fail "could not connect"
h=$(held 7)
close_conns 7
[ "$h" = 6 ] || fail "$h of 7 connections stayed open with --max-connections-per-ip 6"
pass "--max-connections-per-ip 6: the 7th connection is closed at once"

# 5. connection_creation_rate for this address.
admin kafka-configs.sh --alter --entity-type ips --entity-name "$HOST_IP" --add-config connection_creation_rate=2 \
  >/dev/null || fail "kafka-configs --alter ips"
admin kafka-configs.sh --describe --entity-type ips --entity-name "$HOST_IP" | grep -q "connection_creation_rate=2" ||
  fail "describe ips: $(admin kafka-configs.sh --describe --entity-type ips --entity-name "$HOST_IP" 2>&1)"
sleep 1.2 # the describe used up the burst
open_conns 6 || fail "could not connect"
served=$(held 6)
close_conns 6
[ "$served" -ge 1 ] && [ "$served" -le 3 ] || fail "$served of 6 connections served under connection_creation_rate=2"
sleep 1.2
admin kafka-configs.sh --alter --entity-type ips --entity-name "$HOST_IP" --delete-config connection_creation_rate \
  >/dev/null || fail "kafka-configs --delete-config"
admin kafka-configs.sh --describe --entity-type ips --entity-name "$HOST_IP" | grep -q connection_creation_rate &&
  fail "the IP quota is still there"
open_conns 6 || fail "could not connect"
h=$(held 6)
close_conns 6
[ "$h" = 6 ] || fail "$h of 6 connections stayed open after the IP quota was deleted"
pass "connection_creation_rate=2 for $HOST_IP: $served of a burst of 6 served, the rest throttled and closed; deleted, all served"
grep -qi panic "$WORK/broker.log" && fail "broker log has a panic"
echo "ALL PASS"
