#!/bin/bash
# SASL GSSAPI (Kerberos) end to end. An MIT KDC runs in Docker (realm VAYU.TEST); the broker is
# a host process built with --features gssapi, keytab kafka/localhost@VAYU.TEST, --authorizer
# with super user admin.
#   1. Kafka 4.x Java tools (JAAS keytab) as admin create a topic and give alice ACLs; alice
#      produces with the Java console producer and librdkafka (kcat), and reads both back.
#   2. ACLs use the short name: bob (bob@VAYU.TEST, User:bob) logs in but may not write.
#   3. Refused: a client keytab with an old key, and a broker keytab with an old key.
#   4. A 3-node cluster with GSSAPI client listeners: kcat produces through node 1, the Java
#      consumer reads through node 3.
#   tests/gssapi.sh        builds target/release/vayu --features gssapi first (SKIP_BUILD=1: don't)
# Env: DATA (default /var/tmp/vayu-gs, wiped), PORT (single node, 33992), PORT_BASE (cluster,
# 33092), KDC_PORT (33088). Needs Docker; the KDC/kcat image is built from debian:trixie-slim.
set -u
export DATA=${DATA:-/var/tmp/vayu-gs}
export PORT_BASE=${PORT_BASE:-33092}
source "$(dirname "$0")/lib-cluster.sh"
PORT=${PORT:-33992}
KDC_PORT=${KDC_PORT:-33088}
KAFKA_IMAGE=apache/kafka:4.3.1
KRB_IMAGE=vayumq-test-krb5
REALM=VAYU.TEST
NAME=vayumq-gs-$$
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-gssapi.XXXXXX")
chmod 755 "$WORK"
BPID=
cleanup() {
  [ -n "$BPID" ] && kill "$BPID" 2>/dev/null && wait "$BPID" 2>/dev/null
  nodes_kill_all
  docker ps -aq --filter "name=$NAME-" | xargs -r docker rm -f >/dev/null
}
trap cleanup EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
pass() { echo "PASS: $*"; }

[ -n "${SKIP_BUILD:-}" ] || (cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release --features gssapi) || exit 1
printf 'FROM debian:trixie-slim\nRUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends krb5-kdc krb5-admin-server krb5-user kcat libsasl2-modules-gssapi-mit && rm -rf /var/lib/apt/lists/*\n' |
  docker build -q -t "$KRB_IMAGE" - >/dev/null || fail "build $KRB_IMAGE"

# The broker, the KDC and both clients share this krb5.conf. No DNS: tickets are for kafka/localhost.
cat > "$WORK/krb5.conf" <<EOF
[libdefaults]
 default_realm = $REALM
 dns_lookup_kdc = false
 dns_lookup_realm = false
 dns_canonicalize_hostname = false
 rdns = false
 qualify_shortname = ""
 udp_preference_limit = 1
[realms]
 $REALM = {
  kdc = 127.0.0.1:$KDC_PORT
 }
[domain_realm]
 localhost = $REALM
EOF
mkdir -p "$WORK/kdc"
cat > "$WORK/kdc.conf" <<EOF
[kdcdefaults]
 kdc_ports = $KDC_PORT
 kdc_tcp_ports = $KDC_PORT
[realms]
 $REALM = {
  database_name = /work/kdc/principal
  key_stash_file = /work/kdc/stash
  acl_file = /work/kdc/kadm5.acl
 }
EOF
krb() { docker run --rm -u "$(id -u):$(id -g)" --network host -v "$WORK:/work" -e KRB5_CONFIG=/work/krb5.conf \
  -e KRB5_KDC_PROFILE=/work/kdc.conf "$KRB_IMAGE" "$@"; }
kadmin() { krb kadmin.local -p root/admin -q "$*" >/dev/null 2>&1 || fail "kadmin $*"; }
keytab() { kadmin "ktadd -k /work/$2.keytab $1" && chmod 644 "$WORK/$2.keytab"; } # principal file

krb kdb5_util create -s -r "$REALM" -P not-a-secret >/dev/null 2>&1 || fail "create KDC database"
for p in kafka/localhost admin alice bob carol; do kadmin "addprinc -randkey $p"; done
keytab kafka/localhost kafka-old # kvno 2, superseded by the next line
keytab kafka/localhost kafka
for u in admin alice bob carol; do keytab "$u" "$u"; done
cp "$WORK/carol.keytab" "$WORK/carol-old.keytab"
keytab carol carol # new key: carol-old.keytab is stale
docker run -d --name "$NAME-kdc" -u "$(id -u):$(id -g)" --network host -v "$WORK:/work" \
  -e KRB5_CONFIG=/work/krb5.conf -e KRB5_KDC_PROFILE=/work/kdc.conf "$KRB_IMAGE" krb5kdc -n >/dev/null ||
  fail "start KDC"
wait_port "127.0.0.1:$KDC_PORT" 50 || fail "KDC did not start"
echo "KDC up on 127.0.0.1:$KDC_PORT, work dir $WORK"

for u in admin alice bob carol; do
  cat > "$WORK/$u.properties" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=GSSAPI
sasl.kerberos.service.name=kafka
sasl.jaas.config=com.sun.security.auth.module.Krb5LoginModule required useKeyTab=true storeKey=true keyTab="/work/$u.keytab" principal="$u@$REALM";
EOF
done

GSSAPI_ARGS="--sasl-enabled-mechanisms GSSAPI --sasl-kerberos-principal kafka/localhost@$REALM \
  --authorizer --super-users User:admin"
export KRB5_CONFIG=$WORK/krb5.conf
broker_start() { # keytab
  mkdir -p "$DATA/single"
  # shellcheck disable=SC2086
  KRB5RCACHEDIR=$DATA "$VAYU" start --listen "SASL_PLAINTEXT://127.0.0.1:$PORT" --advertised-host localhost \
    --data-dir "$DATA/single" $GSSAPI_ARGS --sasl-kerberos-keytab "$WORK/$1.keytab" >> "$WORK/broker.log" 2>&1 &
  BPID=$!
  wait_port "127.0.0.1:$PORT" 50 || fail "broker did not start"
}
broker_stop() { kill "$BPID" && wait "$BPID" 2>/dev/null; BPID=; }

n=0
kafka() { # bootstrap user tool args...: a Kafka tool in a throwaway container
  local b=$1 u=$2 tool=$3
  shift 3
  n=$((n + 1))
  timeout -k 5 120 docker run --rm -i --network host --name "$NAME-$n" -v "$WORK:/work:ro" \
    -e KAFKA_OPTS=-Djava.security.krb5.conf=/work/krb5.conf "$KAFKA_IMAGE" \
    "/opt/kafka/bin/$tool" --bootstrap-server "$b" --command-config "/work/$u.properties" "$@"
}
kcat() { # bootstrap user args...: librdkafka (kcat) with the user's keytab
  local b=$1 u=$2
  shift 2
  n=$((n + 1))
  timeout -k 5 60 docker run --rm -i --network host --name "$NAME-$n" -v "$WORK:/work:ro" \
    -e KRB5_CONFIG=/work/krb5.conf -e KRB5CCNAME=/tmp/cc "$KRB_IMAGE" kcat -b "$b" \
    -X broker.address.family=v4 -X security.protocol=SASL_PLAINTEXT -X sasl.mechanisms=GSSAPI \
    -X sasl.kerberos.service.name=kafka \
    -X "sasl.kerberos.keytab=/work/$u.keytab" -X "sasl.kerberos.principal=$u@$REALM" "$@"
}
grant() { # bootstrap: alice may write and read topic gs
  kafka "$1" admin kafka-acls.sh --add --allow-principal User:alice --operation Write --operation Read \
    --operation Describe --topic gs >/dev/null || fail "kafka-acls --add topic"
  kafka "$1" admin kafka-acls.sh --add --allow-principal User:alice --operation Read --group '*' >/dev/null ||
    fail "kafka-acls --add group"
}

rm -rf "$DATA"
broker_start kafka
B=localhost:$PORT
kafka "$B" admin kafka-topics.sh --create --topic gs --partitions 1 >/dev/null || fail "admin: create topic"
grant "$B"
printf 'java-1\njava-2\n' | kafka "$B" alice kafka-console-producer.sh --topic gs >/dev/null 2>&1 ||
  fail "Java producer as alice"
printf 'rdkafka-1\nrdkafka-2\n' | kcat "$B" alice -P -t gs >/dev/null 2>&1 || fail "kcat producer as alice"
got=$(kafka "$B" alice kafka-console-consumer.sh --topic gs --from-beginning --max-messages 4 --timeout-ms 30000 2>/dev/null |
  sort | tr '\n' ' ')
[ "$got" = "java-1 java-2 rdkafka-1 rdkafka-2 " ] || fail "Java consumer as alice read: $got"
got=$(kcat "$B" alice -C -t gs -o beginning -e -q 2>/dev/null | sort | tr '\n' ' ')
[ "$got" = "java-1 java-2 rdkafka-1 rdkafka-2 " ] || fail "kcat consumer as alice read: $got"
pass "Java (JAAS keytab) and librdkafka log in with GSSAPI, produce and consume"

kcat "$B" bob -L -t gs >/dev/null 2>&1 || fail "bob cannot log in"
out=$(echo nope | kcat "$B" bob -P -t gs 2>&1) && fail "bob writes without an ACL: $out"
grep -q -i "authoriz" <<<"$out" || fail "bob's produce failed, but not on authorization: $out"
pass "ACLs use the short name: alice@$REALM is User:alice; User:bob logs in but may not write"

kcat "$B" carol-old -L >/dev/null 2>&1 && fail "a stale client keytab logs in"
kcat "$B" carol -L >/dev/null 2>&1 || fail "carol with the current keytab cannot log in"
broker_stop
broker_start kafka-old
kcat "$B" alice -L >/dev/null 2>&1 && fail "the broker with an old keytab accepts alice"
grep -q "GSSAPI authentication failed" "$WORK/broker.log" || fail "no GSSAPI failure in the broker log"
broker_stop
pass "refused: a client keytab with an old key, and a broker keytab with an old key"

export LISTEN_PROTO=SASL_PLAINTEXT START_ARGS="$GSSAPI_ARGS --sasl-kerberos-keytab $WORK/kafka.keytab"
export KRB5RCACHEDIR=$DATA
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
N1=localhost:$(client_port 1) N3=localhost:$(client_port 3)
for _ in $(seq 30); do
  kafka "$N1" admin kafka-topics.sh --create --topic gs --partitions 3 --replication-factor 3 >/dev/null 2>&1 && break
  sleep 1
done
grant "$N1"
seq 1 30 | sed 's/^/m/' | kcat "$N1" alice -P -t gs >/dev/null 2>&1 || fail "kcat produce through node 1"
got=$(kafka "$N3" alice kafka-console-consumer.sh --topic gs --from-beginning --max-messages 30 --timeout-ms 30000 \
  2>/dev/null | wc -l)
[ "$got" = 30 ] || fail "Java consumer through node 3 read $got of 30"
pass "3-node cluster: GSSAPI on every client listener, 30 records in through node 1 and out through node 3"
nodes_kill_all
rm -rf "$DATA"
echo "ALL PASS"
