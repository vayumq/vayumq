#!/bin/bash
# 3-node test of the internal port with mutual TLS (--cluster-ssl-cert/key/ca, --authorizer):
#   1. The nodes form a cluster and replicate over TLS: an RF=3 topic gets a full ISR, all records
#      written are read back, and after a kill -9 and restart the node rejoins the ISR.
#   2. Refused, before any request is read: plain TCP; a certificate from another CA; a cluster-CA
#      certificate whose principal is neither a super user nor allowed ClusterAction.
#   tests/cluster-tls.sh          builds target/release/vayu first (needs openssl)
# Env: DATA (default /var/tmp/vayu-repl-tls, wiped).
set -u
export DATA=${DATA:-/var/tmp/vayu-repl-tls}
source "$(dirname "$0")/lib-cluster.sh"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-cluster-tls.XXXXXX")
trap 'nodes_kill_all' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
pass() { echo "PASS: $*"; }
eventually() { for _ in $(seq 75); do "$@" >/dev/null 2>&1 && return 0; sleep 0.2; done; return 1; }
node() { echo "localhost:$(client_port "$1")"; }

# Certificates: the cluster CA signs node-1..3 and "intruder"; another CA signs "rogue".
C=$WORK/certs
mkdir -p "$C"
ca() { openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 2 -subj "/CN=$1" \
  -keyout "$C/$1.key" -out "$C/$1.pem" 2>/dev/null; }
leaf() { # name ca
  openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "${3:-/CN=$1}" -keyout "$C/$1.key" -out "$C/$1.csr" 2>/dev/null
  printf 'subjectAltName=IP:127.0.0.1,DNS:localhost\nextendedKeyUsage=serverAuth,clientAuth\nbasicConstraints=CA:FALSE\n' > "$C/ext"
  openssl x509 -req -in "$C/$1.csr" -CA "$C/$2.pem" -CAkey "$C/$2.key" -CAcreateserial -days 2 -extfile "$C/ext" -out "$C/$1.pem" 2>/dev/null
}
ca cluster-ca && ca other-ca || fail "make CAs"
for n in node-1 node-2 node-3 intruder unmatched; do leaf "$n" cluster-ca || fail "cert $n"; done
leaf rogue other-ca || fail "cert rogue"

leaf alice cluster-ca /O=Acme/OU=eng/CN=alice || fail "cert alice"
ops_build || exit 1
rm -rf "$DATA"
SUPER="User:node-1;User:node-2;User:node-3"
LISTEN_PROTO=SSL
export VAYUMQ_SSL_PRINCIPAL_MAPPING_RULES='RULE:^CN=(.*?),OU=.*$/$1/L,RULE:^CN=(node-[123]|intruder)$/$1/'
export VAYU_CA=$C/cluster-ca.pem VAYU_CERT=$C/node-1.pem VAYU_KEY=$C/node-1.key
start_tls() {
  local i=$1
  START_ARGS="--authorizer --super-users $SUPER --ssl-cert $C/node-$i.pem --ssl-key $C/node-$i.key --ssl-ca $C/cluster-ca.pem --ssl-client-auth required --cluster-ssl-cert $C/node-$i.pem --cluster-ssl-key $C/node-$i.key --cluster-ssl-ca $C/cluster-ca.pem" node_start "$i"
}
for i in $NODES; do start_tls "$i"; done
for i in $NODES; do wait_port "$(node "$i")" 100 || fail "node $i did not start"; done
grep -q "node-to-node traffic is mutual TLS" "$WORK/n1.log" || fail "node 1 did not enable mutual TLS"
echo "3 nodes up over mutual TLS (pids ${PID[1]} ${PID[2]} ${PID[3]}), work dir $WORK"

full_isr() { "$VAYU" topic describe tls -b "$(node "$1")" | awk -F'\t' '/Partition:/ { n++; if ($6 !~ /Isr: [0-9]+,[0-9]+,[0-9]+$/) bad=1 } END { exit !(n == 3 && !bad) }'; }
eventually "$VAYU" topic create tls --partitions 3 --replication-factor 3 -b "$(node 1)" || fail "create RF=3 topic"
eventually full_isr 2 || { "$VAYU" topic describe tls -b "$(node 2)"; fail "ISR not full over TLS"; }
seq 1 3000 | "$VAYU" produce tls -b "$(node 1)" >/dev/null || fail "produce"
got=$("$VAYU" consume tls --from-beginning --max-messages 3000 -b "$(node 3)" 2>/dev/null | wc -l)
[ "$got" = 3000 ] || fail "read back $got of 3000 records"
pass "cluster forms over mutual TLS: RF=3 topic with a full ISR, 3000/3000 records read back"

as_client() {
  VAYU_CERT="$C/$1.pem" VAYU_KEY="$C/$1.key" "$VAYU" topic list -b "$(node 1)"
}
as_client alice | grep -qw tls && fail "alice saw tls without an ACL"
"$VAYU" acl add --allow-principal User:alice --operation Describe --topic tls -b "$(node 1)" || fail "alice ACL"
as_client alice | grep -qw tls || fail "mapped User:alice did not see tls"
# An authenticated client without ACLs gets an empty list. An unmapped one gets no Kafka response.
as_client intruder || fail "matched client could not connect"
if as_client unmatched; then fail "unmatched DN connected"; fi
pass "mapped User:alice uses its ACL and an unmapped certificate is refused"

node_kill 2
start_tls 2
wait_port "$(node 2)" 100 || fail "node 2 did not restart"
eventually full_isr 1 || { "$VAYU" topic describe tls -b "$(node 1)"; fail "node 2 did not rejoin the ISR over TLS"; }
pass "after kill -9 and restart, node 2 catches up and rejoins the ISR over TLS"

refused() { # what log-pattern: the attempt must be refused and logged by node 1
  eventually grep -q "$2" "$WORK/n1.log" || fail "$1 was not refused (no '$2' in node 1's log)"
}
# Plain TCP: a frame of a valid shape, then read; a TLS server answers with an alert or closes.
reply=$(exec 3<>/dev/tcp/127.0.0.1/$((PB + 101)); printf '\0\0\0\1\6' >&3; timeout 3 head -c 64 <&3 | od -An -c | tr -d ' \n')
case "$reply" in *'{'*|*'"'*) fail "plain TCP got a JSON reply: $reply" ;; esac
refused "plain TCP" "refused: received corrupt message"
pass "plain TCP to the internal port gets no reply"

probe() { timeout 5 openssl s_client -connect 127.0.0.1:$((PB + 101)) -servername localhost -CAfile "$C/cluster-ca.pem" \
  -cert "$C/$1.pem" -key "$C/$1.key" -quiet < <(printf '\0\0\0\1\6'; sleep 1) 2>/dev/null | od -An -c | tr -d ' \n'; }
[ -z "$(probe rogue)" ] || fail "a certificate from another CA got a reply"
refused "rogue" "refused: invalid peer certificate: UnknownIssuer"
pass "a certificate from another CA is refused in the TLS handshake"
[ -z "$(probe intruder)" ] || fail "intruder got a reply"
refused "intruder" "User:intruder may not act as a broker"
pass "a cluster-CA certificate whose principal may not act as a broker is refused"
echo "ALL PASS"
