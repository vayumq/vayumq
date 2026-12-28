#!/bin/bash
# Terraform (or OpenTofu) with the community Mongey/kafka provider against VayuMQ: every resource
# it has (kafka_topic, kafka_acl, kafka_quota, kafka_user_scram_credential) and both data sources,
#   1. on one node without SASL (--authorizer with User:ANONYMOUS a super user, so ACLs work),
#   2. on one SASL/SCRAM node, then a login as the user Terraform created,
#   3. on three nodes with replication factor 3.
# Each run: apply; plan shows no changes; a new retention.ms and more partitions; plan clean;
# state rm and import of the topic, the ACLs and the SCRAM credential; plan clean; on the cluster,
# replication factor 3 -> 2 and plan clean; destroy; then Apache Kafka's tools
# (apache/kafka:4.3.1) find no topic, ACL, quota or credential left.
#   tests/terraform.sh     Env: TOFU (default: tofu, else terraform, on PATH), PORT_BASE (default
#   26092), VAYU_BIN (default target/release/vayu), TF_PLUGIN_CACHE_DIR (optional, saves downloads).
set -u
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-terraform.XXXXXX")
export DATA=$WORK/cluster PORT_BASE=${PORT_BASE:-26092}
source "$(dirname "$0")/lib-cluster.sh"
VAYU=${VAYU_BIN:-$VAYU}
TOFU=${TOFU:-$(command -v tofu || command -v terraform)}
KAFKA_IMAGE=apache/kafka:4.3.1
SINGLE=
trap '[ -n "$SINGLE" ] && kill "$SINGLE" 2>/dev/null; nodes_kill_all' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
pass() { echo "PASS: $*"; }
[ -x "$TOFU" ] || fail "no tofu or terraform binary (set TOFU)"
[ -x "$VAYU" ] || fail "no broker at $VAYU (cargo build --release, or set VAYU_BIN)"

cat > "$WORK/main.tf" <<'EOF'
terraform {
  required_providers {
    kafka = {
      source  = "Mongey/kafka"
      version = "~> 0.13"
    }
  }
}

variable "bootstrap" {}
variable "rf" { default = 1 }
variable "partitions" { default = 3 }
variable "retention_ms" { default = "3600000" }

# SASL from KAFKA_SASL_USERNAME, KAFKA_SASL_PASSWORD and KAFKA_SASL_MECHANISM when set.
provider "kafka" {
  bootstrap_servers = [var.bootstrap]
  tls_enabled       = false
}

resource "kafka_topic" "orders" {
  name               = "tf-orders"
  partitions         = var.partitions
  replication_factor = var.rf
  config = {
    "retention.ms"   = var.retention_ms
    "cleanup.policy" = "delete"
  }
}

resource "kafka_acl" "orders_read" {
  resource_name       = kafka_topic.orders.name
  resource_type       = "Topic"
  acl_principal       = "User:alice"
  acl_host            = "*"
  acl_operation       = "Read"
  acl_permission_type = "Allow"
}

resource "kafka_acl" "groups" {
  resource_name                = "tf-"
  resource_type                = "Group"
  resource_pattern_type_filter = "Prefixed"
  acl_principal                = "User:alice"
  acl_host                     = "*"
  acl_operation                = "Read"
  acl_permission_type          = "Allow"
}

resource "kafka_quota" "user" {
  entity_name = "alice"
  entity_type = "user"
  config = {
    "producer_byte_rate" = "1048576"
    "consumer_byte_rate" = "2097152"
  }
}

resource "kafka_quota" "client" {
  entity_name = "tf-client"
  entity_type = "client-id"
  config = {
    "request_percentage" = "50"
  }
}

resource "kafka_quota" "ip" {
  entity_name = "10.9.9.9"
  entity_type = "ip"
  config = {
    "connection_creation_rate" = "20"
  }
}

resource "kafka_user_scram_credential" "alice" {
  username        = "alice"
  scram_mechanism = "SCRAM-SHA-512"
  password        = "alice-pw"
}

data "kafka_topic" "orders" {
  name = kafka_topic.orders.name
}

data "kafka_topics" "all" {
  depends_on = [kafka_topic.orders]
}

output "partitions" { value = data.kafka_topic.orders.partitions }
# Sorted: Metadata order varies. Only ours: a new cluster adds its internal topics later.
output "topics" { value = sort([for t in data.kafka_topics.all.list : t.topic_name if startswith(t.topic_name, "tf-")]) }
EOF

tf() { # dir command args...: tofu in dir, output kept in $WORK/tf.log
  local dir=$1
  shift
  echo "+ tofu $*" >> "$WORK/tf.log"
  (cd "$dir" && TF_INPUT=0 "$TOFU" "$@" -no-color) >> "$WORK/tf.log" 2>&1
}
clean_plan() { # dir vars...: plan -detailed-exitcode is 0 (2 = changes, 1 = error)
  local dir=$1
  shift
  tf "$dir" plan -detailed-exitcode "$@"
  local code=$?
  [ $code = 0 ] || fail "$name: plan after $STEP: exit $code (2 = drift), see $WORK/tf.log"
}

kafka() { # bootstrap tool args...: one of Kafka's tools as admin; SASL when $PROPS is set
  local b=$1 tool=$2
  shift 2
  timeout -k 5 120 docker run -i --rm --network host -v "$WORK:/work" "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" \
    --bootstrap-server "$b" ${PROPS:+--command-config /work/admin.properties} "$@" 2>/dev/null
}
leftovers() { # bootstrap: anything Terraform created and did not destroy
  local b=$1
  kafka "$b" kafka-topics.sh --list | grep tf-
  kafka "$b" kafka-acls.sh --list | grep -i alice
  for e in users clients ips; do kafka "$b" kafka-configs.sh --describe --entity-type $e | grep -E 'alice|tf-client|10.9.9.9'; done
}

check() { # name bootstrap rf
  local name=$1 b=$2 rf=$3 dir=$WORK/$1
  local v=(-var "bootstrap=$b" -var "rf=$rf")
  mkdir -p "$dir" && cp "$WORK/main.tf" "$dir/"
  STEP=init tf "$dir" init || fail "$name: tofu init, see $WORK/tf.log"
  STEP=create
  tf "$dir" apply -auto-approve "${v[@]}" || fail "$name: apply, see $WORK/tf.log"
  clean_plan "$dir" "${v[@]}"
  v+=(-var partitions=6 -var retention_ms=7200000)
  STEP=update
  tf "$dir" apply -auto-approve "${v[@]}" || fail "$name: apply with changes, see $WORK/tf.log"
  clean_plan "$dir" "${v[@]}"
  [ "$(cd "$dir" && "$TOFU" output -raw partitions)" = 6 ] || fail "$name: tf-orders does not have 6 partitions"
  STEP=import
  for r in kafka_topic.orders kafka_acl.orders_read kafka_acl.groups kafka_user_scram_credential.alice; do
    tf "$dir" state rm "$r" || fail "$name: state rm $r"
  done
  tf "$dir" import "${v[@]}" kafka_topic.orders tf-orders &&
    tf "$dir" import "${v[@]}" kafka_acl.orders_read 'User:alice|*|Read|Allow|Topic|tf-orders|Literal' &&
    tf "$dir" import "${v[@]}" kafka_acl.groups 'User:alice|*|Read|Allow|Group|tf-|Prefixed' &&
    tf "$dir" import "${v[@]}" kafka_user_scram_credential.alice 'alice|SCRAM-SHA-512|alice-pw' ||
    fail "$name: import, see $WORK/tf.log"
  clean_plan "$dir" "${v[@]}"
  pass "$name: apply, update (partitions 3 -> 6, retention.ms) and import, each followed by a clean plan"
  [ -n "${EXTRA:-}" ] && $EXTRA # more checks, with $dir and $v of this run
  STEP=destroy
  tf "$dir" destroy -auto-approve "${v[@]}" || fail "$name: destroy, see $WORK/tf.log"
  left=$(leftovers "$b")
  [ -z "$left" ] || fail "$name: left after destroy: $left"
  pass "$name: destroy removed every topic, ACL, quota and SCRAM credential"
}

start_single() { # port data args...
  local port=$1 data=$2
  shift 2
  "$VAYU" start --listen "$port" --advertised-host localhost --data-dir "$data" "$@" >> "$WORK/single.log" 2>&1 &
  SINGLE=$!
  wait_port "localhost:${port##*:}" 100 || fail "broker on $port did not start, see $WORK/single.log"
}
stop_single() { kill "$SINGLE" && wait "$SINGLE" 2>/dev/null; SINGLE=; }

# 1. No SASL.
start_single "0.0.0.0:$PB" "$WORK/plain" --authorizer --super-users User:ANONYMOUS
check plain "localhost:$PB" 1
stop_single

# 2. SASL/SCRAM: Terraform as admin; alice, whose credential Terraform made, logs in.
P2=$((PB + 10))
VAYU_USER_PASSWORD=admin-pw "$VAYU" user add admin --data-dir "$WORK/scram" > /dev/null 2>&1 || fail "vayu user add admin"
start_single "SASL_PLAINTEXT://0.0.0.0:$P2" "$WORK/scram" --authorizer --super-users User:admin
cat > "$WORK/admin.properties" <<'EOF'
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="admin-pw";
EOF
alice_login() {
  local dir=$WORK/alice
  mkdir -p "$dir"
  sed '/^resource/,$d' "$WORK/main.tf" > "$dir/main.tf"
  echo 'data "kafka_topics" "all" {}' >> "$dir/main.tf"
  tf "$dir" init || fail "alice: init"
  # Alice may Read tf-orders but not DescribeConfigs, so the data source fails after login.
  KAFKA_SASL_USERNAME=alice KAFKA_SASL_PASSWORD=alice-pw tf "$dir" plan -var "bootstrap=localhost:$P2"
  tail -20 "$WORK/tf.log" | grep -q 'describe config for topic "tf-orders".*not authorized' ||
    fail "alice: no login with the SCRAM credential Terraform created, see $WORK/tf.log"
  KAFKA_SASL_USERNAME=alice KAFKA_SASL_PASSWORD=wrong tf "$dir" plan -var "bootstrap=localhost:$P2"
  tail -20 "$WORK/tf.log" | grep -q 'SASL Authentication failed' || fail "alice: a wrong password was not refused"
  pass "scram: alice logs in with the credential Terraform created (and sees tf-orders), a wrong password is refused"
}
KAFKA_SASL_USERNAME=admin KAFKA_SASL_PASSWORD=admin-pw KAFKA_SASL_MECHANISM=scram-sha512 PROPS=1 EXTRA=alice_login \
  check scram "localhost:$P2" 1
stop_single

# 3. Three nodes, replication factor 3.
START_ARGS="--authorizer --super-users User:ANONYMOUS"
for i in $NODES; do node_start "$i"; done
for i in $NODES; do wait_port "localhost:$(client_port "$i")" 100 || fail "node $i did not start"; done
cluster_extra() {
  # The cluster default survives the provider's AlterConfigs, which replaces every override.
  # Reported as a default (DEFAULT_CONFIG), so only --all shows it.
  min_isr() { kafka "localhost:$(client_port 2)" kafka-configs.sh --describe --all --entity-type topics --entity-name tf-orders | grep -o ' min.insync.replicas=[0-9]* .*DEFAULT_CONFIG'; }
  min_isr | grep -q 'min.insync.replicas=2 ' || fail "cluster: tf-orders lost min.insync.replicas=2 (DEFAULT_CONFIG) after apply"
  # Replication factor 3 -> 2, in place (AlterPartitionReassignments).
  STEP="replication factor 2"
  tf "$dir" apply -auto-approve "${v[@]}" -var rf=2 || fail "cluster: apply rf=2, see $WORK/tf.log"
  clean_plan "$dir" "${v[@]}" -var rf=2
  "$VAYU" topic describe tf-orders -b "localhost:$(client_port 2)" | grep -q 'ReplicationFactor: 2' ||
    fail "cluster: tf-orders is not at replication factor 2"
  pass "cluster: min.insync.replicas stays 2 after the update; replication factor 3 -> 2 in place"
  # 2 -> 1: the default follows to 1 and acks=all keeps working.
  STEP="replication factor 1"
  tf "$dir" apply -auto-approve "${v[@]}" -var rf=1 || fail "cluster: apply rf=1, see $WORK/tf.log"
  for _ in $(seq 50); do min_isr | grep -q 'min.insync.replicas=1 ' && break; sleep 0.2; done
  min_isr | grep -q 'min.insync.replicas=1 ' || fail "cluster: min.insync.replicas did not drop to 1 at replication factor 1"
  echo hi | kafka "localhost:$(client_port 2)" kafka-console-producer.sh --topic tf-orders --producer-property acks=all \
    --producer-property delivery.timeout.ms=20000 --producer-property request.timeout.ms=10000 ||
    fail "cluster: acks=all produce failed at replication factor 1"
  # The console producer can exit 0 after a failed send: check the record landed.
  kafka "localhost:$(client_port 2)" kafka-get-offsets.sh --topic tf-orders | awk -F: '{n += $3} END {exit !(n > 0)}' ||
    fail "cluster: the acks=all record is not in tf-orders at replication factor 1"
  pass "cluster: replication factor 2 -> 1: min.insync.replicas default 1, acks=all writes work"
}
EXTRA=cluster_extra check cluster "localhost:$(client_port 1)" 3
nodes_kill_all
echo "all Terraform checks passed"
rm -rf "$WORK"
