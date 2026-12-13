#!/bin/bash
# Apache Kafka's admin scripts against a 3-node VayuMQ cluster. Every tool runs from the
# apache/kafka image (`docker run --rm --network host`), and every step checks the exit code and
# the output. See compat/README.md for the scenarios and what is not supported.
#   compat/admin-scripts.sh                   build, start 3 nodes, run every scenario, clean up
#   compat/admin-scripts.sh --kafka           the same scenarios against 3 Apache Kafka 4.3.1 nodes
#   SCENARIOS="topics acls" compat/admin-scripts.sh    a subset (setup always runs)
# Env: PORT_BASE (default 24092: clients on 24192/24292/24392, below the ephemeral port range so
# no outgoing connection holds them), DATA (default /var/tmp/vayu-admin, wiped), VAYU_BIN (use
# this binary, no build), BUILD_LOCK (flock this file around the build).
set -u
C=$(cd "$(dirname "$0")" && pwd)
export PORT_BASE=${PORT_BASE:-24092} DATA=${DATA:-/var/tmp/vayu-admin}
source "$C/../tests/lib-cluster.sh"
VAYU=${VAYU_BIN:-$VAYU}
KAFKA_IMAGE=apache/kafka:4.3.1
ALL="topics topics-errors topics-assign configs-topic configs-broker quotas scram groups-classic groups-consumer
  groups-reset groups-delete acls reassign leader-election log-dirs get-offsets features quorum"
SCENARIOS=${SCENARIOS:-$ALL}
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-admin.XXXXXX")
chmod 777 "$WORK"
NAME=vayumq-admin-$$ # prefix of every container this run starts
B="--bootstrap-server $BOOTSTRAP"
KAFKA=
[ "${1:-}" = --kafka ] && KAFKA=1

cleanup() {
  local ids
  ids=$(docker ps -aq --filter "name=$NAME-")
  [ -n "$ids" ] && docker rm -f $ids > /dev/null
  nodes_kill_all
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# kafka <tool> args...: one Apache Kafka tool on the host network, $WORK mounted at /work.
N=0
kafka() {
  local tool=$1
  shift
  N=$((N + 1))
  timeout -k 10 180 docker run --rm -i --network host --name "$NAME-$N" -v "$WORK:/work" "$KAFKA_IMAGE" "/opt/kafka/bin/$tool" "$@"
}

# run <exit code> <tool> args...: runs the tool (stdin: /dev/null), output in $OUT; fails unless it
# exits with that code. has / hasnt: the last output matches / does not match an extended regex.
run() {
  local want=$1
  shift
  printf '\n$ %s\n' "$*" >> "$LOG"
  OUT=$(kafka "$@" < /dev/null 2>&1)
  local rc=$?
  echo "$OUT" >> "$LOG"
  [ "$rc" = "$want" ] && return 0
  WHY="$1 ${2:-} ${3:-} ${4:-}: exit $rc, expected $want: $(echo "$OUT" | grep -m2 -E 'Error|Exception|error:' | cut -c1-240 | tr '\n' ' ')"
  return 1
}
has() { echo "$OUT" | grep -qE -- "$1" && return 0; WHY="no /$1/ in: $(echo "$OUT" | head -c 600 | tr '\n' '|')"; return 1; }
hasnt() { echo "$OUT" | grep -qE -- "$1" || return 0; WHY="unexpected /$1/: $(echo "$OUT" | grep -m1 -E -- "$1")"; return 1; }
# sum <awk field> <regex>: sum of a column over the lines of $OUT matching the regex.
sum() { echo "$OUT" | awk -v re="$2" -v f="$1" '$0 ~ re { s += $f } END { print s + 0 }'; }
is() { [ "$1" = "$2" ] && return 0; WHY="$3: got '$1', expected '$2'"; return 1; }
# eventually <seconds> <regex> <tool> args...: run the tool (exit 0) until its output matches, for
# state that settles after a change (metadata propagation, a rebalance, a reassignment).
eventually() {
  local secs=$1 re=$2 t0=$SECONDS
  shift 2
  until run 0 "$@" && has "$re"; do [ $((SECONDS - t0)) -ge "$secs" ] && return 1; sleep 1; done
}
eventually_not() {
  local secs=$1 re=$2 t0=$SECONDS
  shift 2
  until run 0 "$@" && hasnt "$re"; do [ $((SECONDS - t0)) -ge "$secs" ] && return 1; sleep 1; done
}
# retry <seconds> <command...>: until it succeeds.
retry() { local t0=$SECONDS; until "${@:2}"; do [ $((SECONDS - t0)) -ge "$1" ] && return 1; sleep 1; done; }
# lag0 <group>: the group has read every record of adm-g.
lag0() { run 0 kafka-consumer-groups.sh $B --describe --group "$1" && is "$(sum 6 "^$1 +adm-g ")" 0 "lag of $1"; }

# produce <topic> <count> [extra console-producer args]: keyed records k-1=v-1 ... (acks=all).
produce() {
  local t=$1 n=$2
  shift 2
  seq 1 "$n" | sed 's/.*/k-&:v-&/' | kafka kafka-console-producer.sh $B --topic "$t" --command-property acks=all \
    --reader-property parse.key=true --reader-property key.separator=: "$@" > "$WORK/produce.log" 2>&1
}
# consume <topic> <group> <count> [extra console-consumer args]: read and commit as a group member.
consume() {
  local t=$1 g=$2 n=$3
  shift 3
  kafka kafka-console-consumer.sh $B --topic "$t" --group "$g" --from-beginning --max-messages "$n" \
    --timeout-ms 30000 "$@" < /dev/null 2> "$WORK/consume.log" | wc -l
}
create() { run 0 kafka-topics.sh $B --create --topic "$@" && has '^Created topic'; }
# A member that stays in group $2 (topic $1) until `docker stop $NAME-bg`; extra args follow.
member_start() {
  local t=$1 g=$2
  shift 2
  docker run -d --network host --name "$NAME-bg" "$KAFKA_IMAGE" /opt/kafka/bin/kafka-console-consumer.sh $B \
    --topic "$t" --group "$g" --command-property client.id=admin-bg "$@" > /dev/null
}
member_stop() { docker stop -t 20 "$NAME-bg" > /dev/null 2>&1; docker rm -f "$NAME-bg" > /dev/null 2>&1; }
iso() { date -u -d "@$(($1 / 1000))" +%Y-%m-%dT%H:%M:%S.$(printf %03d $(($1 % 1000))); } # ms -> reset-offsets datetime

start_vayu() {
  if [ -z "${VAYU_BIN:-}" ]; then
    (cd "$ROOT" && CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2} ${BUILD_LOCK:+flock "$BUILD_LOCK"} ~/.cargo/bin/cargo build -q --release) || exit 1
  fi
  rm -rf "$DATA"
  # ACLs need an authorizer (as in Kafka); the tools connect as User:ANONYMOUS, a super user here.
  # No automatic preferred-leader rebalancing: leader-election moves leaders itself.
  export START_ARGS="--authorizer --super-users User:ANONYMOUS --auto-leader-rebalance-enable false"
  for i in $NODES; do node_start "$i"; done
  for i in $NODES; do wait_port "localhost:$(client_port "$i")" 150 || { echo "node $i did not start" >&2; exit 1; }; done
  TARGET="VayuMQ ($VAYU, pids ${PID[*]})"
}

# Three combined broker+controller Kafka nodes on the same ports, as the baseline.
start_kafka() {
  local i voters=
  for i in $NODES; do voters+=${voters:+,}$i@localhost:$(internal_port "$i"); done
  for i in $NODES; do
    docker run -d --network host --name "$NAME-kafka-$i" -e KAFKA_NODE_ID="$i" -e CLUSTER_ID=vayumqAdminScripts1 \
      -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_CONTROLLER_QUORUM_VOTERS="$voters" \
      -e KAFKA_LISTENERS="PLAINTEXT://:$(client_port "$i"),CONTROLLER://:$(internal_port "$i")" \
      -e KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://localhost:$(client_port "$i")" \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
      -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
      -e KAFKA_SUPER_USERS=User:ANONYMOUS -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
      -e KAFKA_AUTO_LEADER_REBALANCE_ENABLE=false \
      -e KAFKA_LOG_DIRS=/var/lib/kafka/data -e KAFKA_HEAP_OPTS="-Xmx512m -Xms256m" \
      "$KAFKA_IMAGE" > /dev/null || exit 1
  done
  for i in $NODES; do wait_port "localhost:$(client_port "$i")" 300 || { echo "kafka $i did not start" >&2; exit 1; }; done
  TARGET="Apache Kafka ($KAFKA_IMAGE)"
}

# ---------------------------------------------------------------------------------------------
# Scenarios. Each returns non-zero with $WHY set at the first failed step.

s_topics() {
  create adm-a --partitions 3 --replication-factor 3 --config retention.ms=3600000 --config cleanup.policy=compact &&
  create adm-b --partitions 1 --replication-factor 2 &&
  create adm-del --partitions 2 --replication-factor 1 &&
  run 0 kafka-topics.sh $B --create --topic adm-a --partitions 3 --if-not-exists &&
  run 0 kafka-topics.sh $B --list && has '^adm-a$' && has '^adm-b$' && has '^__consumer_offsets$' &&
  run 0 kafka-topics.sh $B --list --exclude-internal && has '^adm-a$' && hasnt '^__consumer_offsets$' &&
  run 0 kafka-topics.sh $B --list --topic 'adm-[ab]' && has '^adm-a$' && hasnt '^adm-del$' &&
  run 0 kafka-topics.sh $B --describe --topic adm-a &&
  has '^Topic: adm-a	TopicId: [A-Za-z0-9_-]{22}	PartitionCount: 3	ReplicationFactor: 3	Configs: .*cleanup.policy=compact' &&
  has 'retention.ms=3600000' &&
  is "$(echo "$OUT" | grep -cE '^	Topic: adm-a	Partition: [0-2]	Leader: [1-3]	Replicas: [1-3],[1-3],[1-3]	Isr: [1-3],[1-3],[1-3]')" 3 "partition lines" &&
  run 0 kafka-topics.sh $B --describe --under-replicated-partitions && is "$OUT" "" "under-replicated" &&
  run 0 kafka-topics.sh $B --describe --unavailable-partitions && is "$OUT" "" "unavailable" &&
  run 0 kafka-topics.sh $B --describe --topics-with-overrides --topic 'adm-.*' && has 'Topic: adm-a' &&
  run 0 kafka-topics.sh $B --alter --topic adm-a --partitions 5 &&
  eventually 10 'PartitionCount: 5' kafka-topics.sh $B --describe --topic adm-a &&
  run 0 kafka-topics.sh $B --delete --topic adm-del &&
  eventually_not 10 '^adm-del$' kafka-topics.sh $B --list &&
  run 0 kafka-topics.sh $B --delete --topic adm-del --if-exists
}

s_topics_errors() {
  run 1 kafka-topics.sh $B --create --topic adm-a --partitions 1 && has "Topic 'adm-a' already exists" &&
  run 1 kafka-topics.sh $B --create --topic adm-rf4 --partitions 1 --replication-factor 4 &&
  has 'InvalidReplicationFactorException|replication factor' &&
  run 1 kafka-topics.sh $B --create --topic adm-badcfg --config retention.ms=abc &&
  has 'Invalid value abc for configuration retention.ms' &&
  run 1 kafka-topics.sh $B --create --topic adm-unknown --config no.such.config=1 && has 'no.such.config' &&
  run 1 kafka-topics.sh $B --create --topic 'bad name' && has 'InvalidTopicException|illegal' &&
  run 1 kafka-topics.sh $B --alter --topic adm-a --partitions 5 && has 'Topic already has 5 partition\(s\)' &&
  run 1 kafka-topics.sh $B --alter --topic adm-a --partitions 2 &&
  has 'The topic adm-a currently has 5 partition\(s\); 2 would not be an increase' &&
  run 1 kafka-topics.sh $B --describe --topic nope && has "Topic 'nope' does not exist as expected" &&
  run 1 kafka-topics.sh $B --delete --topic nope && has "Topic 'nope' does not exist as expected" &&
  run 1 kafka-topics.sh $B --alter --topic nope --partitions 2 && has "Topic 'nope' does not exist as expected"
}

s_topics_assign() {
  create adm-m --replica-assignment 2:3,3:1,1:2 &&
  eventually 10 'PartitionCount: 3	ReplicationFactor: 2' kafka-topics.sh $B --describe --topic adm-m &&
  has 'Partition: 0	Leader: 2	Replicas: 2,3	Isr: 2,3' && has 'Partition: 1	Leader: 3	Replicas: 3,1	Isr: 3,1' &&
  has 'Partition: 2	Leader: 1	Replicas: 1,2	Isr: 1,2' &&
  run 0 kafka-topics.sh $B --alter --topic adm-m --partitions 5 --replica-assignment 2:3,3:1,1:2,3:2,1:3 &&
  eventually 10 'PartitionCount: 5' kafka-topics.sh $B --describe --topic adm-m &&
  has 'Partition: 3	Leader: 3	Replicas: 3,2' && has 'Partition: 4	Leader: 1	Replicas: 1,3' &&
  run 1 kafka-topics.sh $B --create --topic adm-m9 --replica-assignment 1:9 &&
  has 'The manual partition assignment includes broker 9, but no such broker is registered' &&
  run 1 kafka-topics.sh $B --create --topic adm-mu --replica-assignment 1:2,3 &&
  has 'Partition 1 has different replication factor|not consistent with previous partitions' &&
  run 1 kafka-topics.sh $B --alter --topic adm-m --partitions 6 --replica-assignment 2:3,3:1,1:2,3:2,1:3,2:9 &&
  has 'includes broker 9, but no such broker is registered'
}

s_configs_topic() {
  local e="--entity-type topics --entity-name adm-b"
  run 0 kafka-configs.sh $B --alter $e --add-config retention.ms=7200000,max.message.bytes=2000000 &&
  has 'Completed updating config for topic adm-b.' &&
  eventually 10 '^Dynamic configs for topic adm-b are:' kafka-configs.sh $B --describe $e &&
  has '^  retention.ms=7200000 sensitive=false synonyms=\{DYNAMIC_TOPIC_CONFIG:retention.ms=7200000' &&
  has '^  max.message.bytes=2000000 ' &&
  run 0 kafka-configs.sh $B --alter $e --delete-config retention.ms &&
  eventually_not 10 'retention.ms' kafka-configs.sh $B --describe $e && has 'max.message.bytes=2000000' &&
  run 0 kafka-configs.sh $B --describe $e --all && has '^All configs for topic adm-b are:' &&
  has '^  segment.bytes=1073741824 sensitive=false' && has '^  cleanup.policy=delete ' &&
  has '^  max.message.bytes=2000000 sensitive=false synonyms=\{DYNAMIC_TOPIC_CONFIG' &&
  run 0 kafka-configs.sh $B --describe --entity-type topics && has '^Dynamic configs for topic adm-a are:' &&
  has 'cleanup.policy=compact' &&
  run 1 kafka-configs.sh $B --alter $e --add-config retention.ms=abc && has 'Invalid value abc for configuration retention.ms' &&
  run 1 kafka-configs.sh $B --alter $e --add-config no.such.config=1 && has 'no.such.config' &&
  run 1 kafka-configs.sh $B --alter --entity-type topics --entity-name nope --add-config retention.ms=1 &&
  has 'UnknownTopicOrPartitionException|does not host this topic'
}

s_configs_broker() {
  run 0 kafka-configs.sh $B --describe --entity-type brokers --entity-name 1 && has '^Dynamic configs for broker 1 are:' &&
  run 0 kafka-configs.sh $B --alter --entity-type brokers --entity-name 2 --add-config leader.replication.throttled.rate=1048576 &&
  has 'Completed updating config for broker 2.' &&
  eventually 10 '^  leader.replication.throttled.rate=1048576 sensitive=false synonyms=\{DYNAMIC_BROKER_CONFIG:leader.replication.throttled.rate=1048576\}' kafka-configs.sh $B --describe --entity-type brokers --entity-name 2 &&
  run 0 kafka-configs.sh $B --alter --entity-type brokers --entity-default --add-config follower.replication.throttled.rate=2097152 &&
  has 'Completed updating default config for brokers in the cluster.' &&
  eventually 10 '^Default configs for brokers in the cluster are:' kafka-configs.sh $B --describe --entity-type brokers --entity-default &&
  has '^  follower.replication.throttled.rate=2097152 sensitive=false synonyms=\{DYNAMIC_DEFAULT_BROKER_CONFIG' &&
  run 0 kafka-configs.sh $B --describe --entity-type brokers --entity-name 3 --all && has '^All configs for broker 3 are:' &&
  has '^  follower.replication.throttled.rate=2097152 sensitive=false synonyms=\{DYNAMIC_DEFAULT_BROKER_CONFIG' &&
  has '^  log.retention.hours=168 ' &&
  run 0 kafka-configs.sh $B --alter --entity-type brokers --entity-name 2 --delete-config leader.replication.throttled.rate &&
  run 0 kafka-configs.sh $B --alter --entity-type brokers --entity-default --delete-config follower.replication.throttled.rate &&
  eventually_not 10 'throttled.rate' kafka-configs.sh $B --describe --entity-type brokers --entity-name 2
}

s_quotas() {
  run 0 kafka-configs.sh $B --alter --entity-type clients --entity-name app1 --add-config producer_byte_rate=1024,consumer_byte_rate=2048 &&
  has 'Completed updating config for client app1.' &&
  run 0 kafka-configs.sh $B --alter --entity-type users --entity-name alice --entity-type clients --entity-name app2 \
    --add-config consumer_byte_rate=8192 &&
  run 0 kafka-configs.sh $B --alter --entity-type users --entity-default --add-config producer_byte_rate=4096 &&
  eventually 10 "^Quota configs for client-id 'app1' are (consumer_byte_rate=2048.0, producer_byte_rate=1024.0|producer_byte_rate=1024.0, consumer_byte_rate=2048.0)$" kafka-configs.sh $B --describe --entity-type clients --entity-name app1 &&
  run 0 kafka-configs.sh $B --describe --entity-type users --entity-name alice --entity-type clients --entity-name app2 &&
  has "^Quota configs for user-principal 'alice', client-id 'app2' are consumer_byte_rate=8192.0$" &&
  run 0 kafka-configs.sh $B --describe --entity-type users --entity-default && has "^Quota configs for the default user-principal are producer_byte_rate=4096.0$" &&
  run 0 kafka-configs.sh $B --describe --entity-type clients && has "client-id 'app1'" &&
  run 0 kafka-configs.sh $B --alter --entity-type clients --entity-name app1 --delete-config producer_byte_rate &&
  eventually 10 "^Quota configs for client-id 'app1' are consumer_byte_rate=2048.0$" kafka-configs.sh $B --describe --entity-type clients --entity-name app1 &&
  run 1 kafka-configs.sh $B --alter --entity-type clients --entity-name app1 --delete-config producer_byte_rate &&
  has 'Invalid config\(s\): producer_byte_rate' &&
  run 1 kafka-configs.sh $B --alter --entity-type clients --entity-name app1 --add-config no_such_quota=1 &&
  has 'no_such_quota' &&
  run 0 kafka-configs.sh $B --alter --entity-type clients --entity-name app1 --delete-config consumer_byte_rate &&
  run 0 kafka-configs.sh $B --alter --entity-type users --entity-name alice --entity-type clients --entity-name app2 \
    --delete-config consumer_byte_rate &&
  run 0 kafka-configs.sh $B --alter --entity-type users --entity-default --delete-config producer_byte_rate &&
  eventually_not 10 'byte_rate' kafka-configs.sh $B --describe --entity-type clients --entity-name app1
}

s_scram() {
  # One credential change per user and request (ScramControlManager), whatever the mechanism.
  run 1 kafka-configs.sh $B --alter --entity-type users --entity-name alice \
    --add-config 'SCRAM-SHA-256=[iterations=8192,password=alice-secret],SCRAM-SHA-512=[password=alice-secret]' &&
  has 'DuplicateResourceException: A user credential cannot be altered twice in the same request' &&
  run 0 kafka-configs.sh $B --alter --entity-type users --entity-name alice \
    --add-config 'SCRAM-SHA-256=[iterations=8192,password=alice-secret]' &&
  has 'Completed updating config for user alice.' &&
  run 0 kafka-configs.sh $B --alter --entity-type users --entity-name alice --add-config 'SCRAM-SHA-512=[password=alice-secret]' &&
  eventually 10 "^SCRAM credential configs for user-principal 'alice' are SCRAM-SHA-256=iterations=8192, SCRAM-SHA-512=iterations=4096$" kafka-configs.sh $B --describe --entity-type users --entity-name alice &&
  run 0 kafka-configs.sh $B --describe --entity-type users && has "user-principal 'alice'" &&
  run 0 kafka-configs.sh $B --alter --entity-type users --entity-name alice --delete-config SCRAM-SHA-512 &&
  eventually 10 "^SCRAM credential configs for user-principal 'alice' are SCRAM-SHA-256=iterations=8192$" kafka-configs.sh $B --describe --entity-type users --entity-name alice &&
  run 1 kafka-configs.sh $B --alter --entity-type users --entity-name bob --add-config 'SCRAM-SHA-256=[iterations=100,password=x]' &&
  has 'Iterations 100 is less than the minimum 4096 required for SCRAM-SHA-256' &&
  run 0 kafka-configs.sh $B --alter --entity-type users --entity-name alice --delete-config SCRAM-SHA-256 &&
  eventually_not 10 'SCRAM-SHA' kafka-configs.sh $B --describe --entity-type users --entity-name alice
}

# Committed offsets and lag of a group that has read every record of adm-g, then 30 more arrive.
s_groups_classic() {
  create adm-g --partitions 3 --replication-factor 3 && produce adm-g 300 &&
  is "$(consume adm-g gc 300)" 300 "records read by group gc" &&
  run 0 kafka-consumer-groups.sh $B --list && has '^gc$' &&
  run 0 kafka-consumer-groups.sh $B --list --state && has '^gc +Empty' &&
  run 0 kafka-consumer-groups.sh $B --list --type && has '^gc +Classic' &&
  run 0 kafka-consumer-groups.sh $B --list --state Stable && hasnt '^gc ' &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc && has "Consumer group 'gc' has no active members." &&
  is "$(sum 4 '^gc +adm-g ')" 300 "committed offsets of gc" && is "$(sum 6 '^gc +adm-g ')" 0 "lag of gc" &&
  produce adm-g 30 &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc && is "$(sum 6 '^gc +adm-g ')" 30 "lag after 30 more" &&
  is "$(sum 5 '^gc +adm-g ')" 330 "log end offsets" &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc --verbose && has 'LEADER-EPOCH' &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc --state && has '^gc +localhost:[0-9]+ +\([1-3]\) +- +Empty +0' &&
  member_start adm-g gc &&
  eventually 60 '^gc +[^ ]+ +/[0-9.]+ +admin-bg +3' kafka-consumer-groups.sh $B --describe --group gc --members &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc --members --verbose && has '^gc +admin-bg-[^ ]+ +/[0-9.]+ +admin-bg +3 +- +adm-g:0,1,2 +- +- *$' &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc --state && has '^gc +localhost:[0-9]+ +\([1-3]\) +range +Stable +1' &&
  eventually 30 '^gc +adm-g +0 .* admin-bg' kafka-consumer-groups.sh $B --describe --group gc && retry 30 lag0 gc &&
  run 0 kafka-consumer-groups.sh $B --describe --group nope && has 'Error: Executing consumer group command failed due to org.apache.kafka.common.errors.GroupIdNotFoundException: Group nope not found.'
}

s_groups_consumer() {
  is "$(consume adm-g gn 330 --command-property group.protocol=consumer)" 330 "records read by group gn" &&
  run 0 kafka-consumer-groups.sh $B --list --type && has '^gn +Consumer' &&
  run 0 kafka-consumer-groups.sh $B --describe --group gn && is "$(sum 4 '^gn +adm-g ')" 330 "committed offsets of gn" &&
  is "$(sum 6 '^gn +adm-g ')" 0 "lag of gn" &&
  run 0 kafka-consumer-groups.sh $B --describe --group gn --state && has '^gn +localhost:[0-9]+ +\([1-3]\) +uniform +Empty +0' &&
  member_stop && member_start adm-g gn --command-property group.protocol=consumer &&
  eventually 60 '^gn +[^ ]+ +/[0-9.]+ +admin-bg +3' kafka-consumer-groups.sh $B --describe --group gn --members &&
  run 0 kafka-consumer-groups.sh $B --describe --group gn --members --verbose &&
  has 'CURRENT-EPOCH +CURRENT-ASSIGNMENT +TARGET-EPOCH +TARGET-ASSIGNMENT' && has 'adm-g:0,1,2' &&
  run 0 kafka-consumer-groups.sh $B --describe --group gn --state && has '^gn +localhost:[0-9]+ +\([1-3]\) +uniform +Stable +1'
}

# Active groups refuse resets, offset deletes and deletion; inactive ones take them.
s_groups_reset() {
  local ms
  member_start adm-g gn --command-property group.protocol=consumer &&
  eventually 60 'admin-bg' kafka-consumer-groups.sh $B --describe --group gn --members &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gn --topic adm-g --to-earliest --execute &&
  has "Assignments can only be reset if the group 'gn' is inactive, but the current state is Stable" &&
  member_stop &&
  eventually 60 'Empty' kafka-consumer-groups.sh $B --describe --group gn --state &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --topic adm-g --to-earliest --dry-run &&
  has '^GROUP +TOPIC +PARTITION +NEW-OFFSET' && is "$(sum 4 '^gc +adm-g ')" 0 "dry-run to-earliest" &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc && is "$(sum 4 '^gc +adm-g ')" 330 "unchanged after dry-run" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --topic adm-g --to-earliest --execute &&
  is "$(sum 4 '^gc +adm-g ')" 0 "to-earliest" &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc && is "$(sum 4 '^gc +adm-g ')" 0 "committed after to-earliest" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --topic adm-g --to-latest --execute && is "$(sum 4 '^gc +adm-g ')" 330 "to-latest" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --topic adm-g --shift-by -10 --execute && is "$(sum 4 '^gc +adm-g ')" 300 "shift-by -10" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --topic adm-g:0,1 --to-offset 5 --execute &&
  is "$(echo "$OUT" | grep -cE '^gc +adm-g +[01] +5 *$')" 2 "to-offset 5 on partitions 0,1" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --all-topics --to-current --execute &&
  is "$(sum 4 '^gc +adm-g +[01] ')" 10 "to-current" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --topic adm-g --by-duration PT1H --execute &&
  is "$(sum 4 '^gc +adm-g ')" 0 "by-duration PT1H" &&
  printf 'adm-g,0,1\nadm-g,1,2\nadm-g,2,3\n' > "$WORK/offsets.csv" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --from-file /work/offsets.csv --execute &&
  is "$(sum 4 '^gc +adm-g ')" 6 "from-file" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gn --topic adm-g --to-earliest --execute &&
  is "$(sum 4 '^gn +adm-g ')" 0 "consumer-protocol group to-earliest" &&
  run 0 kafka-consumer-groups.sh $B --describe --group gn && is "$(sum 6 '^gn +adm-g ')" 330 "gn lag after reset" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gc --topic adm-g --to-offset 9999 --dry-run &&
  is "$(sum 4 '^gc +adm-g ')" 330 "to-offset past the end is clamped" &&
  # By time: three records 1 s apart, all in one batch (linger.ms); T falls between the first two.
  # The first waits for the producer's JVM, so each record is stamped when its line arrives.
  create adm-t --partitions 1 --replication-factor 3 &&
  { sleep 12; echo a:1; sleep 1; date +%s%3N > "$WORK/t"; sleep 1; echo b:2; sleep 1; echo c:3; } |
    kafka kafka-console-producer.sh $B --topic adm-t --reader-property parse.key=true --reader-property key.separator=: \
      --command-property linger.ms=6000 --command-property batch.size=1000000 > "$WORK/produce.log" 2>&1 &&
  ms=$(cat "$WORK/t") && is "$(consume adm-t gt 3)" 3 "records read by gt" &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gt --topic adm-t --to-datetime "$(iso "$ms")" --execute &&
  has '^gt +adm-t +0 +1 *$' &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gt --topic adm-t --to-datetime "$(iso $((ms - 60000)))" --execute &&
  has '^gt +adm-t +0 +0 *$' &&
  run 0 kafka-consumer-groups.sh $B --reset-offsets --group gt --topic adm-t --to-datetime "$(iso $((ms + 60000)))" --execute &&
  has '^gt +adm-t +0 +3 *$' &&
  echo "$ms" > "$WORK/t-adm-t"
}

s_groups_delete() {
  member_start adm-g gc &&
  eventually 60 'admin-bg' kafka-consumer-groups.sh $B --describe --group gc --members &&
  run 0 kafka-consumer-groups.sh $B --delete-offsets --group gc --topic adm-g &&
  has 'Encountered some partition-level error' && has 'adm-g +0 +Error: .*subscribed' &&
  run 0 kafka-consumer-groups.sh $B --delete --group gc &&
  has "Group 'gc' could not be deleted due to: .*NonEmptyGroup|The group is not empty" &&
  member_stop &&
  eventually 60 'Empty' kafka-consumer-groups.sh $B --describe --group gc --state &&
  run 0 kafka-consumer-groups.sh $B --delete-offsets --group gc --topic adm-g:0 &&
  has 'Request succeeded for deleting offsets from group gc.' && has 'adm-g +0 +Successful' &&
  run 0 kafka-consumer-groups.sh $B --describe --group gc && hasnt '^gc +adm-g +0 ' && has '^gc +adm-g +1 ' &&
  run 0 kafka-consumer-groups.sh $B --delete-offsets --group gn --topic adm-g && has 'adm-g +2 +Successful' &&
  run 0 kafka-consumer-groups.sh $B --delete --group gc --group gn &&
  has "Deletion of requested consumer groups \('g[cn]', 'g[cn]'\) was successful." &&
  run 0 kafka-consumer-groups.sh $B --list && hasnt '^g[cn]$' &&
  run 0 kafka-consumer-groups.sh $B --delete --group nope && has "Group 'nope' could not be deleted due to: .*GroupIdNotFound|does not exist"
}

s_acls() {
  run 0 kafka-acls.sh $B --add --allow-principal User:alice --operation Read --operation Describe --topic adm-a &&
  has 'Adding ACLs for resource `ResourcePattern\(resourceType=TOPIC, name=adm-a, patternType=LITERAL\)`' &&
  has '\(principal=User:alice, host=\*, operation=READ, permissionType=ALLOW\)' &&
  run 0 kafka-acls.sh $B --add --allow-principal User:bob --allow-host 10.0.0.1 --operation Write --topic adm- \
    --resource-pattern-type prefixed &&
  run 0 kafka-acls.sh $B --add --deny-principal User:eve --deny-host 10.0.0.2 --operation All --group adm-group &&
  run 0 kafka-acls.sh $B --add --allow-principal 'User:*' --operation Describe --topic '*' &&
  run 0 kafka-acls.sh $B --add --allow-principal 'User:CN=carol,OU=ops' --allow-host 2001:db8::1 --operation Alter --cluster &&
  run 0 kafka-acls.sh $B --add --allow-principal User:dave --producer --topic adm-b --transactional-id tx- \
    --resource-pattern-type prefixed &&
  run 0 kafka-acls.sh $B --add --allow-principal User:erin --consumer --topic adm-b --group adm-cg &&
  run 0 kafka-acls.sh $B --add --allow-principal Group:admins --operation DescribeConfigs --topic adm-b &&
  eventually 10 'Current ACLs for resource `ResourcePattern\(resourceType=TOPIC, name=adm-, patternType=PREFIXED\)`' kafka-acls.sh $B --list &&
  has '\(principal=User:bob, host=10.0.0.1, operation=WRITE, permissionType=ALLOW\)' &&
  has 'resourceType=GROUP, name=adm-group, patternType=LITERAL' &&
  has '\(principal=User:eve, host=10.0.0.2, operation=ALL, permissionType=DENY\)' &&
  has 'resourceType=TOPIC, name=\*, patternType=LITERAL' && has '\(principal=User:\*, host=\*, operation=DESCRIBE' &&
  has 'resourceType=CLUSTER, name=kafka-cluster, patternType=LITERAL' &&
  has '\(principal=User:CN=carol,OU=ops, host=2001:db8::1, operation=ALTER, permissionType=ALLOW\)' &&
  has 'resourceType=TRANSACTIONAL_ID, name=tx-, patternType=PREFIXED' &&
  has '\(principal=User:dave, host=\*, operation=(WRITE|DESCRIBE|CREATE)' &&
  has '\(principal=User:erin, host=\*, operation=READ' &&
  has '\(principal=Group:admins, host=\*, operation=DESCRIBE_CONFIGS, permissionType=ALLOW\)' &&
  run 0 kafka-acls.sh $B --list --topic adm-a && has 'principal=User:alice' && hasnt 'User:bob' &&
  run 0 kafka-acls.sh $B --list --topic adm-a --resource-pattern-type match && has 'User:alice' && has 'User:bob' &&
  has 'principal=User:\*' && hasnt 'User:dave' &&
  run 0 kafka-acls.sh $B --list --principal User:bob && has 'ACLs for principal `User:bob`' && has 'name=adm-, patternType=PREFIXED' &&
  hasnt 'User:alice' &&
  run 0 kafka-acls.sh $B --remove --force --allow-principal User:alice --operation Read --topic adm-a &&
  eventually_not 10 'operation=READ' kafka-acls.sh $B --list --topic adm-a && has 'principal=User:alice, host=\*, operation=DESCRIBE' &&
  run 0 kafka-acls.sh $B --remove --force --topic adm- --resource-pattern-type prefixed &&
  eventually_not 10 'User:bob, host' kafka-acls.sh $B --list --principal User:bob &&
  run 0 kafka-acls.sh $B --remove --force --resource-pattern-type any --topic adm-b &&
  eventually_not 10 'principal=' kafka-acls.sh $B --list --topic adm-b &&
  run 1 kafka-acls.sh $B --add --allow-principal alice --operation Read --topic adm-a && has 'expected a string in format principalType:principalName' &&
  run 1 kafka-acls.sh $B --add --allow-principal User:alice --operation Write --group adm-group &&
  has 'ResourceType GROUP only supports operations'
}

# A throttled move of a partition with data, cancelled; then a move that completes.
s_reassign() {
  create adm-r --replica-assignment 1:2,2:3 &&
  produce adm-r 2000 --command-property batch.size=1000 &&
  echo '{"version":1,"topics":[{"topic":"adm-r"}]}' > "$WORK/topics.json" &&
  run 0 kafka-reassign-partitions.sh $B --topics-to-move-json-file /work/topics.json --broker-list 1,3 --generate &&
  has '^Current partition replica assignment' && has '^Proposed partition reassignment configuration' &&
  [ -z "$(echo "$OUT" | tail -1 | grep -oE '"replicas":\[[0-9,]*\]' | grep -E '[[,]2[],]')" ] || { WHY="proposal uses broker 2: $OUT"; false; } &&
  echo '{"version":1,"partitions":[{"topic":"adm-r","partition":0,"replicas":[3,1]}]}' > "$WORK/slow.json" &&
  run 0 kafka-reassign-partitions.sh $B --reassignment-json-file /work/slow.json --execute --throttle 1 &&
  has 'Successfully started partition reassignment for adm-r-0' && has 'The inter-broker throttle limit was set to 1 B/s' &&
  run 0 kafka-reassign-partitions.sh $B --list && has 'adm-r-0: replicas: 3,1,2. adding: 3. removing: 2' &&
  run 0 kafka-reassign-partitions.sh $B --reassignment-json-file /work/slow.json --verify &&
  has 'Reassignment of partition adm-r-0 is still in progress.' &&
  run 0 kafka-reassign-partitions.sh $B --reassignment-json-file /work/slow.json --cancel &&
  has 'Successfully cancelled partition reassignment for: adm-r-0' &&
  run 0 kafka-reassign-partitions.sh $B --list && has 'No partition reassignments found.' &&
  run 0 kafka-topics.sh $B --describe --topic adm-r && has 'Partition: 0	Leader: [12]	Replicas: 1,2	' &&
  run 0 kafka-reassign-partitions.sh $B --reassignment-json-file /work/slow.json --cancel &&
  has 'None of the specified partition reassignments are active.' &&
  echo '{"version":1,"partitions":[{"topic":"adm-r","partition":1,"replicas":[3,1]}]}' > "$WORK/move.json" &&
  run 0 kafka-reassign-partitions.sh $B --reassignment-json-file /work/move.json --execute &&
  has 'Successfully started partition reassignment for adm-r-1' &&
  eventually 60 'Reassignment of partition adm-r-1 is completed.' kafka-reassign-partitions.sh $B --reassignment-json-file /work/move.json --verify &&
  has 'Clearing broker-level throttles on brokers 1,2,3' &&
  eventually 30 'Partition: 1	Leader: [13]	Replicas: 3,1	Isr: (3,1|1,3)' kafka-topics.sh $B --describe --topic adm-r &&
  # JBOD: one log dir per broker, so a move to another directory fails as it does in Kafka.
  echo '{"version":1,"partitions":[{"topic":"adm-r","partition":1,"replicas":[3,1],"log_dirs":["/no/such/dir","any"]}]}' > "$WORK/dir.json" &&
  run 1 kafka-reassign-partitions.sh $B --reassignment-json-file /work/dir.json --execute &&
  has 'LogDirNotFoundException' &&
  echo '{"version":1,"partitions":[{"topic":"adm-r","partition":0,"replicas":[1,9]}]}' > "$WORK/bad.json" &&
  run 1 kafka-reassign-partitions.sh $B --reassignment-json-file /work/bad.json --execute && has 'Unknown broker id 9'
}

# Preferred replica changes order without moving data (2,1 -> 1,2), then the election moves the leader.
s_leader_election() {
  create adm-e --replica-assignment 2:1 &&
  echo '{"version":1,"partitions":[{"topic":"adm-e","partition":0,"replicas":[1,2]}]}' > "$WORK/order.json" &&
  run 0 kafka-reassign-partitions.sh $B --reassignment-json-file /work/order.json --execute &&
  eventually 30 'Leader: 2	Replicas: 1,2	Isr: (1,2|2,1)' kafka-topics.sh $B --describe --topic adm-e &&
  echo '{"partitions":[{"topic":"adm-e","partition":0}]}' > "$WORK/elect.json" &&
  run 0 kafka-leader-election.sh $B --election-type PREFERRED --path-to-json-file /work/elect.json &&
  has 'Successfully completed leader election \(PREFERRED\) for partitions adm-e-0' &&
  eventually 10 'Leader: 1	Replicas: 1,2' kafka-topics.sh $B --describe --topic adm-e &&
  run 0 kafka-leader-election.sh $B --election-type preferred --topic adm-e --partition 0 &&
  has 'Valid replica already elected for partitions adm-e-0' &&
  run 0 kafka-leader-election.sh $B --election-type unclean --topic adm-e --partition 0 &&
  has 'Valid replica already elected for partitions adm-e-0' &&
  run 0 kafka-leader-election.sh $B --election-type preferred --all-topic-partitions && hasnt 'Error completing' &&
  run 1 kafka-leader-election.sh $B --election-type preferred --topic nope --partition 0 &&
  has 'Error completing leader election \(PREFERRED\) for partition: nope-0: org.apache.kafka.common.errors.UnknownTopicOrPartitionException'
}

s_log_dirs() {
  run 0 kafka-log-dirs.sh $B --describe --broker-list 1,2,3 --topic-list adm-g &&
  has '^Querying brokers for log directories information' && has '^Received log directory information from brokers 1,2,3' &&
  echo "$OUT" | tail -1 > "$WORK/logdirs.json" &&
  is "$(tail -1 "$WORK/logdirs.json" | grep -oE '"partition":"adm-g-[0-2]","size":[1-9][0-9]*,"offsetLag":0,"isFuture":false' | wc -l)" 9 \
    "adm-g partitions with data on 3 brokers" &&
  is "$(tail -1 "$WORK/logdirs.json" | grep -oE '"broker":[1-3]' | sort -u | wc -l)" 3 "brokers" &&
  run 0 kafka-log-dirs.sh $B --describe --broker-list 1 && has '"broker":1' && has '"partition":"adm-a-0"'
}

# kafka-get-offsets: latest/earliest/max-timestamp and by time (adm-t from groups-reset).
s_get_offsets() {
  local ms
  run 0 kafka-get-offsets.sh $B --topic adm-g --time -1 && is "$(echo "$OUT" | awk -F: '/^adm-g:/ { s += $3 } END { print s + 0 }')" 330 "latest" &&
  run 0 kafka-get-offsets.sh $B --topic adm-g --time latest && is "$(echo "$OUT" | grep -c '^adm-g:[0-2]:')" 3 "3 partitions" &&
  run 0 kafka-get-offsets.sh $B --topic adm-g --time -2 && is "$(echo "$OUT" | awk -F: '/^adm-g:/ { s += $3 } END { print s + 0 }')" 0 "earliest" &&
  run 0 kafka-get-offsets.sh $B --topic-partitions 'adm-g:0,adm-a:1-3' --time earliest &&
  has '^adm-g:0:0$' && has '^adm-a:1:0$' && has '^adm-a:2:0$' && hasnt '^adm-a:3' && hasnt '^adm-g:1' &&
  run 0 kafka-get-offsets.sh $B --topic 'adm-[gt]' --exclude-internal-topics && has '^adm-t:0:3$' &&
  run 0 kafka-get-offsets.sh $B --topic adm-t --time max-timestamp && has '^adm-t:0:2$' &&
  run 0 kafka-get-offsets.sh $B --topic adm-t --time -3 && has '^adm-t:0:2$' &&
  { ms=$(cat "$WORK/t-adm-t" 2>/dev/null) || { WHY="needs groups-reset first"; false; }; } &&
  run 0 kafka-get-offsets.sh $B --topic adm-t --time "$ms" && has '^adm-t:0:1$' &&
  run 0 kafka-get-offsets.sh $B --topic adm-t --time $((ms - 60000)) && has '^adm-t:0:0$' &&
  run 0 kafka-get-offsets.sh $B --topic adm-t --time $((ms + 60000)) && is "$OUT" "" "after the last record" &&
  run 0 kafka-get-offsets.sh $B --topic adm-t --time earliest-local && has '^adm-t:0:0$' &&
  run 1 kafka-get-offsets.sh $B --topic adm-t --time yesterday && has 'Malformed time argument yesterday'
}

s_features() {
  run 0 kafka-features.sh $B describe &&
  has '^Feature: transaction.version +SupportedMinVersion: 0 +SupportedMaxVersion: 2 +FinalizedVersionLevel: 2 +Epoch: [0-9]+' &&
  has '^Feature: group.version +SupportedMinVersion: 0 +SupportedMaxVersion: 1 +FinalizedVersionLevel: 1 +Epoch: [0-9]+'
}

s_quorum() {
  run 0 kafka-metadata-quorum.sh $B describe --status && has '^LeaderId: +[1-3]$' && has '^CurrentVoters: +\[.*"id": 1.*"id": 2.*"id": 3' &&
  run 0 kafka-metadata-quorum.sh $B describe --replication && has '^NodeId\s+DirectoryId\s+LogEndOffset\s+Lag\s+LastFetchTimestamp\s+LastCaughtUpTimestamp\s+Status' &&
  is "$(echo "$OUT" | grep -cE '^[1-3]\s.*(Leader|Follower)')" 3 "voters in --replication"
}

# ---------------------------------------------------------------------------------------------
if [ -n "$KAFKA" ]; then start_kafka; else start_vayu; fi
echo "Target: $TARGET, bootstrap $BOOTSTRAP, logs in $WORK"
LOG=$WORK/setup.log
for _ in $(seq 60); do run 0 kafka-topics.sh $B --list && break; sleep 2; done
# __consumer_offsets exists once a group coordinator has been looked up (created on demand).
for _ in $(seq 30); do
  run 0 kafka-consumer-groups.sh $B --describe --group g-setup && run 0 kafka-topics.sh $B --list &&
    has '^__consumer_offsets$' && break
  sleep 2
done

FAILED=0 RESULTS=()
for s in $SCENARIOS; do
  LOG=$WORK/$s.log WHY=
  t0=$SECONDS
  if "s_${s//-/_}"; then st=PASS WHY=; else st=FAIL FAILED=1; fi
  member_stop
  RESULTS+=("$(printf '%-17s %s %4ss %s' "$s" "$st" $((SECONDS - t0)) "${WHY:0:400}")")
  echo "${RESULTS[-1]}"
done
printf '\n%s\n' "${RESULTS[@]}"
if [ $FAILED = 0 ]; then echo "PASS: every scenario against $TARGET"; rm -rf "$WORK" "$DATA"; else echo "FAILED (logs in $WORK)"; fi
exit $FAILED
