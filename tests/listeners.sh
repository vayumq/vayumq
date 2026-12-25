#!/bin/bash
# Named listeners (Kafka listeners, advertised.listeners, listener.security.protocol.map): 3 nodes,
# each with three client listeners advertised under different host names:
#   INTERNAL  PLAINTEXT       advertised as 127.0.0.1
#   EXTERNAL  PLAINTEXT       advertised as 127.0.0.2, on another port
#   SECURE    SASL_PLAINTEXT  advertised as localhost (SCRAM-SHA-512)
# A client that bootstraps on a listener must see that listener's endpoint for every broker and
# nothing else (Metadata, DescribeCluster), and must produce and consume (FindCoordinator, group)
# through it. Node 3 takes its listener flags from environment variables.
#   tests/listeners.sh          builds target/release/vayu first (VAYU_BIN: a prebuilt one)
# Env: PORT_BASE (default 36092: Kafka ports 36192.., cluster ports 36193..), KAFKA_IMAGE.
set -u
export PORT_BASE=${PORT_BASE:-36092}
source "$(dirname "$0")/lib-cluster.sh"
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-listeners.XXXXXX") || exit 1
DATA=$WORK/data
KAFKA_IMAGE=${KAFKA_IMAGE:-apache/kafka:4.3.1}
TOPIC=listeners-$$
trap 'nodes_kill_all; [ "${KEEP:-}" ] || rm -rf "$WORK"' EXIT
trap 'exit 130' INT TERM
fail() { echo "FAIL: $*"; for i in $NODES; do echo "--- n$i"; tail -n 8 "$WORK/n$i.log"; done; exit 1; }

ext_port() { echo $(($(client_port "$1") + 2)); }
sasl_port() { echo $(($(client_port "$1") + 3)); }
listen() { echo "INTERNAL://0.0.0.0:$(client_port "$1"),EXTERNAL://0.0.0.0:$(ext_port "$1"),SECURE://0.0.0.0:$(sasl_port "$1")"; }
advertised() { echo "INTERNAL://127.0.0.1:$(client_port "$1"),EXTERNAL://127.0.0.2:$(ext_port "$1"),SECURE://localhost:$(sasl_port "$1")"; }
MAP=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,SECURE:SASL_PLAINTEXT
# What a client of each listener must see: every broker's endpoint on it, sorted.
want() { for i in $NODES; do echo "$2:$($1 "$i")"; done; }

start() { # node
  local i=$1
  mkdir -p "$DATA/n$i"
  if [ "$i" = 3 ]; then
    VAYUMQ_LISTEN=$(listen "$i") VAYUMQ_ADVERTISED_LISTENERS=$(advertised "$i") VAYUMQ_LISTENER_SECURITY_PROTOCOL_MAP=$MAP \
      "$VAYU" start --sasl-enabled-mechanisms SCRAM-SHA-512 --data-dir "$DATA/n$i" --node-id "$i" --peers "$PEERS" \
      >> "$WORK/n$i.log" 2>&1 &
  else
    "$VAYU" start --listen "$(listen "$i")" --advertised-listeners "$(advertised "$i")" \
      --listener-security-protocol-map "$MAP" --sasl-enabled-mechanisms SCRAM-SHA-512 \
      --data-dir "$DATA/n$i" --node-id "$i" --peers "$PEERS" >> "$WORK/n$i.log" 2>&1 &
  fi
  PID[$i]=$!
}

kafka() { # tool args...: a Kafka CLI tool on the host network, $WORK at /work
  docker run --rm -i --network host -v "$WORK:/work" "$KAFKA_IMAGE" "/opt/kafka/bin/$@"
}

ops_build || exit 1
VAYU_USER_PASSWORD=admin-pw "$VAYU" user add admin --data-dir "$DATA/n1" > /dev/null ||
  fail "offline user add"
cat > "$WORK/plain.properties" <<'EOF'
security.protocol=PLAINTEXT
EOF
cat > "$WORK/sasl.properties" <<'EOF'
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="admin-pw";
EOF

up() { # node: start it, again if one of its ports was taken (36xxx is in Linux's ephemeral port range)
  local i=$1 p ok
  for _ in 1 2 3; do
    start "$i"
    ok=1
    for p in $(client_port "$i") $(ext_port "$i") $(sasl_port "$i"); do wait_port "127.0.0.1:$p" 150 || { ok=0; break; }; done
    [ $ok = 1 ] && return 0
    node_kill "$i"
    grep -q "Address already in use" "$WORK/n$i.log" || return 1
    echo "node $i: a port was taken, starting it again"
  done
  return 1
}
for i in $NODES; do up "$i" || fail "node $i did not start"; done
echo "3 nodes up (pids ${PID[1]} ${PID[2]} ${PID[3]}), 3 listeners each"
# Each node records its endpoints in the metadata once the cluster runs.
for _ in $(seq 150); do
  [ "$(grep -l "endpoints INTERNAL://" "$WORK"/n*.log | wc -l)" = 3 ] && break
  sleep 0.2
done
[ "$(grep -l "endpoints INTERNAL://" "$WORK"/n*.log | wc -l)" = 3 ] || fail "not every node recorded its endpoints"
for _ in $(seq 100); do
  "$VAYU" topic create "$TOPIC" --partitions 3 --replication-factor 3 -b "127.0.0.1:$(client_port 1)" > /dev/null 2>&1 && break
  sleep 0.3
done

# Metadata: kafka-broker-api-versions lists the brokers it learned from the bootstrap broker.
check_metadata() { # listener port-fn host config bootstrap-node
  local got
  got=$(kafka kafka-broker-api-versions.sh --bootstrap-server "$3:$($2 "$5")" --command-config "/work/$4" 2>&1 |
    grep -o '^[^ ]* (id: [0-9]*' | cut -d' ' -f1 | sort)
  [ "$got" = "$(want "$2" "$3")" ] || fail "$1 via node $5: Metadata gave $(echo "$got" | tr '\n' ' ')"
  echo "$1 via node $5: Metadata brokers $(echo "$got" | tr '\n' ' ')"
}
check_metadata INTERNAL client_port 127.0.0.1 plain.properties 1
check_metadata EXTERNAL ext_port 127.0.0.2 plain.properties 2
check_metadata SECURE sasl_port localhost sasl.properties 3

# DescribeCluster, through the Java admin client.
check_cluster() { # listener port-fn host config
  local got
  got=$(kafka kafka-cluster.sh list-endpoints \
    --bootstrap-server "$3:$($2 1)" --command-config "/work/$4" 2>&1 | awk 'NR > 1 && $1 ~ /^[0-9]+$/ { print $2 ":" $3 }' | sort)
  [ "$got" = "$(want "$2" "$3")" ] || fail "$1: DescribeCluster gave $(echo "$got" | tr '\n' ' ')"
  echo "$1: DescribeCluster brokers $(echo "$got" | tr '\n' ' ')"
}
check_cluster INTERNAL client_port 127.0.0.1 plain.properties
check_cluster EXTERNAL ext_port 127.0.0.2 plain.properties
check_cluster SECURE sasl_port localhost sasl.properties

# Produce and consume through each listener: 3 partitions led by 3 nodes, so the clients reach
# every broker at its advertised endpoint; the consumer group finds its coordinator there too.
for spec in "INTERNAL client_port 127.0.0.1 plain.properties" "EXTERNAL ext_port 127.0.0.2 plain.properties" \
  "SECURE sasl_port localhost sasl.properties"; do
  read -r name fn host cfg <<< "$spec"
  bootstrap="$host:$($fn 2)"
  seq 1 30 | sed "s/^/$name-/" | kafka kafka-console-producer.sh --bootstrap-server "$bootstrap" --topic "$TOPIC" \
    --command-config "/work/$cfg" --producer-property acks=all > "$WORK/produce-$name.log" 2>&1 ||
    fail "$name: produce: $(tail -n 3 "$WORK/produce-$name.log")"
  got=$(kafka kafka-console-consumer.sh --bootstrap-server "$bootstrap" --topic "$TOPIC" --group "g-$name" \
    --command-config "/work/$cfg" --from-beginning --max-messages 1000 --timeout-ms 60000 2> "$WORK/consume-$name.log" |
    grep -c "^$name-")
  [ "$got" = 30 ] || fail "$name: consumed $got of 30 records: $(tail -n 3 "$WORK/consume-$name.log")"
  echo "$name: produced and consumed 30 records through $bootstrap (group g-$name)"
done

echo "PASS: each listener's clients see only its endpoints, and produce and consume through it"
