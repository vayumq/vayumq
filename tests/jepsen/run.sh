#!/bin/bash
# Jepsen's Kafka-protocol test suite (jepsen-io/redpanda) against a 5-node VayuMQ cluster in Docker.
#   tests/jepsen/run.sh [jepsen test args...]
#   tests/jepsen/run.sh -s --nemesis partition,kill,pause --time-limit 300
# Defaults: --workload queue --time-limit 60. Results: $WORK/store (lein run serve to browse).
# Resource caps keep a laptop usable: nodes 384 MiB / 0.75 CPU each, control 3.5 GiB / 2 CPUs (JVM 2.5 GiB).
# Clock skew: containers share the host's clock, so VAYU_JEPSEN_SKEW="n2=+300 x1.1;n4=-180 x0.9" (env)
# runs those nodes on a libfaketime clock with that offset and rate (wall and monotonic).
# VAYU_TEST_COMPACT_BYTES=N (env): nodes compact __consumer_offsets / __transaction_state every N bytes.
set -euo pipefail
T=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$T/../.." && pwd)
WORK=${WORK:-/var/tmp/vayu-jepsen}
SUITE=${SUITE:-$WORK/jepsen-redpanda}   # a clone of https://github.com/jepsen-io/redpanda
SUITE_COMMIT=${SUITE_COMMIT:-002187b}   # the commit these results were produced with
[ -d "$SUITE/.git" ] || git clone -q https://github.com/jepsen-io/redpanda "$SUITE"
NET=jepsen-vayu IMAGE=jepsen-vayu-node CONTROL_IMAGE=jepsen-vayu-control
NODES="n1 n2 n3 n4 n5"

cleanup() {
  for n in $NODES; do docker rm -f "jepsen-$n" >/dev/null 2>&1 || true; done
  docker rm -f jepsen-control >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap '[ "${KEEP:-0}" = 1 ] || cleanup' EXIT # KEEP=1: leave the containers up to inspect

avail=$(awk '/MemAvailable/ { print int($2 / 1048576) }' /proc/meminfo)
[ "$avail" -ge 3 ] || { echo "only ${avail} GiB memory available; need 3"; exit 1; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release)
mkdir -p "$WORK/ctx" "$WORK/store"
[ -f "$WORK/id_ed25519" ] || ssh-keygen -q -t ed25519 -N '' -f "$WORK/id_ed25519"
cp "$T/Dockerfile.node" "$T/Dockerfile.control" "$WORK/id_ed25519.pub" "$WORK/ctx/"
docker build -q -t "$IMAGE" -f "$WORK/ctx/Dockerfile.node" "$WORK/ctx" >/dev/null
docker build -q -t "$CONTROL_IMAGE" -f "$WORK/ctx/Dockerfile.control" "$WORK/ctx" >/dev/null

# The suite at a pinned commit, plus the VayuMQ adapter, with a laptop-sized JVM.
# The control container writes as root; clear its old copy the same way.
docker run --rm -v "$WORK:/w" alpine rm -rf /w/suite
git -C "$SUITE" archive "$SUITE_COMMIT" --prefix=suite/ | tar -x -C "$WORK"
cp "$T/vayumq.clj" "$WORK/suite/src/jepsen/redpanda/db/vayumq.clj"
python3 - "$WORK/suite" <<'PY'
import sys
d = sys.argv[1]
def patch(path, pairs):
    s = open(path).read()
    for a, b in pairs:
        assert a in s, (path, a)
        s = s.replace(a, b, 1)
    open(path, 'w').write(s)
patch(d + '/project.clj', [('"-Xmx24g"', '"-Xmx2500m"'), ('"-XX:+AlwaysPreTouch"', '')])
patch(d + '/src/jepsen/redpanda/core.clj', [
    ('[redpanda :as db.redpanda]]', '[redpanda :as db.redpanda]\n                                [vayumq :as db.vayumq]]'),
    ('(case (:db opts)\n         :kafka "kafka"', '(case (:db opts)\n         :kafka "kafka"\n         :vayumq "vayumq"'),
    (':kafka    (db.kafka/db))', ':kafka    (db.kafka/db)\n                        :vayumq   (db.vayumq/db))'),
    (':validate [{:kafka :redpanda} "Must be either kafka or redpanda"]', ':validate [#{:kafka :redpanda :vayumq} "Must be kafka, redpanda or vayumq"]'),
])
PY

cleanup
docker network create "$NET" >/dev/null
for n in $NODES; do
  docker run -d --name "jepsen-$n" --hostname "$n" --network "$NET" --cap-add NET_ADMIN \
    --memory 384m --cpus 0.75 "$IMAGE" >/dev/null
done
docker run --rm --name jepsen-control --network "$NET" --memory 3584m --cpus 2 \
  -v "$WORK/suite:/suite" -v "$WORK/store:/suite/store" -v jepsen-vayu-m2:/root/.m2 \
  -v "${VAYU_BIN:-$ROOT/target/release/vayu}:/vayu:ro" -v "$WORK/id_ed25519:/root/.ssh/id_ed25519:ro" \
  -e VAYU_TEST_COMPACT_BYTES -e VAYU_JEPSEN_SKEW \
  -e LEIN_JVM_OPTS=-Xmx256m -w /suite "$CONTROL_IMAGE" \
  lein run test --db vayumq --nodes "${NODES// /,}" --username root --ssh-private-key /root/.ssh/id_ed25519 \
  --workload queue --time-limit 60 "$@"
