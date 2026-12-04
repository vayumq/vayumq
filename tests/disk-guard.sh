#!/bin/bash
# Disk-full guard: one node with --min-free-disk-bytes just under the file system's current free
# space; a ballast file pushes free space below it. Produce must then fail with
# KAFKA_STORAGE_ERROR (nothing written, the log intact), and once the ballast is gone produce must
# work again without a restart, with every record that was acked readable.
#   PORT_BASE=36092 DATA=/var/tmp/vayu-ops-disk tests/disk-guard.sh
# Needs about 2 GiB free in DATA's file system (fallocate).
set -u
ROOT=$(cd "$(dirname "$0")/.." && pwd)
VAYU=$ROOT/target/release/vayu
DATA=${DATA:-/var/tmp/vayu-disk-guard}
PORT=$((${PORT_BASE:-29092} + 600))
B=localhost:$PORT
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-disk.XXXXXX")
PID=
trap '[ -n "$PID" ] && kill "$PID" 2>/dev/null; rm -f "$DATA/ballast"' EXIT
fail() { echo "FAIL: $*"; echo "logs kept in $WORK"; exit 1; }
wait_log() { for _ in $(seq 100); do grep -q "$1" "$WORK/node.log" && return 0; sleep 0.1; done; return 1; }

(cd "$ROOT" && CARGO_INCREMENTAL=0 ~/.cargo/bin/cargo build -q --release) || exit 1
rm -rf "$DATA"
mkdir -p "$DATA"
free=$(df -B1 --output=avail "$DATA" | tail -1)
min=$((free - (1 << 30)))
"$VAYU" start --listen "127.0.0.1:$PORT" --advertised-host localhost --data-dir "$DATA" --min-free-disk-bytes "$min" > "$WORK/node.log" 2>&1 &
PID=$!
for _ in $(seq 100); do "$VAYU" topic create disk --partitions 1 -b "$B" >/dev/null 2>&1 && break; sleep 0.1; done
echo one | "$VAYU" produce disk -b "$B" || fail "produce with free space"
fallocate -l 2G "$DATA/ballast" || fail "fallocate"
wait_log "disk almost full" || fail "guard did not trip"
grep "disk almost full" "$WORK/node.log" | sed 's/^.*disk almost full/disk almost full/'
size=$(cat "$DATA"/disk-0/*.log | wc -c)
out=$(echo two | timeout 20 "$VAYU" produce disk -b "$B" 2>&1) && fail "produce accepted on a full disk"
echo "produce refused: $out"
echo "$out" | grep -q KAFKA_STORAGE_ERROR || fail "wrong error: $out"
[ "$(cat "$DATA"/disk-0/*.log | wc -c)" = "$size" ] || fail "log changed while full"
rm -f "$DATA/ballast"
wait_log "disk space back" || fail "guard did not recover"
echo three | "$VAYU" produce disk -b "$B" || fail "produce after recovery"
got=$(timeout 20 "$VAYU" consume disk --from-beginning --max-messages 2 -b "$B" 2>/dev/null | tr '\n' ' ')
[ "$got" = "one three " ] || fail "read back: '$got'"
echo "PASS: produce refused with KAFKA_STORAGE_ERROR below --min-free-disk-bytes, log untouched, recovered without restart (read back: $got)"
rm -rf "$WORK" "$DATA"
