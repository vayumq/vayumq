#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
#
# Upgrade from a broker with built-in CDC (0.5 and older): the old binary adds a connector, then
# this tree's binary starts on the same data dir. It must log once that CDC moved, keep
# __vayu_cdc_connectors and __vayu_cdc_state readable for vayu-connect's import, and refuse
# writes and deletes on them.
#   OLD_VERSION=0.4.0 tests/cdc-moved.sh        # old binary from GitHub releases (default 0.4.0)
#   OLD_VAYU=path/to/vayu tests/cdc-moved.sh    # or any prebuilt binary that still has `vayu cdc`
# Env: VAYU (default target/release/vayu), PORT (default 53092), DATA (default /var/tmp/vayu-cdc-moved).
set -uo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
NEW=${VAYU:-$ROOT/target/release/vayu}
OLD_VERSION=${OLD_VERSION:-0.4.0}
PORT=${PORT:-53092} B=127.0.0.1:${PORT:-53092}
DATA=$(mkdir -p "${DATA:-/var/tmp/vayu-cdc-moved}" && mktemp -d "${DATA:-/var/tmp/vayu-cdc-moved}/run.XXXXXX") || exit 1
PID=
trap '[ -n "$PID" ] && kill -9 "$PID" 2>/dev/null' EXIT
fail() { echo "FAIL: $*"; echo "logs kept in $DATA"; exit 1; }
up() { for _ in $(seq 100); do (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && return 0; sleep 0.2; done; return 1; }
start() { # binary log
  VAYU_NO_ANIMATION=1 "$1" start --listen "$B" --advertised-host 127.0.0.1 --data-dir "$DATA/d" >> "$DATA/$2" 2>&1 &
  PID=$!
  up || fail "$1 did not start"
}
stop() { kill "$PID" && wait "$PID" 2>/dev/null; PID=; }

OLD=${OLD_VAYU:-$ROOT/target/upgrade/vayu-$OLD_VERSION}
if [ ! -x "$OLD" ]; then
  mkdir -p "$(dirname "$OLD")"
  curl -fsSL "https://github.com/vayumq/vayumq/releases/download/v$OLD_VERSION/vayu-x86_64-unknown-linux-gnu.tar.gz" |
    tar -xzO --wildcards '*vayu' > "$OLD" && chmod +x "$OLD" || fail "download of v$OLD_VERSION"
fi
[ -x "$NEW" ] || fail "missing binary $NEW"

# 1. Old broker with a connector. Nothing listens on the database port: the connector keeps
#    retrying and records its error status in __vayu_cdc_state.
start "$OLD" old.log
"$OLD" -b "$B" cdc add shop "postgres://cdc@127.0.0.1:$((PORT + 1))/app" --tables orders >/dev/null || fail "cdc add"
for _ in $(seq 100); do "$OLD" -b "$B" cdc list 2>/dev/null | grep -q shop && break; sleep 0.2; done
state() { "$1" -b "$B" consume __vayu_cdc_state --from-beginning --print-key --timeout-ms 2000 2>/dev/null | grep -c '^status:shop'; }
for _ in $(seq 50); do [ "$(state "$OLD")" -gt 0 ] && break; sleep 0.2; done
[ "$(state "$OLD")" -gt 0 ] || fail "old broker wrote no connector status"
stop
echo "1. $("$OLD" version): connector shop added, status in __vayu_cdc_state"

# 2. This tree's binary on the same data dir, started twice: one line each time.
for n in 1 2; do
  start "$NEW" new.log
  sleep 1
  [ "$(grep -c "CDC now runs separately" "$DATA/new.log")" = "$n" ] || fail "start $n: expected the CDC line once per start"
  grep -q panic "$DATA/new.log" && fail "panic in new.log"
  [ "$n" = 2 ] || stop
done
echo "2. $("$NEW" version) logs: $(grep -o "CDC now runs separately.*" "$DATA/new.log" | head -1)"

# 3. The topics stay readable, and refuse writes and deletes.
"$NEW" -b "$B" consume __vayu_cdc_connectors --from-beginning --print-key --timeout-ms 2000 2>/dev/null | grep -q '^shop	{' ||
  fail "connector config not readable"
[ "$(state "$NEW")" -gt 0 ] || fail "__vayu_cdc_state not readable"
for t in __vayu_cdc_connectors __vayu_cdc_state; do
  echo x | "$NEW" -b "$B" produce "$t" >/dev/null 2>&1 && fail "produce to $t was accepted"
  "$NEW" -b "$B" topic delete "$t" >/dev/null 2>&1 && fail "delete of $t was accepted"
done
"$NEW" -b "$B" topic describe __vayu_cdc_state >/dev/null || fail "__vayu_cdc_state is gone"
echo "3. both topics readable; produce and delete refused"

# 4. `vayu cdc` points to vayu-connect and exits 1.
out=$("$NEW" -b "$B" cdc list 2>&1)
[ $? = 1 ] && [ "$(echo "$out" | wc -l)" = 1 ] && echo "$out" | grep -q vayu-connect || fail "vayu cdc: $out"
echo "4. vayu cdc list: $out"
echo PASS
rm -rf "$DATA"
