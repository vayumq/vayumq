#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited

# Run the OAUTHBEARER compatibility test with the Kafka Java client (see compat/README.md).
set -euo pipefail
C=$(cd "$(dirname "$0")" && pwd)
ROOT=$(dirname "$C")
: "${KAFKA_LIBS:?Set KAFKA_LIBS to the directory containing Kafka 4.3.1 client jars}"
if [ -z "${VAYU_BIN:-}" ]; then
  (cd "$ROOT" && cargo build --locked)
  VAYU_BIN="$ROOT/target/debug/vayu"
fi
WORK=$(mktemp -d "${TMPDIR:-/tmp}/vayumq-oauthbearer.XXXXXX")
JAVA_PID=
cleanup() {
  local status=$?
  if [ -n "$JAVA_PID" ]; then
    kill "$JAVA_PID" 2>/dev/null || true
    wait "$JAVA_PID" 2>/dev/null || true
  fi
  if [ "$status" -ne 0 ]; then
    for log in "$WORK"/node-*.log; do
      if [ -f "$log" ]; then tail -n 45 "$log" >&2; fi
    done
  fi
  rm -rf -- "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
javac --release 21 -cp "$KAFKA_LIBS/*" -d "$WORK" "$C/java/OAuthBearer.java"
java -cp "$WORK:$KAFKA_LIBS/*" OAuthBearer "$VAYU_BIN" "$WORK" &
JAVA_PID=$!
status=0
wait "$JAVA_PID" || status=$?
JAVA_PID=
exit "$status"
