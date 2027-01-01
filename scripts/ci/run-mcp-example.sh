#!/usr/bin/env bash
# Starts an example's servers, runs its check against them, and stops them:
#   CQELS_HOME=/path/to/cqels scripts/ci/run-mcp-example.sh <start script> <check script>
# CQELS_HOME defaults to ./cqels. The start script's output goes to start.log.
set -euo pipefail
start=$1 check=$2
export CQELS_HOME=${CQELS_HOME:-$PWD/cqels}

: >start.log
"$start" >>start.log 2>&1 &
servers=$!
trap 'kill "$servers" 2>/dev/null; wait "$servers" 2>/dev/null || true' EXIT

for _ in $(seq 1 180); do
  grep -q '^Running' start.log && break
  if ! kill -0 "$servers" 2>/dev/null; then
    echo "the servers did not start:" >&2; cat start.log >&2; exit 1
  fi
  sleep 1
done
grep -q '^Running' start.log || { echo "the servers were not ready in 180 s:" >&2; cat start.log >&2; exit 1; }
"$check"
