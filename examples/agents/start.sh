#!/usr/bin/env bash
# Runs a relay hub and two agents' memory servers on this machine, each a CQELS MCP server with the p2p plugin.
#   CQELS_HOME=/path/to/cqels ./start.sh
# CQELS_HOME holds cqels-mcp.jar and lib/ (see ../../README.md). Ctrl-C stops all three.
# MCP endpoints: depot agent http://127.0.0.1:3201/mcp, dispatcher agent http://127.0.0.1:3202/mcp.
set -euo pipefail
: "${CQELS_HOME:?set CQELS_HOME to the directory with cqels-mcp.jar and lib/}"
cd "$(dirname "$0")"
mkdir -p run
HUB_PORT=${HUB_PORT:-4300}
MCP_PORT=${MCP_PORT:-3200}
PIDS=()
trap 'kill "${PIDS[@]}" 2>/dev/null; wait' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

launch() { # name, NAME=value... — start a server in the background, logging to run/<name>.log
  local name=$1; shift
  env CQELS_MCP_TRANSPORT=http CQELS_P2P_ENABLED=true CQELS_P2P_KEY_FILE="run/$name.key" "$@" java \
    --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED \
    --add-opens java.base/sun.nio.ch=ALL-UNNAMED \
    -cp "$CQELS_HOME/cqels-mcp.jar:$CQELS_HOME/lib/*" org.cqels.mcp.server.CqelsMcpServerLauncher \
    >"run/$name.log" 2>&1 &
  PIDS+=($!)
}

await() { # name, pattern — wait for a log line, or fail with the log
  for _ in $(seq 1 300); do
    grep -qE "$2" "run/$1.log" && return
    kill -0 "${PIDS[${#PIDS[@]}-1]}" 2>/dev/null || break
    sleep 0.2
  done
  echo "$1: no line '$2' in its log:" >&2
  tail -n 20 "run/$1.log" >&2
  exit 1
}

# Each node must know the others' PeerIDs, and a PeerID comes from the key file, which the first start writes.
# So start each once on loopback, read its PeerID and stop it.
for name in hub depot dispatcher; do
  launch "$name" CQELS_MCP_HTTP_PORT=0
  await "$name" 'cqels-p2p host started'
  id=$(sed -nE 's/.*host started: peerId=([A-Za-z0-9]+).*/\1/p' "run/$name.log")
  case $name in hub) HUB_ID=$id ;; depot) DEPOT_ID=$id ;; dispatcher) DISPATCHER_ID=$id ;; esac
done
kill "${PIDS[@]}"; wait; PIDS=()

HUB=/ip4/127.0.0.1/tcp/$HUB_PORT/p2p/$HUB_ID
launch hub CQELS_MCP_HTTP_PORT="$MCP_PORT" CQELS_P2P_LISTEN="/ip4/127.0.0.1/tcp/$HUB_PORT" \
  CQELS_P2P_RELAY_HUB=true CQELS_P2P_RELAY_ALLOW="$DEPOT_ID,$DISPATCHER_ID"
await hub 'transport listening'

# The depot agent shares its stream depotEvents, and answers the dispatcher's queries from its long-term memory only.
launch depot CQELS_MCP_HTTP_PORT=$((MCP_PORT + 1)) CQELS_P2P_RELAY_VIA="$HUB" \
  CQELS_P2P_LV_EXPORTS='urn:fleet:depot-north|urn:fleet:depot-north/events|urn:fleet:profile:depot-events|stream:depotEvents' \
  CQELS_P2P_QUERY_SERVE=true CQELS_P2P_QUERY_ALLOW="$DISPATCHER_ID" CQELS_P2P_QUERY_GRAPHS=cqels://memory/longterm
await depot 'transport listening'

# The dispatcher agent receives that stream as its own stream lv_events, and may ask the depot agent as "depot".
launch dispatcher CQELS_MCP_HTTP_PORT=$((MCP_PORT + 2)) CQELS_P2P_RELAY_VIA="$HUB" \
  CQELS_P2P_LV_SUBSCRIBE="$HUB/p2p-circuit/p2p/$DEPOT_ID|urn:fleet:depot-north|urn:fleet:depot-north/events" \
  CQELS_P2P_LV_ENGINE_BRIDGE=true CQELS_P2P_QUERY_PEERS="depot=$HUB/p2p-circuit/p2p/$DEPOT_ID"
await dispatcher 'transport listening'

echo "Running: hub, depot agent and dispatcher agent. In another terminal: ./try.sh   Stop with Ctrl-C."
wait
