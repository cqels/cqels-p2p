#!/usr/bin/env bash
# Runs a relay hub and two nodes on this machine, each a CQELS MCP server with the p2p plugin.
#   CQELS_HOME=/path/to/cqels ./start-local.sh
# CQELS_HOME holds cqels-mcp.jar and lib/ (see README.md). Ctrl-C stops all three.
# MCP endpoints: hub http://127.0.0.1:3100/mcp, node A :3101, node B :3102.
set -euo pipefail
: "${CQELS_HOME:?set CQELS_HOME to the directory with cqels-mcp.jar and lib/}"
cd "$(dirname "$0")"
mkdir -p run
HUB_PORT=${HUB_PORT:-4100}
MCP_PORT=${MCP_PORT:-3100}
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
for name in hub a b; do
  launch "$name" CQELS_MCP_HTTP_PORT=0
  await "$name" 'cqels-p2p host started'
  id=$(sed -nE 's/.*host started: peerId=([A-Za-z0-9]+).*/\1/p' "run/$name.log")
  case $name in hub) HUB_ID=$id ;; a) A_ID=$id ;; b) B_ID=$id ;; esac
done
kill "${PIDS[@]}"; wait; PIDS=()

HUB=/ip4/127.0.0.1/tcp/$HUB_PORT/p2p/$HUB_ID
launch hub CQELS_MCP_HTTP_PORT="$MCP_PORT" CQELS_P2P_LISTEN="/ip4/127.0.0.1/tcp/$HUB_PORT" \
  CQELS_P2P_RELAY_HUB=true CQELS_P2P_RELAY_ALLOW="$A_ID,$B_ID"
await hub 'transport listening'

# Node A shares its stream yardObs as a live view, and answers B's queries over one graph.
launch a CQELS_MCP_HTTP_PORT=$((MCP_PORT + 1)) CQELS_P2P_RELAY_VIA="$HUB" \
  CQELS_P2P_LV_EXPORTS='urn:example:yard-A|urn:example:yard-A/hw|urn:example:profile:hw|stream:yardObs' \
  CQELS_P2P_QUERY_SERVE=true CQELS_P2P_QUERY_ALLOW="$B_ID" CQELS_P2P_QUERY_GRAPHS=cqels://memory/longterm
await a 'transport listening'

# Node B receives the live view as its own stream lv_hw, and may ask A by the name "yard".
launch b CQELS_MCP_HTTP_PORT=$((MCP_PORT + 2)) CQELS_P2P_RELAY_VIA="$HUB" \
  CQELS_P2P_LV_SUBSCRIBE="$HUB/p2p-circuit/p2p/$A_ID|urn:example:yard-A|urn:example:yard-A/hw" \
  CQELS_P2P_LV_ENGINE_BRIDGE=true CQELS_P2P_QUERY_PEERS="yard=$HUB/p2p-circuit/p2p/$A_ID"
await b 'transport listening'

echo "Running: hub, node A and node B. In another terminal: ./try.sh   Stop with Ctrl-C."
wait
