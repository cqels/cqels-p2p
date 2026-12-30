#!/usr/bin/env bash
# Prepares compose.yaml: creates one key per node in run/ and writes the PeerIDs to .env.
#   CQELS_HOME=/path/to/cqels ./init.sh
# A PeerID comes from the key file, which a node's first start writes, so each node starts once here and stops.
set -euo pipefail
: "${CQELS_HOME:?set CQELS_HOME to the directory with cqels-mcp.jar and lib/}"
CQELS_HOME=$(cd "$CQELS_HOME" && pwd)
cd "$(dirname "$0")"
mkdir -p run
CID=
trap '[ -z "$CID" ] || docker rm -f "$CID" >/dev/null' EXIT

env_file="CQELS_HOME=$CQELS_HOME
NODE_UID=$(id -u)
NODE_GID=$(id -g)"
for name in hub a b; do
  CID=$(docker run -d --user "$(id -u):$(id -g)" -v "$CQELS_HOME:/opt/cqels:ro" -v "$PWD/run:/run/cqels" \
    -e CQELS_MCP_TRANSPORT=http -e CQELS_P2P_ENABLED=true -e CQELS_P2P_KEY_FILE="/run/cqels/$name.key" \
    eclipse-temurin:17-jre java -cp '/opt/cqels/cqels-mcp.jar:/opt/cqels/lib/*' \
    org.cqels.mcp.server.CqelsMcpServerLauncher)
  id=
  for _ in $(seq 1 60); do
    id=$(docker logs "$CID" 2>&1 | sed -nE 's/.*host started: peerId=([A-Za-z0-9]+).*/\1/p')
    [ -z "$id" ] || break
    sleep 1
  done
  if [ -z "$id" ]; then
    echo "node $name did not start:" >&2
    docker logs --tail 20 "$CID" >&2
    exit 1
  fi
  docker rm -f "$CID" >/dev/null
  CID=
  env_file="$env_file
$(tr '[:lower:]' '[:upper:]' <<<"$name")_ID=$id"
done
printf '%s\n' "$env_file" >.env
echo "Wrote .env. Next: docker compose up -d, then ./try.sh"
