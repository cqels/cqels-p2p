#!/usr/bin/env bash
# Plays the two agents against the running servers (./start.sh): the depot agent reports a charger fault and notes a
# repair; the dispatcher agent sees the fault in the depot's stream and reads the note from the depot's memory.
set -euo pipefail
MCP_PORT=${MCP_PORT:-3200}
WORK=$(mktemp -d)
trap 'rm -f "$WORK"/*; rmdir "$WORK"' EXIT

post() { # agent, JSON body — one MCP request
  local url=http://127.0.0.1:$((MCP_PORT + $1))/mcp session=()
  [ -f "$WORK/session$1" ] && session=(-H "Mcp-Session-Id: $(cat "$WORK/session$1")")
  curl -sS --fail-with-body --max-time 60 -D "$WORK/headers" -X POST "$url" -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' ${session[@]+"${session[@]}"} -d "$2"
}
connect() { # agent
  post "$1" '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"try","version":"1"}}}' >/dev/null
  tr -d '\r' <"$WORK/headers" | sed -nE 's/^[Mm][Cc][Pp]-[Ss]ession-[Ii]d: *//p' >"$WORK/session$1"
  post "$1" '{"jsonrpc":"2.0","method":"notifications/initialized"}' >/dev/null
}
call() { # agent, tool, JSON arguments — print the answer; a tool error goes to stderr and fails
  local out
  out=$(post "$1" '{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"'"$2"'","arguments":'"$3"'}}')
  case $out in *'"isError":true'*) echo "$2: $out" >&2; return 1 ;; esac
  echo "$out"
}
expect() { # text, what it shows, command... — repeat the command until its output has the text, 30 s at most
  local text=$1 what=$2 out=; shift 2
  for _ in $(seq 1 30); do
    out=$("$@" 2>&1) || true
    if grep -qF -- "$text" <<<"$out"; then echo "ok: $what"; return; fi
    sleep 1
  done
  echo "FAILED: $what. Last answer:" >&2; echo "$out" >&2; exit 1
}

DEPOT=1 DISPATCHER=2
C='https://covesa.global/charging#'
CHARGER='https://example.org/fleet/charger/north-3'
FAULTS=faults-$$
connect $DEPOT; connect $DISPATCHER

expect '\"connection\":\"LIVE\"' "the dispatcher agent follows the depot agent's event stream through the hub" \
  call $DISPATCHER p2p_status '{}'

# The dispatcher agent keeps a standing question over the depot's stream: which charger reports a fault?
# A standing question belongs to the MCP session that registered it, so each run names its own.
call $DISPATCHER register_stream_query '{"queryId":"'"$FAULTS"'","query":"SELECT ?charger FROM STREAM lv_events [NOW] WHERE { STREAM lv_events { ?e <'"$C"'charger> ?charger ; <'"$C"'status> <'"$C"'Fault> } }"}' >/dev/null

# The depot agent reports what its chargers do, keeps the fault in its own episodic memory, and notes the repair
# in its long-term memory.
call $DEPOT push_stream_events '{"stream":"depotEvents","events":[{"nquads":"<urn:fleet:event-1> <'"$C"'charger> <https://example.org/fleet/charger/north-1> .\n<urn:fleet:event-1> <'"$C"'status> <'"$C"'Busy> ."},{"nquads":"<urn:fleet:event-2> <'"$C"'charger> <'"$CHARGER"'> .\n<urn:fleet:event-2> <'"$C"'status> <'"$C"'Fault> ."}]}' >/dev/null
call $DEPOT record_event '{"subject":"'"$CHARGER"'","predicate":"'"$C"'reported","object":"Fault"}' >/dev/null
call $DEPOT store_memory '{"facts":[{"subject":"'"$CHARGER"'","predicate":"'"$C"'repairNote","object":"technician booked for 14:00"}]}' >/dev/null

expect 'charger/north-3' "the dispatcher agent's standing question caught the fault the depot agent reported" \
  call $DISPATCHER recall_memory '{"queryId":"'"$FAULTS"'"}'
expect 'technician booked' "the dispatcher agent asked the depot agent's long-term memory about that charger" \
  call $DISPATCHER p2p_query '{"peer":"depot","query":"SELECT ?note WHERE { <'"$CHARGER"'> <'"$C"'repairNote> ?note }"}'

# The depot agent's episodic memory holds the fault, but the depot lists only its long-term memory for peers.
expect 'memory/event/' "the depot agent's own episodic memory holds the fault" \
  call $DEPOT query '{"query":"SELECT ?e WHERE { GRAPH <cqels://memory/episodic> { ?e ?p <'"$CHARGER"'> } }"}'
expect ' rows=0 ' "the dispatcher agent cannot read the depot agent's episodic memory" \
  call $DISPATCHER p2p_query '{"peer":"depot","query":"SELECT ?e WHERE { GRAPH <cqels://memory/episodic> { ?e ?p <'"$CHARGER"'> } }"}'

call $DISPATCHER forget_stream_query '{"queryId":"'"$FAULTS"'"}' >/dev/null
