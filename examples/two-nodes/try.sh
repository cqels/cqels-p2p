#!/usr/bin/env bash
# Uses the running example: pushes an event into node A and reads it at node B, then B asks A a SPARQL query.
set -euo pipefail
MCP_PORT=${MCP_PORT:-3100}
WORK=$(mktemp -d)
trap 'rm -f "$WORK"/*; rmdir "$WORK"' EXIT

post() { # node, JSON body — one MCP request
  local url=http://127.0.0.1:$((MCP_PORT + $1))/mcp session=()
  [ -f "$WORK/session$1" ] && session=(-H "Mcp-Session-Id: $(cat "$WORK/session$1")")
  curl -sS --fail-with-body --max-time 60 -D "$WORK/headers" -X POST "$url" -H 'Content-Type: application/json' \
    -H 'Accept: application/json, text/event-stream' ${session[@]+"${session[@]}"} -d "$2"
}
connect() { # node
  post "$1" '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"try","version":"1"}}}' >/dev/null
  tr -d '\r' <"$WORK/headers" | sed -nE 's/^[Mm][Cc][Pp]-[Ss]ession-[Ii]d: *//p' >"$WORK/session$1"
  post "$1" '{"jsonrpc":"2.0","method":"notifications/initialized"}' >/dev/null
}
call() { # node, tool, JSON arguments — print the answer; a tool error goes to stderr and fails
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

A=1 B=2
connect $A; connect $B

expect '\"connection\":\"LIVE\"' "B's live view of A's stream is connected through the hub" call $B p2p_status '{}'
call $B register_stream_query '{"queryId":"hot","query":"SELECT ?o ?v FROM STREAM lv_hw [NOW] WHERE { STREAM lv_hw { ?o <urn:example:celsius> ?v } FILTER(?v > 30) }"}' >/dev/null
call $A push_stream_events '{"stream":"yardObs","events":[{"nquads":"<urn:example:obs-1> <urn:example:celsius> \"21\"^^<http://www.w3.org/2001/XMLSchema#integer> ."},{"nquads":"<urn:example:obs-2> <urn:example:celsius> \"35\"^^<http://www.w3.org/2001/XMLSchema#integer> ."}]}' >/dev/null
expect 'urn:example:obs-2' "B's continuous query found the hot reading pushed into A" call $B recall_memory '{"queryId":"hot"}'

call $A store_memory '{"facts":[{"subject":"urn:example:yard-A","predicate":"urn:example:city","object":"Berlin"}]}' >/dev/null
expect 'Berlin' "B asked A a SPARQL query and got the fact stored at A" \
  call $B p2p_query '{"peer":"yard","query":"SELECT ?c WHERE { <urn:example:yard-A> <urn:example:city> ?c }"}'

# so that this script can run again on the same servers
call $B forget_stream_query '{"queryId":"hot"}' >/dev/null
