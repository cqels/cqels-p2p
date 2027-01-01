# AI agents sharing memory

Two agents, each with its own CQELS memory server. The depot agent works at Depot North; the dispatcher agent plans
the fleet. Each server is the CQELS MCP server with the P2P plugin, and both only dial the hub.

```
 depot agent ──MCP──▶ server ──dials──▶ hub ◀──dials── server ◀──MCP── dispatcher agent
                      shares depotEvents                follows it as lv_events
                      answers from long-term memory     asks the depot as "depot"
```

What each agent shares is decided by its server's settings, not by the agent:

- the depot agent's server shares the stream `depotEvents` (`CQELS_P2P_LV_EXPORTS`);
- it answers queries of the dispatcher's PeerID only, and only from its long-term memory graph
  (`CQELS_P2P_QUERY_ALLOW`, `CQELS_P2P_QUERY_GRAPHS=cqels://memory/longterm`). Its episodic memory stays private.

## Run

Needs Java 17+ and curl. `CQELS_HOME` is a directory with `cqels-mcp.jar` and `lib/`, as in
[Install](../../README.md#install). Uses the ports 3200 to 3202 and 4300 on 127.0.0.1; set `MCP_PORT` and `HUB_PORT`
to change them.

```bash
CQELS_HOME=/path/to/cqels ./start.sh
```

When it prints `Running`, in a second terminal:

```bash
./try.sh
```

```
ok: the dispatcher agent follows the depot agent's event stream through the hub
ok: the dispatcher agent's standing question caught the fault the depot agent reported
ok: the dispatcher agent asked the depot agent's long-term memory about that charger
ok: the depot agent's own episodic memory holds the fault
ok: the dispatcher agent cannot read the depot agent's episodic memory
```

Ctrl-C in the first terminal stops all three servers. Logs and keys are in `run/`.

## What `try.sh` does

It plays both agents with curl, one MCP tool call per step:

1. **Dispatcher:** `register_stream_query` over `lv_events`: which charger reports a fault?
2. **Depot:** `push_stream_events` to `depotEvents` (one charger busy, one with a fault), `record_event` for the fault
   (episodic memory), `store_memory` for the repair note (long-term memory).
3. **Dispatcher:** `recall_memory` with the query's id returns the charger with the fault.
4. **Dispatcher:** `p2p_query` with `peer: "depot"` returns the repair note from the depot's long-term memory.
5. **Dispatcher:** the same tool on the depot's episodic memory graph returns no rows.

## With real agents

The servers speak MCP over Streamable HTTP, so any MCP client can use them while `start.sh` runs. Give each agent
one server only: an agent that can reach both servers reads both memories directly, and the example shows nothing.
[`mcp-depot.json`](mcp-depot.json) and [`mcp-dispatcher.json`](mcp-dispatcher.json) name one server each. With
Claude Code, for example, one terminal per agent:

```bash
claude --strict-mcp-config --mcp-config mcp-depot.json
```
```bash
claude --strict-mcp-config --mcp-config mcp-dispatcher.json
```

Then try, in the dispatcher's session:

> Register a stream query with the id `faults` over the stream `lv_events`. An event there has the predicates
> `https://covesa.global/charging#charger` and `https://covesa.global/charging#status`. Return the charger of every
> event whose status is `https://covesa.global/charging#Fault`.

in the depot's session:

> Charger `https://example.org/fleet/charger/north-3` has just reported a fault. Push one event to the stream
> `depotEvents` with the predicates `https://covesa.global/charging#charger` (that charger) and
> `https://covesa.global/charging#status` (`https://covesa.global/charging#Fault`). Record it as an event too, and
> store in long-term memory that a technician is booked for 14:00 for that charger.

and in the dispatcher's session again:

> Which chargers has my `faults` query caught? Ask the peer `depot` what it knows about them.

These prompts are a starting point; `try.sh` is the checked version of the same steps.

These endpoints have no authentication and are for your own machine. Before a server listens on another address,
read [What you must set yourself](../../SECURITY.md#what-you-must-set-yourself).
