# Examples

`depot-fleet` and `agents` tell one story: a fleet operator with electric-vehicle depots. The depots sit behind
NAT, so each of them only dials a relay hub; no depot needs to be reachable from outside.

| Example | What it shows | Needs |
|---|---|---|
| [`two-nodes`](two-nodes/README.md) | The smallest setup: a hub and two MCP servers, one shared stream, one peer query. | Java, curl, the server jar |
| [`depot-fleet`](depot-fleet/README.md), `live` | **Cross-depot live analytics.** One depot queries another depot's charger stream on its own engine: a windowed aggregate, a join with a local stream, an event pattern. Then a depot found by profile, and a hub and a depot restart. | JDK, Maven |
| [`depot-fleet`](depot-fleet/README.md), `federated` | **Federated fleet query.** The head office asks one SPARQL query over its own graph, two depots and an HTTP SPARQL endpoint, and is refused what it may not read. | JDK, Maven |
| [`agents`](agents/README.md) | **AI agents sharing memory.** Two agents, each with its own CQELS memory server: one follows the other's event stream and reads the part of its memory the other allows. | Java, curl, the server jar |

`depot-fleet` embeds the engine and the plugin in plain Java programs, with no MCP server. It builds the plugin from
source, so it needs a checkout of this repository: the plugin zip holds its files but cannot build them. `two-nodes`
and `agents` run the CQELS MCP server with the plugin on its class path, and work from the zip too.

Every example checks itself: each step prints a line that starts with `ok:`, and the first step that fails ends the
run with an error. All ports are on 127.0.0.1.
