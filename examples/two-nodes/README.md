# A hub and two nodes

```
 node A ──dials──▶ hub ◀──dials── node B
 shares yardObs                    follows it as lv_hw, asks A queries
```

A and B never connect to each other directly: both only dial the hub, as they would from behind NAT.

`CQELS_HOME` is a directory with `cqels-mcp.jar` and `lib/`, as in [Install](../../README.md#install).

## On your machine

Needs Java 17+ and curl. Uses the ports 3100 to 3102 and 4100 on 127.0.0.1; set `MCP_PORT` and `HUB_PORT` to change
them.

```bash
CQELS_HOME=/path/to/cqels ./start-local.sh
```

When it prints `Running`, in a second terminal:

```bash
./try.sh
```

Ctrl-C in the first terminal stops all three. Logs and keys are in `run/`.

## With Docker Compose

```bash
CQELS_HOME=/path/to/cqels ./init.sh
```
```bash
docker compose up -d
```
```bash
./try.sh
```
```bash
docker compose down
```

`init.sh` starts each node once to create its key, and writes the PeerIDs to `.env`. The compose network is
`10.77.0.0/24`; if you already use it, change it in `compose.yaml`.

## What happens

1. **Each node gets an identity.** Its PeerID comes from its key file. The hub lists A and B in
   `CQELS_P2P_RELAY_ALLOW`, and A lists B in `CQELS_P2P_QUERY_ALLOW`.
2. **A shares its stream `yardObs`** (`CQELS_P2P_LV_EXPORTS`). B follows it (`CQELS_P2P_LV_SUBSCRIBE`) and pushes it
   into its own engine as `lv_hw` (`CQELS_P2P_LV_ENGINE_BRIDGE`).
3. **`try.sh` registers a continuous query at B** for readings above 30, pushes 21 and 35 into A, and reads the result
   at B.
4. **`try.sh` stores a fact at A**, then B asks A for it with `p2p_query`. A answers only from the graph in
   `CQELS_P2P_QUERY_GRAPHS`.
