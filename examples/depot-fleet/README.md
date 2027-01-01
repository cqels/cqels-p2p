# Depot fleet: the plugin embedded in Java programs

Two use cases in one small Java project. Each node is a Java program that builds a CQELS engine and starts the P2P
plugin on it; there is no MCP server.

```
 Depot North ──dials──▶ hub ◀──dials── Depot South
                         ▲
                         └──dials── Depot East, head office
```

## Run

Needs a JDK 17+, Maven 3.8+ and a checkout of this repository: the first run builds the plugin from its source,
and then the example, which takes a few minutes. The build writes only inside the checkout (the `target/`
directories and a generated `.flattened-pom.xml`), downloads libraries into your local Maven repository, and
installs nothing into it. The hub uses port 4200 on
127.0.0.1; set `HUB_PORT` to change it.

```bash
./run.sh live
```
```bash
./run.sh federated
```

Each run takes under a minute. Each node writes its log to `run/<name>.log`. After you change the code:

```bash
./run.sh build
```

## The plugin in your own program

```java
CQELSEngine engine = CQELSEngine.builder().id("north").withMemoryStore().build();
engine.start();
P2pPlugin plugin = new P2pPlugin();
plugin.initialize(engine, Map.of());   // starts the node if CQELS_P2P_ENABLED=true
...
plugin.close();
```

The plugin reads its settings from the `CQELS_P2P_*` environment variables of the process
([Settings](../../docs/CONFIGURATION.md)), so one process is one node. That is why each demo starts its nodes as
separate Java processes ([`Nodes.java`](src/main/java/org/cqels/examples/fleet/Nodes.java)).
[`EmbeddedNode.java`](src/main/java/org/cqels/examples/fleet/EmbeddedNode.java) is the embedding, and shows how to
read the node's status without an MCP server. `Nodes.java` starts each JVM with the three `--add-opens` options that
the server's command line in [Run a node](../../README.md#run-a-node) has.

The engine comes from `maven.cqels.org`. The plugin is not published there, so this project builds it from the
repository it sits in: [`../pom.xml`](../pom.xml) builds both.

## Use case 1: cross-depot live analytics (`./run.sh live`)

Depot North pushes the readings of its three chargers to its own engine stream, as it would with no peer. Its
settings share that stream:

```
CQELS_P2P_RELAY_VIA=<hub address>
CQELS_P2P_LV_EXPORTS=<source IRI>|<stream IRI>|urn:fleet:profile:charger-telemetry|stream:chargerObs|60000
```

Depot South follows it and turns the engine bridge on:

```
CQELS_P2P_RELAY_VIA=<hub address>
CQELS_P2P_LV_SUBSCRIBE=<hub address>/p2p-circuit/p2p/<North's PeerID>|<source IRI>|<stream IRI>
CQELS_P2P_LV_ENGINE_BRIDGE=true
CQELS_P2P_LV_INTEREST=urn:fleet:profile:charger-telemetry
```

North's stream then exists on South's engine as `lv_chargerObs`, and South's queries use it like any stream
([`SouthDepot.java`](src/main/java/org/cqels/examples/fleet/SouthDepot.java)):

- the average power of each of North's chargers over the last ten seconds (`[RANGE 10s]`, `GROUP BY`);
- a join of North's stream with South's own `arrivals` stream: a vehicle arrives at South nearly empty while North
  has a free charger with its connector, so it is sent on;
- an event pattern, `FILTER(SEQ(?e1 ; ?e2))`: a charger at North reports a fault, and the same charger is busy again
  afterwards.

Then three more acts:

- **Discovery.** Depot East starts and advertises the same profile. South names no address of East, only the profile
  in `CQELS_P2P_LV_INTEREST`, and follows East's stream by itself.
- **The hub restarts.** South's view of North goes `DISCONNECTED` and comes back `LIVE` without any action, and
  South's queries answer again.
- **North restarts.** South takes a new snapshot of North's stream (the generation changes), and its queries answer
  again.

```
ok: South follows North's charger stream through the hub
      VIEW north LIVE generation=g0d5f8a28f0d43321 engineStream=lv_chargerObs
ok: South's windowed query sees the load of North's chargers
      LOAD avgW=11000.0 charger=north-1
ok: South joins its own arrivals with North's stream: the empty vehicle goes to North's free charger
      REDIRECT charger=north-2 vehicle=EV-3K8
ok: South's event pattern sees a charger at North report a fault and work again
      FAULT-CLEARED match=PatternMatch{events=2, duration=504ms, ...}

Depot East comes online and advertises the same profile.
ok: South finds East's stream by its profile, with no setting that names East
      VIEW east LIVE generation=gec7e1b4b224d4261 engineStream=null

The hub restarts.
ok: South lost North
ok: South follows North again, by itself
ok: and South's queries answer again

Depot North restarts.
ok: South lost North
ok: South takes a new snapshot of North's stream: its generation has changed
ok: South's queries answer again
```

## Use case 2: federated fleet query (`./run.sh federated`)

The head office holds the vehicles that need charging. Each depot holds two graphs: its chargers and its staff. A
tariff endpoint on the web holds the price per kilowatt-hour at each depot
([`TariffEndpoint.java`](src/main/java/org/cqels/examples/fleet/TariffEndpoint.java), a stand-in for any SPARQL 1.1
endpoint).

One query joins all four sources and orders the answer by price
([`HeadOffice.java`](src/main/java/org/cqels/examples/fleet/HeadOffice.java)):

```sparql
SELECT ?vehicle ?charger ?price WHERE {
  ?vehicle fleet:needsCharging true ; charging:connector ?type .
  { SERVICE <urn:cqels:peer:north> { ?charger charging:connector ?type ; charging:status charging:Free ;
                                              charging:depot ?depot } }
  UNION
  { SERVICE <urn:cqels:peer:south> { ?charger charging:connector ?type ; charging:status charging:Free ;
                                              charging:depot ?depot }
    FILTER(BOUND(?charger)) }
  SERVICE <http://127.0.0.1:.../sparql> { ?depot fleet:pricePerKWh ?price }
}
ORDER BY ?price ?charger
```

```
PLAN 2 rows: vehicle=EV-3K8 charger=south-2 price=0.27 | vehicle=EV-3K8 charger=north-2 price=0.31
```

Only `EV-3K8` is in the answer. The other vehicle needs a Type2 connector, and the Type2 charger of each depot is
busy.

The `FILTER` matters only in the last step below: a `SERVICE SILENT` that fails gives one empty answer, and the
filter drops it.

Three parties decide what this query may reach:

- **The engine's federation settings** (`FederationSettings`) name the principal that may use `SERVICE` and every
  endpoint. Anything else is refused. A query may use `SERVICE` only inside `engine.federation().enter(...)`, which
  says who asks and until when.
- **The head office's node** names its peers: `CQELS_P2P_QUERY_PEERS=north=<address>,south=<address>`.
  `urn:cqels:peer:north` is the peer called `north`.
- **Each depot** answers only the head office's PeerID, and only from its charger graph:
  `CQELS_P2P_QUERY_SERVE=true`, `CQELS_P2P_QUERY_ALLOW=<head office's PeerID>`,
  `CQELS_P2P_QUERY_GRAPHS=<charger graph>`.

The demo then shows what is refused:

- the staff graph of a depot gives no rows, because the depot does not list it;
- a principal the settings do not enable is refused;
- an endpoint the settings allow but the node has no peer for is refused, and nothing is dialled;
- Depot South stops: the query fails, and the same query with `SERVICE SILENT` for South answers from North alone.

```
ok: Depot North holds a staff graph
ok: but it answers only from the graph it lists: the head office gets nothing from the staff graph
      STAFF 0 rows:
ok: A principal the settings do not enable is refused
      INTERN failed: SERVICE <urn:cqels:peer:north> refused: the principal may not federate (principal 'intern')
ok: A peer name the node does not declare is refused, and nothing is dialled
      WEST failed: SERVICE <urn:cqels:peer:west> refused: its transport does not admit it: it names no peer
      declared in CQELS_P2P_QUERY_PEERS; nothing was dialled (principal 'dispatcher')

Depot South stops.
ok: The same query now fails: South cannot be reached
      SOUTH-DOWN failed: SERVICE <urn:cqels:peer:south> failed: transient failure, code unreachable: ...
ok: With SERVICE SILENT for South, it answers from North alone
      SOUTH-SILENT 1 rows: vehicle=EV-3K8 charger=north-2 price=0.31
```

It ends with the node's counters per peer, from `p2p_status`: requests, answers, failures and bytes for each peer,
and how many requests named a peer the node does not know.

## Limits you will meet

- A stream found by profile gives a view and a status entry, but no engine stream: only a stream named in
  `CQELS_P2P_LV_SUBSCRIBE` can be queried (`engineStream=null` above).
- A shared stream is not stored. After North restarts, South's copy starts again from an empty snapshot.
- The settings come from the process environment, so one Java process holds one node.
- A depot limits how much a peer may ask: see `CQELS_P2P_QUERY_*` in [Settings](../../docs/CONFIGURATION.md).

## Files

| File | |
|---|---|
| `DepotWorld.java` | vocabulary, sample data, helpers to push readings |
| `EmbeddedNode.java` | the plugin on an engine, and its status |
| `Hub.java`, `Depot.java`, `SouthDepot.java`, `HeadOffice.java` | the nodes |
| `TariffEndpoint.java` | the HTTP SPARQL endpoint |
| `Nodes.java` | starts, stops and restarts nodes as child processes |
| `LiveAnalyticsDemo.java`, `FederatedQueryDemo.java` | the two runs |
