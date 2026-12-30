# Deploying a cqels-p2p relay hub

How to connect cqels nodes that sit behind NAT or firewalls on different networks through one node that is
reachable from outside.

```
 network A (NAT)            public host, TCP 80 open            network B (NAT)
 ┌──────────────┐           ┌──────────────────────┐            ┌──────────────┐
 │ node A       │──dials──▶ │ hub                  │ ◀──dials───│ node B       │
 │ RELAY_VIA=hub│           │ RELAY_HUB=true       │            │ RELAY_VIA=hub│
 └──────────────┘           └──────────────────────┘            └──────────────┘
          A ⇄ B traffic is spliced by the hub, encrypted end to end (Noise)
```

Every node, hub included, dials out or listens on one TCP port only. No node behind NAT needs a port forward.

## 1. What runs on each node

cqels-p2p is a plugin of the CQELS MCP server, loaded when its jar is on the server's classpath. Each node needs a
Java 17+ runtime and this layout, from the two downloads in the [README](../README.md#install):

```
/opt/cqels/cqels-mcp.jar     # cqels-mcp-<version>-shaded.jar, renamed
/opt/cqels/lib/*.jar         # the lib/ directory of cqels-p2p-<version>-plugin.zip
```

Both must have the same version. Keep `cqels-mcp.jar` first on the classpath.

Run the server with the HTTP transport. A stdio server belongs to the client that launched it, so it cannot
run unattended. The HTTP transport listens on `127.0.0.1:3000` by default, so it stays off the network unless
you change `CQELS_MCP_HTTP_HOST` (see the
[server's documentation](https://github.com/cqels/CQELS4J/blob/master/mcp-server/README.md)).

The launch command is the same on every node:

```bash
java --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED -cp '/opt/cqels/cqels-mcp.jar:/opt/cqels/lib/*' org.cqels.mcp.server.CqelsMcpServerLauncher
```

## 2. The hub

The hub is the node reachable from outside. Example systemd unit, `/etc/systemd/system/cqels-hub.service`:

```ini
[Unit]
Description=cqels relay hub
After=network-online.target
Wants=network-online.target

[Service]
User=cqels
WorkingDirectory=/opt/cqels
Environment=CQELS_MCP_TRANSPORT=http
Environment=CQELS_P2P_ENABLED=true
Environment=CQELS_P2P_RELAY_HUB=true
Environment=CQELS_P2P_LISTEN=/ip4/0.0.0.0/tcp/80
Environment=CQELS_P2P_KEY_FILE=/opt/cqels/hub.key
Environment=CQELS_P2P_RELAY_ALLOW=<PeerID of every node, comma-separated>
AmbientCapabilities=CAP_NET_BIND_SERVICE
ExecStart=/usr/bin/java --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED -cp /opt/cqels/cqels-mcp.jar:/opt/cqels/lib/* org.cqels.mcp.server.CqelsMcpServerLauncher
Restart=on-failure

[Install]
WantedBy=multi-user.target
```

- **The port.** Ports below 1024 need root or `CAP_NET_BIND_SERVICE`; the unit grants the capability.
  Nothing else may listen on that port: libp2p speaks its own protocol, not HTTP, so it cannot share port 80
  with a web server. Any port works if the firewall forwards it; port 80 is just the one most networks let out.
- **The identity.** `CQELS_P2P_KEY_FILE` is required in practice. The first start writes an ed25519 key there
  (owner-only, 0600); every later start loads it, so the hub keeps its PeerID. Without it the PeerID changes on
  every restart and every node's `CQELS_P2P_RELAY_VIA` goes stale. Back the file up; whoever holds it can pose
  as the hub.
- **The PeerID.** The start log prints it:
  `cqels-p2p host started: peerId=12D3KooW... listen=[/ip4/0.0.0.0/tcp/80/p2p/12D3KooW...]`.
- **The allowlist.** `CQELS_P2P_RELAY_ALLOW` is the PeerIDs the hub talks to at all. A connection from, or to,
  any other peer is closed right after the Noise handshake, before any stream opens: no gossip, no live view,
  no reservation, no relaying. That includes peers in the hub's own `CQELS_P2P_PEERS`. Empty serves any peer
  and lets any peer join gossip through the hub, reading every advert and publishing its own. On an
  internet-facing hub, set it.

## 3. A node behind NAT

Same layout and launch command. Its environment:

```ini
Environment=CQELS_MCP_TRANSPORT=http
Environment=CQELS_P2P_ENABLED=true
Environment=CQELS_P2P_KEY_FILE=/opt/cqels/node.key
Environment=CQELS_P2P_RELAY_VIA=/ip4/<hub public IP>/tcp/80/p2p/<hub PeerID>
```

- **The hub address.** Use the hub's public address as the other nodes dial it. The node advertises
  `<that address>/p2p-circuit/p2p/<its own PeerID>`, so a private or wildcard address there makes the node
  unreachable. Only `/ip4/` hub addresses have been tested.
- **More than one hub.** `CQELS_P2P_RELAY_VIA` takes a comma-separated list; the node keeps a reservation on
  each.
- **No static peers needed.** Gossip and live-view discovery run over the connection to the hub, so
  `CQELS_P2P_PEERS` can stay empty.
- **Discovery delay.** A consumer that joins after a provider has advertised publishes a solicit through the hub
  2 s after connecting. The provider re-advertises on its next tick, or within 10 s if it answered another
  solicit just before, so the consumer subscribes within seconds. This
  needs this version on the hub as well as on both nodes: an older hub does not relay solicits, and the
  consumer then waits for the provider's next renewal, up to half of `CQELS_P2P_LV_LEASE_MS` (150 s by default).
- **What the logs show.** `cqels-p2p relay: reserved on hub <hub> as <hub address>/p2p-circuit` once reserved.
  When the hub goes away, `reservation on hub ... closed — reserving again`; the node retries in the
  background (1 s, doubling up to 30 s) and needs no restart. When the connection stays up but the hub stops
  answering, `hub ... stopped answering — reconnecting`: the node drops that connection and reserves on a new one.
  The node also counts any byte from the hub as an answer, not only a `PONG`: the hub's `PONG` reaches a
  node that reads slowly only after every byte queued before it on the one connection, while those bytes show the
  hub is there. So a hub that stops answering `PING` but keeps sending other bytes is not noticed, and a hub that
  hangs is noticed 40–70 s after the last answer or byte the node reads, which for a slow reader can come well
  after the hub stopped: the node still reads the bytes the hub had queued before it hung. For example, a
  node whose kernel receive buffer holds the `tcp_rmem` maximum of 6 MiB and reads it at 120 KB/s drains it for
  about 50 s (inferred, not measured). The kernel counts its own overhead against that maximum, so less payload
  fits and the drain is shorter; the hung hub's own send buffer goes on draining to the node, which makes it longer.

Live-view settings work unchanged with relay addresses. For example, a node subscribing to a provider behind
another NAT:

```ini
Environment=CQELS_P2P_LV_SUBSCRIBE=/ip4/<hub IP>/tcp/80/p2p/<hub PeerID>/p2p-circuit/p2p/<provider PeerID>|<source IRI>|<stream IRI>
```

Or, with discovery, `CQELS_P2P_LV_INTEREST=<profile IRI>` on the consumer and
`CQELS_P2P_LV_EXPORTS=<source>|<stream>|<profile>` on the provider. Such an export is empty until something
writes to it; to export what is pushed to an engine stream, see section 7.

## 4. Order of first start

The hub's allowlist needs the nodes' PeerIDs, and the nodes need the hub's. So that the hub is never reachable
from outside without its allowlist:

1. Start the hub once on loopback only, `CQELS_P2P_LISTEN=/ip4/127.0.0.1/tcp/4001`, with its
   `CQELS_P2P_KEY_FILE`. The start writes the key; note the PeerID from the `host started` line and stop it.
2. Start each node with `CQELS_P2P_KEY_FILE` and `CQELS_P2P_RELAY_VIA`. A node starts fine while the hub is
   down. Note the PeerID from its `host started` line.
3. Set `CQELS_P2P_RELAY_ALLOW` on the hub to all of them and start it with its public listen address. The nodes
   reserve by themselves within 30 s.

Adding a node later is step 2, then adding its PeerID to the hub's allowlist and restarting the hub. Until the
hub allows a node, the node keeps retrying. It logs
`reservation on hub ... failed — retrying in the background` once, at the first failure; later retries log
at debug level only.

## 5. Checking it

- **The logs**, as above: `host started` on every node, `reserved on hub` on every node behind NAT.
- **`p2p_status`**, an MCP tool of the server. Its `relay` object reports:
  - on the hub: `"hub":true`, `hubReservations` (nodes reserved now) and `hubCircuits` (relayed connections
    now, including ones still waiting for their target);
  - on a node: `via` (hubs configured).

  The node's `listen` addresses include its `/p2p-circuit` address.
- **A failed start is not fatal to the server.** A malformed `CQELS_P2P_*` value makes the plugin fail its
  start (except a hub-only setting, `CQELS_P2P_RELAY_ALLOW` or `CQELS_P2P_RELAY_BUFFER_BYTES`, on a node that is
  not a hub: it is ignored with a warning); the MCP server logs the error and runs on without p2p. After a
  configuration change, look for the
  `host started` line.

## 6. Limits

The short form. [RELAY_MEASUREMENTS.md](RELAY_MEASUREMENTS.md) has the exact rules and the figures behind them; all
were measured on Linux loopback on one machine, none on a real network.

- **Everything flows through the hub.** Traffic between nodes behind NAT is relayed, never direct: there is no hole
  punching. The hub's uplink bounds the total throughput, and one hub is a single point of failure. Configure several
  in `CQELS_P2P_RELAY_VIA` for redundancy.
- **Fixed bounds of a hub:** 64 reservations and 256 relayed connections, at most 32 of them opened by one node. They
  are not configurable yet.
- **Liveness.** A hub drops a reservation after 60 s without a `PING` or any byte from the node, except while the hub
  itself holds that node paused. A node drops a hub it has read nothing from for 40 s; it checks every 30 s.
- **Slow receivers.** The hub stops reading a sender's connection while it holds more than
  `CQELS_P2P_RELAY_BUFFER_BYTES` (1 MiB) for the receiver, and reads it again below half of that. This stalls every
  relayed connection on that sender's connection.
- **A slow receiver can lose its relayed connection.** When a sender's connection stays paused for more than 5 s, the
  hub closes every relayed connection on it whose receiver still holds at least half the mark, even if that receiver is
  reading slowly but steadily. The application must open it again; live views do so by themselves.
- **Many senders to one receiver** can trigger the same rule with a receiver that reads normally. With 64 senders it
  closed 17, 3 and 0 of the 64 relayed connections in three runs. With 24 senders it closed none at the default mark
  in those runs, but at the 64 KiB mark, with several such receivers on one hub, it closed some in 2 of 9 later runs.
- **The hub-wide cap.** When the hub holds 64 times the mark (at least 16 MiB; 64 MiB by default) for all receivers
  together, it closes the receiver connection holding the most. That can be a healthy receiver. Size the hub's memory
  for this cap.
- **A hub behind another hub is not bounded the same way.** For a node whose own connection to the hub is relayed
  through another hub, the per-receiver bound does not apply: as a sender it is bounded only by the hub-wide cap, and
  what queues for it as a receiver is not bounded by this hub at all. Avoid setting `CQELS_P2P_RELAY_VIA` on a hub.
- **Bulk data next to a live view.** When a node both subscribes to a live view and sends bulk data through the hub,
  its acknowledgements wait behind that data, up to about 5 s in the runs measured. `CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES`
  (212,992 by default, set on both ends) keeps that wait short; 0 restores the kernel's own buffers. The price is a
  limit on what one node can have in flight to the hub, so its throughput over a long round trip is lower.
  On macOS the setting has no lasting effect: the kernel grows the receive buffer again as data arrives. Run hubs on
  Linux.
- **`p2p_status.relayBuffer`** on the hub reports the bytes held now and at peak, the relayed connections closed by the
  5 s rule (`circuitsClosed`) and the receiver connections closed (`connectionsClosed`).
- **cqels nodes only.** The relay protocol is `/cqels/relay/1.0.0`, not libp2p circuit relay v2, so it does not work
  with go- or rust-libp2p relays.

## 7. Sharing a stream

A provider can export an engine stream so that another node subscribes to it, through the hub, and runs
continuous queries over its own copy. The provider names the engine stream as the export's feed; the consumer
subscribes and turns on the engine bridge, which pushes every received record into a local engine stream
`lv_<last segment of the stream IRI>`.

On the provider:

```ini
Environment=CQELS_P2P_LV_EXPORTS=urn:example:source:yard-A|urn:example:source:yard-A/hw|urn:example:profile:hw|stream:yardObs
```

The fields are `<source IRI>|<stream IRI>|<profile IRI>|stream:<engine stream>[|<retainMs>]`; an entry whose
third field starts with `stream:` (in any case) and whose fourth does not, as when the profile is left out,
fails start. Data reaches `yardObs` the usual way: the MCP tools `create_stream` and `push_stream_events`, or a
stream source. If the stream does not exist when the engine has started, the plugin creates it.

On the consumer:

```ini
Environment=CQELS_P2P_LV_SUBSCRIBE=/ip4/<hub IP>/tcp/80/p2p/<hub PeerID>/p2p-circuit/p2p/<provider PeerID>|urn:example:source:yard-A|urn:example:source:yard-A/hw
Environment=CQELS_P2P_LV_ENGINE_BRIDGE=true
```

The consumer then has the engine stream `lv_hw`, created at start, so a continuous query can be registered over
it before the first record arrives, for example with the MCP tool `register_stream_query`:

```sparql
SELECT ?o ?v FROM STREAM lv_hw [NOW] WHERE { STREAM lv_hw { ?o <urn:p:result> ?v . } }
```

What to know:

- **One element, one record.** Each element pushed to the feed stream while the feed is attached is exported as
  one observation with the element's own event time, in push order. The feed reads the stream as pushed, before
  any stream processor, so statements a processor derives are not exported.
- **Only what is pushed after the engine started.** The feed attaches when the engine has started. On the
  stdio transport a tool call can run before that; an element pushed then reaches the provider's own queries
  but is not exported. The HTTP transport accepts clients only after the engine has started, so it is not
  affected. The same holds after the feed stream is removed and created again: the feed notices within about a
  second and attaches to the new stream, and an element pushed to it in between is neither exported nor counted.
- **A sliding window.** An export holds at most `CQELS_P2P_LV_MAX_EXPORT_RECORDS` records (100 000) and
  `CQELS_P2P_LV_MAX_EXPORT_BYTES` (64 MiB). Before either would be passed, the feed withdraws its oldest
  records (in the order they were exported), on every consumer too. With `retainMs` it also withdraws every
  record whose event time is more than that behind the newest event time the feed has exported, taken no later
  than the provider's clock (an element dated in the future is exported but does not withdraw the window),
  wherever the record sits: an element that arrives late is still exported, and is withdrawn right after if it is already past
  that limit. An element the exporter refuses on its own (see `rejected` below) is checked first and changes
  nothing: it withdraws no record and does not move the newest event time. A consumer that subscribes later
  receives exactly the retained window. These withdrawals reach the consumer's view only: the bridged engine
  stream `lv_<name>` is append-only, and nothing is pushed into it for a withdrawal (`LiveView.bridge`). A
  continuous query over `lv_<name>` therefore bounds what it reads with its own window (for example a `RANGE`
  over event time), not with the feed's retention.
- **`retainMs` reads event times as epoch milliseconds on the provider's clock.** On a stream whose stamps run
  ahead of that clock (microseconds or nanoseconds, or a simulation clock that runs ahead), the cut-off stays at
  the provider's clock and `retainMs` withdraws nothing: only the record and byte caps bound the window. Stamps
  behind the clock (seconds, a counter, replayed history) are still cut `retainMs` of their own units behind the
  newest. A provider clock that lags the source's by D keeps records up to D longer. An element dated in the
  future still moves the export's frontier (the time in `FRONTIER` heartbeats) to its own time; only the retained
  window is protected.
- **The engine is never slowed.** Elements wait for the feed in a queue of `CQELS_P2P_LV_FEED_QUEUE` elements
  (10 000). When it is full, whole elements are dropped, counted and logged as a warning (at most once every
  10 s). A dropped element is never exported, so subscribers are not sent a `GAP`: a fresh snapshot would hold
  nothing they lack. Watch `dropped` in `p2p_status` and raise the queue if it grows.
- **`p2p_status`** reports, per fed export, `"feed":{"stream":…,"state":…,"fed":n,"dropped":n,"rejected":n,"withdrawn":n}`.
  `state` is `waiting-for-engine`, `attached`, `detached` (the stream was removed, or it ended, completed or
  failed, without being removed; the feed never subscribes to an ended stream again, re-attaches when a stream of
  that name is created again, and never re-creates it) or `stopped`. `rejected` counts elements the exporter
  refused, such as one with a `cqels://` graph or a body over `CQELS_P2P_LV_MAX_BODY_BYTES`, and elements whose
  insert failed for another reason, such as a policy store that could not be read; such an insert may already
  have withdrawn the oldest record to make room.
- **An access policy withholds fed records unless it grants the wildcard.** Stream statements carry no access
  labels, so a fed record is unlabelled. With an active policy it is withheld (counted `withheld` in
  `exportCounters`) from every subscriber, unless the policy grants that subscriber's PeerID the wildcard `*`:
  such a subscriber receives the fed records like any unlabelled data. The exporter asks the policy about the
  subscriber's PeerID as its role (`LiveViewExporter`), and an unlabelled record is visible only to a role
  granted `*`. Every live-view export follows this rule; fed records cannot
  be given access labels.
- **Configured subscriptions only.** A source found through discovery (`CQELS_P2P_LV_INTEREST`) is not pushed
  into the engine bridge, so it cannot be queried this way.
- **A restart is a new generation.** After the provider restarts, consumers drop the old records and take a new
  snapshot, which starts empty: the export is not persisted.

### Throughput and the credit window

A subscription can follow only as many changes a second as its credit window lets through. The provider sends a
subscriber at most that many record frames (snapshot records, inserts, replaces and withdrawals) before the
subscriber acknowledges them (`ExporterSession.drain`).

- **The window in effect is the smaller of the two ends.** Each node sets its own with
  `CQELS_P2P_LV_CREDIT_WINDOW` (default 256 record frames). The subscriber asks for its value, and the provider
  grants the smaller of that and its own.
- **The subscriber acknowledges every half window** (`SubscriberSession.onFrame`): 128 frames at the default.
  Each acknowledgement travels back to the provider, through the hub when there is one, before the provider can
  send more. So the window bounds the rate to about one window per round trip.
- **At the record cap an observation costs at least two frames.** Once a fed export holds
  `CQELS_P2P_LV_MAX_EXPORT_RECORDS` records, each new element first withdraws the oldest one (`StreamFeed`): one
  insert and one withdrawal. An element can cost more. At the byte cap (`CQELS_P2P_LV_MAX_EXPORT_BYTES`) the feed
  withdraws as many of the oldest observations as the new one needs room for. With `retainMs`, at a cap or not,
  it also withdraws every observation more than that far behind the newest event time.
- **How it fails.** When changes come faster than the window lets through, they wait in the provider's send queue
  for that subscriber. Once more than `CQELS_P2P_LV_SEND_QUEUE_FRAMES` (10 000) frames wait, or their bodies exceed
  `CQELS_P2P_LV_SEND_QUEUE_BYTES` (16 MiB), the provider ends the
  session with `GAP overflow` (`ExporterSession.enqueue`) and counts it: `liveView.exportCounters` in the
  provider's `p2p_status` shows `"overflow:send-queue"` rising. The window can also end a session before the
  queue is full: when frames are pending and the window is at zero credit (or the stream or its connection is not
  writable) for `CQELS_P2P_LV_SLOW_CONSUMER_MS` (30 s), the provider ends it with `GAP overflow` as well, and
  `"overflow:slow-consumer"` rises (`ExporterSession.stalled`). On the subscriber, the subscription's `gaps` and
  `resyncs` counters rise and its `connection` leaves `LIVE`. It reconnects and takes a fresh snapshot of the
  export's current window, so an observation the export withdrew in the meantime never reaches the subscriber's
  view or its `lv_` stream. The first reconnect is immediate. If the new session ends before it has been `LIVE`
  for one heartbeat period (`CQELS_P2P_LV_HEARTBEAT_MS`, 5 s), the next reconnects wait a growing delay, up to
  5 s; after a session that stayed `LIVE` for at least that period, the next reconnect is immediate again
  (`LiveViewSubscriber`). While the rate stays high, the new session can end the same way. When the rate falls far
  enough for a new session's snapshot to complete, the subscription becomes `LIVE` again by itself. That takes
  more headroom than staying `LIVE` does: the snapshot's records share the window with the changes that arrive
  meanwhile (`ExporterSession.drain` sends them in turn), and those changes wait in the same send queue.
- **What the subscriber shows while it falls behind.** `coverage` `STALE` means nothing,
  neither a record nor a heartbeat, was heard from the source for `CQELS_P2P_LV_HEARTBEAT_MS` ×
  `CQELS_P2P_LV_STALE_MISSES`: 15 s by default (5 s × 3; `LiveView.checkStale` in `LiveView.java`). At zero credit
  no record comes and a heartbeat waits behind the queued records, so a subscriber that falls behind can go `STALE`
  and, when the next window releases those heartbeats, `FRESH` again (a record alone does not end `STALE`; a
  heartbeat does). `FRESH` after such a burst does not mean caught up: a heartbeat carries the newest revision when
  it was queued, so it cannot show how far behind the subscriber is. After
  `GAP overflow` the subscription is `DEGRADED`, then `DISCONNECTED` while its dials fail; it keeps its records,
  and its cursor is cleared, so the next session takes a fresh snapshot.
- **Reading the window.** In `p2p_status`, `liveView.limits` shows the node's own `creditWindow`,
  `sendQueueFrames` and `sendQueueBytes`, and each entry of `liveView.subscriptions` shows `creditWindow`, the
  window the provider granted in its latest acceptance (`null` before the first).
- **Raising it.** Set `CQELS_P2P_LV_CREDIT_WINDOW` on both the provider and the subscriber, then restart both:
  raising one end alone leaves the smaller value in effect.
- **What it costs.** A larger window lets more frames be in flight to each subscriber. Through a hub, frames a
  slow subscriber has not read yet wait in the hub's memory, within the hub's buffer bounds (see
  [Limits](#6-limits)), and in the kernel buffers on the way. Those bounds do not grow with the window: the hub
  holds up to about the hub-wide cap for all receivers together (64 times the mark but at least 16 MiB; 64 MiB by
  default), so size the hub's memory for that cap, whatever the window. The exception is a subscriber whose own
  connection to the hub is relayed, through another hub: what waits on the hub for it is outside the cap (see
  [Limits](#6-limits), the item "A hub behind another hub").

One measurement on one deployment (hub and both nodes on one 4-core host, one core per node, freshly started,
60 s per rate, one run each): with a window of 256, a subscriber received everything at 4 000 observations/s and
lost its session at 6 000; with 4 096 on both ends, it received everything at 6 000 and 7 000, the highest rate
tried. This is a single observation that shows the effect of the window, not a performance figure the module
promises: it makes none (see `LIMITATIONS` in `P2pService.java`).

## 8. Asking a peer

A node can put one SPARQL query to another node, directly or through the hub, with the MCP tool `p2p_query`.
The query runs on the answering node (the provider) over the graphs its operator lists, and the answer comes
back whole or not at all. Both sides are off by default.

On the provider:

```ini
Environment=CQELS_P2P_QUERY_SERVE=true
Environment=CQELS_P2P_QUERY_ALLOW=<PeerID of each node that may ask>,...
Environment=CQELS_P2P_QUERY_GRAPHS=urn:example:graph:shared,...
```

- **Who may ask** is the remote PeerID of the connection, which Noise authenticates, never anything in the
  request. A node not in `CQELS_P2P_QUERY_ALLOW` is answered `unauthorised` as soon as its stream opens; its
  query text is not read. Being allowed through the hub (`CQELS_P2P_RELAY_ALLOW`) grants nothing here.
- **What it may read** is the graphs in `CQELS_P2P_QUERY_GRAPHS`, and only those: they are both the default
  graph and the named graphs of every query, whatever its `FROM` or `FROM NAMED` says, so another graph is
  invisible to plain patterns, to `GRAPH ?g` and to `GRAPH <iri>`. Triples outside any graph are never read.
  Data written with `store_memory` is, by default, in `cqels://memory/longterm` and is shared only if that graph is listed.
- **Start fails** with serving on and either list empty, or with the access-policy graph
  (`cqels://memory/policy`) or a name RDF4J uses for triples outside any graph (`rdf4j:nil`, `sesame:nil`)
  listed.
- **What is refused:** an update or any text that is not a SPARQL query (`invalid`), any `SERVICE`, `SILENT` or
  not and whatever its endpoint (`service-refused`; nothing is fetched), and every query while an access policy is
  in force on the provider (`policy-active`; `unavailable` when the policy cannot be read).
- With serving off the protocol is not registered at all: a node that asks is told `unsupported`.

On the asking node, name each peer it may ask:

```ini
Environment=CQELS_P2P_QUERY_PEERS=yard=/ip4/203.0.113.10/tcp/80/p2p/<hub PeerID>/p2p-circuit/p2p/<provider PeerID>
```

Each entry is `<name>=<multiaddr>`, the address ending in the provider's `/p2p/<PeerID>`; a name is
`[A-Za-z0-9][A-Za-z0-9_-]*`. With at least one entry the server has the tool `p2p_query`, with the arguments `peer`
(a name from the list; an address is refused), `query`, and optionally `timeoutMs` (default 10 000) and `maxBytes`
(default 1 MiB; a value over 64 MiB is cut to it). The answer is the provider's body decoded as UTF-8, SPARQL JSON
results for SELECT and ASK, N-Triples for CONSTRUCT and DESCRIBE, then, as its last line,
`# peer=<PeerID> kind=<srj|nt> rows=<n> bytes=<n>`; `bytes` is checked against what arrived, `rows` is the
provider's own count. The body is the provider's data, not checked by the asking node, so it may itself contain a
line that looks like that one: read the last line. An `ERR` code that is not lower-case letters, digits and hyphens
is reported as `invalid`; an `ERR` reason is shown with each control character replaced by `?` and cut at 200
characters. A node that asks serves nothing unless `CQELS_P2P_QUERY_SERVE` is set too. Under an access policy on
the asking node the server denies `p2p_query` as it denies every plugin tool.

Bounds on the provider, each `CQELS_P2P_QUERY_<NAME>`, read only when `CQELS_P2P_QUERY_SERVE=true` (on any other
node a set value is ignored with a warning):

| Name | Default | |
|------|---------|-|
| `MAX_TEXT_BYTES` | 65 536 | longest query text |
| `MAX_DEADLINE_MS` | 30 000 | a longer `timeoutMs` is cut to it; past the deadline the answer is `timeout` |
| `MAX_RESPONSE_BYTES` | 8 MiB | with the asker's `maxBytes`, the smaller applies; past it the answer is `too-large` |
| `MAX_CONCURRENT` | 8 | queries evaluated at once, from all nodes |
| `MAX_CONCURRENT_PER_PEER` | 2 | queries evaluated at once for one node |
| `PER_PEER_PER_MIN` | 60 | queries one node may start in a minute |

Past a concurrency or rate bound the answer is `busy`; so is a query that finds every worker taken, and that one is
not counted against the node's rate. A query sent the instant the previous answer's `END` arrives can also be
answered `busy`: the node's slot is released when the evaluation thread ends, a moment after its last frame. On a
store other than the in-memory one (`rdfStorePath`), `timeout` is still sent at the deadline, but the evaluation
stops only at its next row; an ASK, or a step that yields no row, runs to its end and keeps its worker and the
node's slot until then. The
asking tool caps `timeoutMs` at 24 hours, the most any `MAX_DEADLINE_MS` can be. An answer that stops early, a stream reset included, is an
error on the asking side, never a shorter answer. `p2p_status` reports
`"query":{"serving":…,"allowed":…,"graphs":…,"peers":…,"served":…,"refused":{<code>:…},"requestTimeouts":…,"active":…}`.
`requestTimeouts` counts streams closed because their request was not complete in time; that time is the live-view
handshake timeout, `CQELS_P2P_LV_HANDSHAKE_TIMEOUT_MS` (default 10 000), not a `CQELS_P2P_QUERY_*` setting.

A peer in `CQELS_P2P_QUERY_PEERS` can also be the endpoint of a federated `SERVICE <urn:cqels:peer:<name>>`,
asked over the same protocol under this node's PeerID. The plugin registers that transport only on an engine whose
federation runtime is on (`CQELS_P2P_QUERY_PEERS` alone is not enough); otherwise `p2p_status` reports
`"serviceTransport":{"prefix":"urn:cqels:peer:","registered":false,"reason":…,…}`, the reason being, for an
engine built with federation off, `"the engine's federation status is OFF, not RUNTIME"`. The MCP server builds its
engine with the runtime, so there the transport is registered; its tools' queries still never reach it
(every tool query's `SERVICE` is refused), and only a servlet the embedder mounts that evaluates inside
`context.getEngine().federation().enter(...)` can ask a peer, for a principal and an endpoint the server's federation settings
(`CqelsMcpServerConfig.Builder.federation`) enable and name. The same object gives `refusedUndeclared` (endpoints that
name no declared peer, refused with nothing dialled) and, per declared peer, its PeerID and the counts `requests`,
`answered`, `transient`, `definitive`, `refused`, `interrupted`, `local` and `bytes`. An embedder that builds the
engine with federation sets up three things. It names each endpoint in its federation settings with
`FederationSettings.Endpoint.ofTransport("urn:cqels:peer:<name>")`. It declares `<name>` in
`CQELS_P2P_QUERY_PEERS`. And the provider must serve this node: `CQELS_P2P_QUERY_SERVE=true`, the graphs it answers
from in `CQELS_P2P_QUERY_GRAPHS`, and this node's PeerID in its `CQELS_P2P_QUERY_ALLOW`.
