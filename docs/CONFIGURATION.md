# Settings

All settings are environment variables, read once at start. A value that is not valid stops the plugin from starting
and the log names the variable. Lists are comma-separated.

## Node

| Variable | Default | Meaning |
|---|---|---|
| `CQELS_P2P_ENABLED` | off | `true` turns the plugin on; otherwise it does nothing |
| `CQELS_P2P_LISTEN` | `/ip4/127.0.0.1/tcp/0` | listen address; the default accepts local connections only, on a free port |
| `CQELS_P2P_KEY_FILE` | none | the node's identity, created on first start; without it the PeerID changes on every start |
| `CQELS_P2P_PEERS` | none | peers to dial at start, each `<multiaddr>/p2p/<PeerID>` |

## Relay hub

| Variable | Default | Meaning |
|---|---|---|
| `CQELS_P2P_RELAY_HUB` | off | `true` makes this node a hub |
| `CQELS_P2P_RELAY_ALLOW` | empty | PeerIDs the hub serves; **empty serves any peer that can reach it** |
| `CQELS_P2P_RELAY_VIA` | none | hubs through which this node is reachable, each `<multiaddr>/p2p/<PeerID>` |
| `CQELS_P2P_RELAY_BUFFER_BYTES` | 1 MiB | what a hub holds per receiver before it pauses the sender; at least 65536; hub only |
| `CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES` | 212992 | kernel buffer of a node's connection to its hub, on both ends; 0 = kernel default; no lasting effect on macOS |

## Live views

| Variable | Default | Meaning |
|---|---|---|
| `CQELS_P2P_LV_EXPORTS` | none | streams to share: `<source>\|<stream>[\|<profile>[\|stream:<engine stream>[\|<retainMs>]]]` |
| `CQELS_P2P_LV_SUBSCRIBE` | none | streams to follow: `<multiaddr>/p2p/<PeerID>\|<source>\|<stream>` |
| `CQELS_P2P_LV_ENGINE_BRIDGE` | off | `true` pushes followed records into the engine stream `lv_<last segment of the stream IRI>` |
| `CQELS_P2P_LV_INTEREST` | none | profiles to follow wherever they are advertised: `<profile>` or `<profile>\|<filter kind>...` |
| `CQELS_P2P_LV_COMMUNITY` | `default` | which nodes exchange adverts |
| `CQELS_P2P_LV_POLICY_ACTIVE` | off | `true` treats an access policy as active: subscriptions are filtered by it, or refused if there is none |
| `CQELS_P2P_LV_FEED_QUEUE` | 10000 | elements waiting between the engine and an export; when full, elements are dropped and counted; at most 1000000 |

### Limits

Each is `CQELS_P2P_LV_<name>`. Reaching one is always reported or counted, never silent.

| Name | Default | Meaning |
|---|---|---|
| `MAX_SUBSCRIPTIONS` | 64 | subscriptions this node serves |
| `MAX_SUBSCRIPTIONS_PER_PEER` | 8 | of those, per peer |
| `MAX_BODY_BYTES` | 256 KiB | one record |
| `MAX_STATEMENTS` | 1000 | statements in one record |
| `MAX_EXPORT_RECORDS` | 100000 | records one shared stream holds |
| `MAX_EXPORT_BYTES` | 64 MiB | bytes one shared stream holds |
| `MAX_SNAPSHOT_RECORDS` | 100000 | records in one snapshot |
| `MAX_SNAPSHOT_BYTES` | 64 MiB | bytes in one snapshot |
| `MAX_VIEW_RECORDS` | 100000 | records a followed view holds |
| `LIVE_BUFFER_FRAMES` | 10000 | changes held while a snapshot installs |
| `LIVE_BUFFER_BYTES` | 64 MiB | bytes held while a snapshot installs |
| `CREDIT_WINDOW` | 256 | record frames sent before an acknowledgement is needed; the smaller of the two ends applies |
| `SEND_QUEUE_FRAMES` | 10000 | frames waiting for one subscriber |
| `SEND_QUEUE_BYTES` | 16 MiB | bytes waiting for one subscriber |
| `RETAIN_REVS` | half of `SEND_QUEUE_FRAMES` | changes kept so that a subscriber can resume; at most that half |
| `RETAIN_BYTES` | half of `SEND_QUEUE_BYTES` | bytes kept for the same purpose; at most that half |
| `HANDSHAKE_TIMEOUT_MS` | 10000 | time to answer a subscription; also the time a peer has to send its query |
| `HEARTBEAT_MS` | 5000 | heartbeat period |
| `STALE_MISSES` | 3 | missed heartbeats before a source is `STALE` |
| `SLOW_CONSUMER_MS` | 30000 | how long a subscriber may block before its session ends |
| `RANGE_MS` | 0 | event-time range of a followed view; 0 = no expiry |
| `LATENESS_MS` | 0 | how late a record may be |
| `LEASE_MS` | 300000 | how long an advert is valid; 5000 to 3600000 |
| `ADVERT_MAX_BYTES` | 16 KiB | one advert |
| `ADVERTS_PER_PEER_PER_MIN` | 12 | adverts accepted from one peer per minute; more when its lease is short |
| `MAX_TRACKED_PEERS` | 256 | advertising peers tracked |

## Peer queries

| Variable | Default | Meaning |
|---|---|---|
| `CQELS_P2P_QUERY_PEERS` | none | peers this node may ask, each `<name>=<multiaddr>/p2p/<PeerID>`; adds the tool `p2p_query` |
| `CQELS_P2P_QUERY_SERVE` | off | `true` answers queries; the next two lists are then required |
| `CQELS_P2P_QUERY_ALLOW` | none | PeerIDs that may ask |
| `CQELS_P2P_QUERY_GRAPHS` | none | graph IRIs they may read; `store_memory` writes to `cqels://memory/longterm` by default |
| `CQELS_P2P_QUERY_MAX_TEXT_BYTES` | 65536 | query text |
| `CQELS_P2P_QUERY_MAX_DEADLINE_MS` | 30000 | longest time granted |
| `CQELS_P2P_QUERY_MAX_RESPONSE_BYTES` | 8 MiB | largest answer |
| `CQELS_P2P_QUERY_MAX_CONCURRENT` | 8 | queries at once |
| `CQELS_P2P_QUERY_MAX_CONCURRENT_PER_PEER` | 2 | of those, per peer |
| `CQELS_P2P_QUERY_PER_PEER_PER_MIN` | 60 | queries one peer may start per minute |

The server's own settings (`CQELS_MCP_*`) are described in the
[CQELS4J documentation](https://github.com/cqels/CQELS4J/blob/master/mcp-server/README.md).
