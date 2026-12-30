# Changelog

## 2.0.0-alpha.24

The first public release.

### Live views

- Share an engine stream with other nodes (`CQELS_P2P_LV_EXPORTS`). Subscribers receive a snapshot, then inserts,
  replacements and withdrawals in order. A subscriber that reconnects resumes, or takes a new snapshot.
- Limit what a shared stream keeps by record count, bytes and age.
- Push a subscribed stream into the local engine (`CQELS_P2P_LV_ENGINE_BRIDGE`) and run continuous queries over it.
- Find streams by profile through signed adverts (`CQELS_P2P_LV_INTEREST`), also behind a relay hub.
- `p2p_status` shows the state, counters, limits and credit window of every export and subscription.

### Peer queries

- The tool `p2p_query` asks a named peer a SPARQL query. The answer arrives whole or as an error, never cut short.
- The answering node limits who may ask, which graphs they read, and the size, time and number of queries.
- For programs that embed the engine with federation: `SERVICE <urn:cqels:peer:NAME>` asks a peer.

### Relay hub

- Nodes behind NAT connect through a hub over one outgoing TCP connection, encrypted end to end.
- The hub accepts only listed nodes (`CQELS_P2P_RELAY_ALLOW`) and limits what it buffers for slow receivers.

### Known limits

See [the deployment guide](docs/P2P_RELAY_DEPLOYMENT.md#6-limits).
