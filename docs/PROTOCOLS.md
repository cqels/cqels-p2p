# Protocols

An overview. The Javadoc of the named classes has the exact rules. The protocols can change while CQELS is in alpha.

Every connection is TCP, encrypted and authenticated with Noise, and carries several streams with mplex.

| Protocol | Purpose | Class |
|---|---|---|
| `/cqels/lv/1.0` | live view: one stream per subscription | `LiveViewProtocol`, `LvFrame` |
| `/cqels/lv/adverts/1.0` | asks a peer for its current adverts | `AdvertProtocol` |
| gossipsub `cqels/p2p/lv/adverts/<community>` | signed adverts: which streams a node shares | `LiveViewDiscovery` |
| gossipsub `cqels/p2p/lv/solicit/<community>` | asks all providers to advertise again | `LiveViewDiscovery` |
| `/cqels/query/1.0` | one SPARQL query and its answer | `PeerQueryProtocol`, `QueryFrame` |
| `/cqels/relay/1.0.0` | connects two nodes through a hub | `RelayProtocol`, `RelayHub` |

## Live view

A frame is a 4-byte length, one ASCII header line of at most 1 KiB, and for records an N-Quads body.

1. The subscriber sends `SUBSCRIBE`; the provider answers `ACCEPT` or `REJECT` with a reason.
2. The provider sends the current records (`SNAP`, then `SNAP-END`). When a subscriber resumes and the provider still
   has the missing changes, it sends those instead.
3. Then come the changes: `INS` (insert), `REP` (replace), `WDR` (withdraw), and `FRONTIER` as a heartbeat with the
   event time reached.
4. The subscriber sends `ACK`. The provider sends at most one credit window of records ahead of it.
5. `GAP` ends a session that cannot continue without loss; the subscriber reconnects and takes a new snapshot.

Blank nodes never travel: the provider replaces each with an IRI from its own namespace.

## Peer query

The asker sends the request (`Q`). The provider answers with a header (`H`), body chunks (`B`) and an end frame with
totals (`E`), or with an error (`X`). An answer without its end frame is an error for the asker, never a short result.

## Relay

A node opens a control stream to the hub and sends `RESERVE`. To reach it, another node sends `CONNECT <PeerID>`; the
hub tells the first node (`INCOMING`), which answers with `ACCEPT` on a new stream. The hub then copies bytes between
the two streams. Both ends run Noise over them, so each verifies the other's PeerID and the hub sees ciphertext.

This is not libp2p's circuit relay v2. The implementation of that in jvm-libp2p 1.3.5 closes a relayed connection after
about 2 KiB.
