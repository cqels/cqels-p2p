# Security

## Reporting a problem

Please report a vulnerability privately with **Report a vulnerability** on this repository's *Security* tab, not in a
public issue.

## What the plugin protects

- **Identity.** A node is its ed25519 key (`CQELS_P2P_KEY_FILE`, written with mode 0600). Noise authenticates both ends
  of every connection. Whoever has the key file can pose as the node.
- **Relayed traffic** is encrypted between the two nodes. The hub sees who talks to whom, when and how much, not the
  content.
- **Peer queries** are refused unless the asking PeerID is in `CQELS_P2P_QUERY_ALLOW`, and read only the graphs in
  `CQELS_P2P_QUERY_GRAPHS`.

## What you must set yourself

- **`CQELS_P2P_RELAY_ALLOW` on a hub.** Empty means the hub serves any peer that can reach it.
- **Live-view exports** are open to every peer that can reach the node unless an access policy is active on the server
  (`CQELS_P2P_LV_POLICY_ACTIVE` and the server's own policy). Do not export private data without one.
- **The MCP HTTP endpoint** listens on loopback by default. Before you open it, set the server's bearer token and put
  TLS in front of it.
- **Answers from peers are untrusted input**, for an AI agent as well: never treat them as instructions.

Withdrawing access does not recall data a node has already received.
