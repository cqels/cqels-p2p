# Compatibility

`cqels-p2p` has the same version number as the CQELS engine it was built and tested with.

| cqels-p2p | CQELS engine and MCP server | Java |
|---|---|---|
| 2.0.0-alpha.24 | 2.0.0-alpha.24 | 17+ |

- **Use the same version of the plugin and the server.** Other combinations are not tested.
- **Use the same version on the hub and on every node.** While CQELS is in alpha, a release may change behaviour or
  protocols; the changelog says so.
- **libp2p.** The transport is TCP with Noise and mplex, from jvm-libp2p 1.3.5. The relay protocol is CQELS's own, so
  go-libp2p and rust-libp2p relays do not work with it.
