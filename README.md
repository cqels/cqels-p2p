# CQELS P2P

Connects [CQELS](https://github.com/cqels/CQELS4J) nodes directly to each other. It is a plugin for the CQELS MCP
server, built on [jvm-libp2p](https://github.com/libp2p/jvm-libp2p).

License: MIT · Requires a Java 17+ runtime · Status: alpha

- **Live views.** One node shares an RDF stream; another subscribes, first gets the current records, then every
  change, and can run continuous queries over them.
- **Peer queries.** One node asks another a SPARQL query. The answering node decides who may ask and which graphs
  they may read.
- **Relay hub.** Nodes behind NAT or a firewall reach each other through one node with a public port. Traffic is
  encrypted end to end, so the hub sees only ciphertext.

Everything is off until you set `CQELS_P2P_ENABLED=true`.

## Install

You need two downloads of the **same version**:

1. the server, `cqels-mcp-2.0.0-alpha.24-shaded.jar`, from the
   [CQELS4J release](https://github.com/cqels/CQELS4J/releases/tag/v2.0.0-alpha.24);
2. the plugin, `cqels-p2p-2.0.0-alpha.24-plugin.zip`, from this repository's releases, or
   [built from source](#build-from-source).

Put them in one directory:

```bash
mkdir cqels
```
```bash
cp cqels-mcp-2.0.0-alpha.24-shaded.jar cqels/cqels-mcp.jar
```
```bash
unzip cqels-p2p-2.0.0-alpha.24-plugin.zip && cp -R cqels-p2p-2.0.0-alpha.24/lib cqels/lib
```

## Try it: a hub and two nodes

The example runs three servers on your machine. Node A shares a stream, node B follows it through the hub, and B asks
A a query.

```bash
CQELS_HOME=$PWD/cqels examples/two-nodes/start-local.sh
```

In a second terminal:

```bash
examples/two-nodes/try.sh
```

```
ok: B's live view of A's stream is connected through the hub
ok: B's continuous query found the hot reading pushed into A
ok: B asked A a SPARQL query and got the fact stored at A
```

[`examples/two-nodes`](examples/two-nodes/README.md) explains each step and has a Docker Compose version.

## Run a node

```bash
CQELS_P2P_ENABLED=true CQELS_MCP_TRANSPORT=http java --add-opens java.base/java.lang=ALL-UNNAMED --add-opens java.base/java.nio=ALL-UNNAMED --add-opens java.base/sun.nio.ch=ALL-UNNAMED -cp 'cqels/cqels-mcp.jar:cqels/lib/*' org.cqels.mcp.server.CqelsMcpServerLauncher
```

`java -jar cqels-mcp.jar` does not load the plugin: Java ignores `-cp` when `-jar` is used.

The server then has the tool `p2p_status`, and `p2p_query` once you name a peer in `CQELS_P2P_QUERY_PEERS`.

## Documentation

- [Deploying a relay hub](docs/P2P_RELAY_DEPLOYMENT.md): hub, nodes, sharing a stream, asking a peer, limits
- [Settings](docs/CONFIGURATION.md)
- [Protocols](docs/PROTOCOLS.md)
- [Compatibility](COMPATIBILITY.md) · [Changelog](CHANGELOG.md) · [Security](SECURITY.md)

## Known limits

- All traffic between nodes behind NAT goes through the hub. There is no hole punching.
- A hub can close the relayed connection of a receiver that reads slowly but steadily.
- A live view follows at most about one credit window of changes per network round trip (256 by default).
- A shared stream is not stored. After the sharing node restarts, subscribers start again from an empty snapshot.
- A live view is a copy of one node's stream, not a replicated store.

[The deployment guide](docs/P2P_RELAY_DEPLOYMENT.md#6-limits) has the details.

## Build from source

Needs a JDK 17+ and Maven 3.8+. The CQELS engine comes from `maven.cqels.org`, without an account.

```bash
mvn package -DskipTests
```

The zip is then `target/cqels-p2p-2.0.0-alpha.24-plugin.zip`. `mvn verify` also runs the tests, which start real nodes
on loopback and take about half an hour. Three of them need Linux and are skipped elsewhere.

## License

MIT, see [`LICENSE`](LICENSE). The zip also contains third-party libraries, listed in
[`THIRD-PARTY-NOTICES.md`](THIRD-PARTY-NOTICES.md).
