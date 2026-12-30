# Third-party notices

`cqels-p2p` is released under the MIT License ([`LICENSE`](LICENSE)). The plugin jar contains only this project's
own classes. The release zip also contains the unmodified libraries below, so that the plugin runs next to the CQELS
MCP server jar. The licence texts are in [`licenses/`](licenses/).

| Library | Version | Licence | Text |
|---|---|---|---|
| `io.libp2p:jvm-libp2p` | 1.3.5-RELEASE | Apache-2.0 or MIT; used under Apache-2.0 | `Apache-2.0.txt` |
| `tech.pegasys:noise-java` | 22.1.0 | MIT and Apache-2.0 | `noise-java-MIT.txt`, `Apache-2.0.txt` |
| `com.github.multiformats:java-multibase` | v1.1.1 | MIT | `java-multibase-MIT.txt` |
| `org.bouncycastle:bcprov-jdk18on`, `bcpkix-jdk18on`, `bcutil-jdk18on` | 1.78.1 | Bouncy Castle Licence (MIT) | `bouncycastle-MIT.txt` |
| `com.google.protobuf:protobuf-java` | 3.25.5 | BSD-3-Clause | `protobuf-BSD-3-Clause.txt` |
| `com.google.protobuf.nano:protobuf-javanano` | 3.0.0-alpha-5 | BSD-3-Clause | `protobuf-BSD-3-Clause.txt` |
| `org.jetbrains.kotlin:kotlin-stdlib` | 1.6.21 | Apache-2.0 | `Apache-2.0.txt` |
| `org.jetbrains.kotlinx:kotlinx-coroutines-core-jvm` | 1.6.4 | Apache-2.0 | `Apache-2.0.txt` |
| `org.eclipse.rdf4j:rdf4j-queryresultio-sparqljson` | 5.3.3 | EDL-1.0 (BSD-3-Clause) | `rdf4j-EDL-1.0.txt` |
| `io.netty:netty-*` (12 jars) | 4.2.10.Final | Apache-2.0 | `Apache-2.0.txt`, `netty-NOTICE.txt` |
| `io.netty:netty-tcnative-classes` | 2.0.76.Final | Apache-2.0 | `Apache-2.0.txt` |

The build and the tests also use libraries that are not distributed here, among them JUnit (EPL-2.0). The CQELS
server lists its own third-party libraries.
