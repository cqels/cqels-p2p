# Relay hub: limits and measurements in detail

The long form of [section 6 of the deployment guide](P2P_RELAY_DEPLOYMENT.md#6-limits), with the measurements behind
it. All figures were measured during development on Linux loopback on one machine. They describe that setup, not a
real network, and are not performance promises.

- **Everything flows through the hub.** Node-to-node traffic between NAT'd nodes is relayed, never direct:
  jvm-libp2p has no hole punching. The hub's uplink bounds total throughput.
- **One hub is a single point of failure.** Configure several in `CQELS_P2P_RELAY_VIA` for redundancy.
- **The hub's bounds** are 64 reservations, 256 relayed connections (at most 32 opened by one node), 10 s for
  a target to answer (and for any relay stream to send its first line), 64 KiB buffered before it does, and
  60 s without a PING or any byte from a node, and not while the hub holds that node paused, before the node's
  reservation is dropped (see "A node whose hub connection is backed up" below). They are not configurable
  yet.
- **What the hub buffers for a slow receiver is bounded when the sender and the receiver are each directly
  connected to the hub.** On a hub that itself has `CQELS_P2P_RELAY_VIA` set, a node whose own connection to the hub
  is relayed is outside this bound, as a sender and as a receiver (see the item "On a hub that itself has
  `CQELS_P2P_RELAY_VIA` set" below, which also covers a hub without it). Bytes a receiver has not taken wait on
  the hub: first as frames handed to the receiver connection's event loop (in flight), then in that connection's
  outbound buffer.
  What the hub holds for a receiver connection counts both. Above `CQELS_P2P_RELAY_BUFFER_BYTES` (default 1 MiB,
  read on a hub only) held for one receiver connection, the hub stops reading the sending node's connection, and
  reads it again once the receiver holds less than half of that; TCP backpressure then reaches the sender. A sender
  connection paused for more than 5 s has every relayed connection it carries whose receiver still holds half the mark
  closed, whether or not one of that relayed connection's own forwards found its receiver over the mark, all in that one
  window, and is read again.
  A receiver that is merely slow at that moment, holding at least half the mark, loses
  its relayed connection too when its sender's connection stalls.
- **There is no per-receiver cap.** No relayed connection is closed because its receiver connection's outbound
  buffer is large. An earlier version closed one when that buffer reached four times the mark; it closed relayed
  connections to receivers that were reading normally when many senders fed them. On receivers that had stopped
  reading it was not seen to act: in a probe's 24 stopped-receiver runs on Linux loopback (2026-11-25, 64 KiB and
  1 MiB marks, at that ratio), every relayed connection closed was closed by the stall limit. That does not show
  it could never act on one. What bounds a receiver that stops reading while many senders feed it is the pause and
  the stall limit: each sender is stopped after the socket read in progress, and 5 s later every relayed
  connection on that sender's connection whose receiver still holds at least half the mark is closed, whether or not one
  of its own forwards found its receiver over the mark. The stall limit acts per sender connection and only on a sender
  connection the hub paused: a relayed connection on a sender connection the hub did not pause is not closed by it,
  whatever its receiver holds, and one on a paused sender connection is closed although it sent nothing, if its receiver
  holds half the mark. Until then the hub holds about the mark plus what each sender forwards from that last read. A
  node whose own connection to the hub is relayed is outside this, as a sender and as a receiver (next item).
- **On a hub that itself has `CQELS_P2P_RELAY_VIA` set, a node whose own connection to the hub is relayed is
  outside the buffer bound, as a sender and as a receiver.** On such a hub a node can reach the hub through
  the other hub; its connection on this hub is then a stream of this hub's own connection to the other hub, not a
  socket. The bound counts what the hub holds for a receiver's connection and pauses a sender's connection socket,
  and neither step bounds such a connection: the count sees only the frames in flight to it, and the pause cannot
  stop it as a sender. For a hub with `CQELS_P2P_RELAY_VIA` this is a known limit, not planned to change: a bound at the
  socket that carries such connections would be needed.
  - *A sender whose own connection is relayed is bounded only by the hub-wide cap.* The hub pauses a sender by no
    longer reading the sender's connection socket (`block` in `RelayHub.java`, which pauses only a socket). A sender
    whose own connection to the hub is relayed has no such socket on the hub, so it is never paused and the stall
    limit never runs for it.
    For a receiver that stops reading, what the hub holds for it from such a sender is then bounded only by the
    hub-wide cap (64 times the mark but at least 16 MiB; 64 MiB by default), at which the hub closes the receiver's
    connection.
    Measured: 67,171,860–67,172,924 bytes (67.2 MB) held for a stopped receiver connected directly (67,172,924 in
    eight of nine runs, 64,060 bytes over the cap because the cap is checked after each forward), 63 times the
    1,066,126–1,066,592 bytes held with both nodes connected directly, until the cap closed the receiver's connection
    4.0–8.2 s after the sender started. The cap came later with a slower sender: 4.0–6.2 s at 10.7–17.6 MB/s in the
    first six runs, 7.5–8.2 s at 7.8–8.8 MB/s in the last three.
  - *A receiver whose own connection is relayed is not bounded by this hub; it counts only the frames in flight to
    that receiver.* What the hub holds for a receiver's connection (`held` in `RelayHub.java`) is read on that
    connection's stream on this hub, whose write completes when the frame is handed to this hub's socket to the
    other hub. The bytes then wait in that socket's outbound buffer, which no rule of this hub reads: not the pause,
    not the stall limit, not the hub-wide cap. The count of frames in flight can still pass the mark and pause the
    sender. Measured: 93–186 MB queued on that socket, growing at 17.5–35.9 MB/s with the sender writing
    16.9–34.6 MB/s, while this hub counted at most 1,115,094 bytes (1.1 MB) for the receiver. That count passed the
    mark and paused the sender in five of the nine runs; no such pause lasted to the stall limit, and this hub closed nothing
    for buffering. What ended it was the other hub's own bound: the other hub, which holds the receiver's socket,
    paused this hub's socket 0.21–0.41 s after the sender started, and its stall limit (5 s, not configurable)
    closed the relayed connection carrying the receiver's connection at 5.22–5.42 s. The queue's peak was 5.2–6.2
    times the sender's rate in MB/s, close to the time until that close (from 0.2 s less to 0.8 s more, per run). What
    this hub queues for such a receiver therefore grows with the sender's rate and depends on the other hub ending the
    relayed connection. Where it does not, nothing on this hub bounds the queue: when the other hub runs a build from
    before the stall limit existed, or when the receiver reads slower than the sender sends but fast enough that
    none of the other hub's pauses lasts 5 s; the queue here then grows at the difference between the two rates (read
    from the code, not run).

  Measured on Linux loopback on one machine, with production limits on both hubs (1 MiB mark, 64 MiB hub-wide cap,
  5 s stall limit), one sender writing while writable and one receiver that never reads, nine runs per case on the
  same hub code (`RelayHubViaHubProbeTest`, off by default; 2026-12-18). The growth rate and the sender's rate are least-squares slopes of samples taken every 500 ms from 0.5 s
  to 5.0 s after the sender started. The queue grows with the sender's rate and the time to the cap falls with it,
  and that rate varied twofold between runs on the same machine: size from the rates rather than from the figures in
  MB, with the queue at 5.2–6.2 times the sender's rate in MB/s. Not measured: a receiver that is slow
  rather than stopped, several such connections sharing the socket between the hubs, a link between the hubs other
  than loopback, and another hub without the stall limit.

  *Not covered by this declaration: a hub without `CQELS_P2P_RELAY_VIA`.* Such a hub can hold a relayed connection to
  a node too, when it reached the node through another hub (for example through a `/p2p-circuit` address in its
  `CQELS_P2P_PEERS`) and the node's relay streams to it then reuse that connection. The same code path applies, so
  the same two limits follow (read from the code, not run). It was not measured.
- **The hub-wide cap closes whole receiver connections.** When the bytes held for all receivers together reach the
  hub-wide cap, 64 times the mark but at least 16 MiB, the hub closes the receiver connection holding the
  most, then the next, until the rest hold less than that. The 16 MiB floor is the 256 relayed connections times the
  64 KiB minimum mark; it applies to marks below 256 KiB, and at the default 1 MiB mark the cap is 64 MiB. The relayed
  connection whose forward reached the cap is not closed for it, unless its receiver's connection is one of those
  closed. The cap does not stop new relayed connections from being opened. The connection holding the most is not
  always a misbehaving one: it can be a healthy receiver at its plateau near the mark. Closing a node's connection
  also ends the relayed connections that node was sending on.
  - *At the default mark, a full hub whose receivers are all slow reaches the cap with nobody misbehaving.* 64
    receivers (the reservation limit), each holding the mark plus the plateau measured for one sender (17,367
    bytes over a 1 MiB mark, in the measured figures below), hold 64 × 1,065,943 bytes, about 68.2 MB, against a
    cap of 64 MiB (67.1 MB). The hub closes receiver connections until the rest hold less than the cap: by these
    figures two of them, since 63 still hold 67.15 MB. That needs every reserved node to be a receiver that is not
    draining at that moment. The totals are computed from the measured plateau; a full hub was not run.
  - *At the 64 KiB mark, the fan-in shapes re-measured with the floor did not reach the cap.* Measured on Linux
    loopback on one machine (2026-12-18, `RelayHubFanInCapProbeTest`, off by default): receivers that
    read and reserve, each fed by 24 senders that dial through the hub without reserving and write while writable for
    20 s, with the socket buffers a reservation gives set on the senders' connections by the test, every other
    limit the production one, coverage off (`-Dprobe.hubCap=true -Dprobe.senderBuffers=true -Djacoco.skip=true
    -DargLine=`). Before the floor, when the cap at the 64 KiB mark was 4 MiB, one reading receiver held at most
    1.25–1.64 MB unpinned (0.87–1.60 MB on 2 CPUs, 0.59–0.92 MB on 4). Three receivers stayed under the cap in every
    run (peaks 3.48–4.00 MB unpinned). Four reached it in 3 of 6 unpinned runs; on 2 CPUs five reached it in 2 of 3
    runs and six in 3 of 3; on 4 CPUs ten (240 relayed connections) reached it in 2 of 3. Each time the hub closed the
    connection of a receiver that was reading, with every relayed connection on it. With the floor in place (the same
    probe and machine, 3 runs each), no receiver connection was closed by the cap: four receivers unpinned held at
    most 5.25 MB together, six on 2 CPUs 5.33 MB, and ten on 4 CPUs 6.23 MB, against the 16 MiB cap. In two of those
    nine runs the stall limit closed relayed connections of receivers that were reading (6 of 144, and 71 of 240), a
    known limit of the stall rule, not the cap. Marks between 64 KiB and 256 KiB keep the 16 MiB cap and were not measured.
    At the 1 MiB mark three such receivers held at most 7.21 MB, against 64 MiB. These figures depend on the CPUs, on
    other load on the machine and on how the senders start together (before the floor, the unpinned runs reached the
    cap in their first 0.06–0.62 s); a real link was not measured.
- **The drain rule.** The hub also closes a receiver's own connection when, after one of its relayed connections
  was closed for buffering, the bytes in its outbound buffer reach no new low for 30 s. The watch ends the first time
  that buffer is empty; it starts again only when another relayed connection to that receiver is closed for
  buffering. The rule sees the hub's buffer, not the kernel's: a receiver draining so slowly that this figure does
  not move for 30 s is closed although it drains. A node whose connection was closed reserves again.
- **Configuration.** Of the buffer bounds only the mark is configurable, at least 65536 bytes; on a hub anything
  else makes the plugin fail its start when the configuration is read. On a node that is not a hub the variable is
  ignored with a warning, as `CQELS_P2P_RELAY_ALLOW` is. The hub-wide cap derives from the mark, with a 16 MiB floor.
  `CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES` (default 212,992) is the kernel socket buffer of each node's
  connection to the hub in the node-to-hub direction: the hub sets it as `SO_RCVBUF` on each node's connection
  when the node reserves, and each node as `SO_SNDBUF` on its hub connection when it reserves. It is read on the
  hub and on every node, and each end sets its own side; 0 leaves the kernel's default and its autotuning. Any
  value other than an integer from 0 to 2147483647 makes the plugin fail its start, on any node. The kernel clamps
  it to `net.core.rmem_max` (hub) and `net.core.wmem_max` (node). There is no lower bound: the kernel raises a very
  small value to its own minimum, and a small buffer limits what a node can send to the hub. The setting helps a
  paused subscriber only when the hub and the subscriber's node both run a version that has it, with it non-zero
  on both. See "Live-view `ACK`s from a node the hub pauses" below.
- **The cost of the total.** After every forwarded frame the hub sums what it holds for all receiver connections
  (`bufferedBytes`, called from `afterForward` in `RelayHub.java`): one pass over the receiver connections per
  forwarded frame, on the sender's event loop. It was not measured as a cost of its own; a total kept up to date
  incrementally is a possible follow-up.
- **Measured figures** (Linux loopback only, `HubRelayTransportTest`, three runs and one module run in each of two
  batches on the hub code before the hub-wide cap's eviction was serialized, except where the item says
  otherwise; each test prints its figures). Since then `closeLargestReceivers` closes the connections it chooses
  after its locked section and otherwise chooses the same ones; the figures were not measured again after that
  change. Separate verification runs of 2026-11-26, on the same machine and the same hub code as the batches
  and not part of either batch, gave values outside three of the ranges below; the items name
  them as "the separate verification runs":
  - one sender to one receiver that stops reading: 17,367 bytes over a 1 MiB mark in every run of the two
    batches; 17,116 bytes in one of the separate verification runs and 81,412 in another;
  - 24 senders to one receiver at the 64 KiB minimum mark, each sender writing 2 MiB in 1 KiB writes. The test
    first stops the receiver and fills its outbound buffer at the hub to four times the mark from the hub's own
    stream to it, then starts the senders, so every sender's first forward finds that buffer at four times the mark
    or more; then the receiver reads again. No relayed connection was closed and every byte arrived in order, in
    7.4–10.5 s after the test began filling, over 17 runs of the second batch: 9.6–10.5 s in five on 2 CPUs,
    7.5–9.4 s in five on 4 CPUs, 7.4–9.9 s in seven unpinned. The peak in the receiver's outbound buffer was
    267,616–268,906 bytes on 2 and 4 CPUs and 0.95–1.72 MB unpinned. With the earlier per-receiver cap put back,
    the test lost 4–24 relayed connections in each of nine runs (three each on 2 CPUs, 4 CPUs and unpinned), within
    0.31 s. An earlier shape of this test, which
    waited for that buffer to pass four times the mark while the receiver read, needed 15.1–27.4 s and failed once
    in six runs on 2 CPUs, its peak staying at 201,703 bytes;
  - 24 senders to one receiver that stops reading, at the 64 KiB minimum mark: up to 1.64 MB held for it, and
    every relayed connection closed by the stall limit (shortened to 1 s in the test), the first 1.1–1.8 s after
    the senders started (2.08 s in one of the separate verification runs);
  - eight stopped receivers, one sender each, at a 4 MiB hub-wide cap: 62–130 KB over; the longest stretch at or
    over the cap that the test's sampler (one sample per millisecond) saw was at most 7 ms (12 ms in one of the
    separate verification runs).

  The design bound behind these: each sender can add what it forwards from the socket read in progress when it is
  paused, at most one 64 KiB read plus the partial frames carried from the previous read (about three 64 KiB frames
  in all). That holds for senders whose relayed connection is a libp2p connection with Noise, as every cqels node's
  is: mplex itself allows frames of up to 1 MiB, so a peer writing its own large mplex frames can add more per read.
- **A node whose hub connection is backed up keeps its reservation.** A node's control stream and every
  relayed connection it carries share one TCP connection to the hub, so a `PING` or `PONG` waits behind every byte
  queued before it. Two cases:
  - *A node that reads slowly* (the reader) gets the hub's `PONG` only after the bytes queued for it. It now counts
    any byte from the hub as an answer, so it keeps its connection while those bytes arrive.
  - *A sender the hub throttles* (paused and resumed again and again because its receiver is slow) gets its `PING`
    to the hub only after its own data. The hub now keeps its reservation while, within 60 s, a `PING` arrived or
    any byte was read from the node's connection, or while the hub holds that connection paused now. While the
    node's `PING` is overdue the hub sends `PONG` unasked, so the node's own check passes too: at most one per 15 s,
    looked for every 5 s, so the first comes 30–35 s after the node's last `PING` reached the hub (or after it
    reserved) and later ones 15–20 s apart. The node sees at most 35 s between answers against its 40 s limit;
    those 5 s are the margin for a late timer on the hub (its watch runs on the event loop of the node's connection,
    not on a shared thread pool where blocking work elsewhere could hold it back, and re-arms after each look).

  The wire protocol is unchanged; a node of an older build takes the unasked `PONG` as an answer. What this costs:
  a hub that stops answering `PING` but keeps sending other bytes is no longer noticed by its nodes, and a node
  whose control logic is dead but which still sends data keeps its reservation. A node that dies while the hub
  holds it paused still loses its reservation: when its connection closes, as soon as the hub reads the close,
  which comes after the bytes the node's kernel had queued and after the hub's pause of it then ends (within the
  5 s stall limit); when it hangs with its connection open, 60–65 s after the last byte the hub reads from it, plus
  any delay of the hub's timer (64.35 s in one module run).
  Those queued bytes are bounded by the kernel buffers and are read at the receiver's rate. The hub's
  receive buffer for a reserved node and that node's send buffer to the hub are each
  `CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES` (212,992 bytes requested by default; `ss` showed 425,984 on the host
  measured, the kernel's doubling of its clamp); with the setting at 0 they are the kernel's own, here up to 6 MiB
  received at the hub plus 4 MiB sent by the node.

  Measured figures, all on Linux loopback on one machine with default kernel buffers (`tcp_rmem` max 6 MiB,
  `tcp_wmem` max 4 MiB), NIO and mplex, production timing (`PING` every 30 s, `PONG` limit 40 s, stall limit 5 s,
  control idle 60 s, 1 MiB mark), one sender and one receiver whose socket is read at a capped rate by the test.
  The three tests below pass 0 as the socket buffer to the hub's and the nodes' constructors (the
  kernel's buffers, as `CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES=0`), and these figures were not measured again at the
  default. Only the test of a sender that dies while paused needs that backlog: at the default size the hub read a
  hung sender's last byte 4.8 s after it hung (one run). The other two passed at the default size too, and keep the
  kernel's buffers so that they run the setup measured.
  They describe that setup, not a real link: the test's throttle leaves the backlog in the receiver's receive
  buffer, where a slow link leaves it in the hub's send buffer and the network.
  - Before the liveness rules above (probes of 2026-12-10, three runs per row): a receiver read
    at 120 KB/s, fed by a sender that writes only while writable, lost its own hub connection at 59.6–59.9 s: at
    least 6.3 MB were queued for it, its `PING`s reached the hub within 1 ms, and the hub's `PONG` waited behind the
    backlog. A receiver read at 350 KB/s got the hub's `PONG`s 23.8–27.7 s late and kept its connection by 2.3–6.2 s.
    A sender that ignores writability, to a receiver read at 350 KB/s, was paused 18–23 times (each pause just under
    the 5 s stall limit, the longest 4.6–4.8 s); its first `PING` never reached the hub, which dropped its
    reservation at 59.8–59.95 s, and the sender closed its connection 1–2 ms later. A sender that writes only while
    writable was paused for about 98.7 % of the run, its `PING`s reaching the hub 21.9–28.4 s late, and kept its
    connection; the first 60 s check passed by about 1.5 s in two of three runs.
  - With them (`HubRelayTransportTest`, eight runs on one machine, two of them on 2 CPUs, 100 s observed per
    test):
    - a receiver read through a 120 KB/s throttle, which reads about 120 KB/s while bytes are queued for it
      (inferred from the node-mutation runs and the 121–122 KB/s of the probe before the change), its throttle
      started 20 s after it reserved so that the hub's `PONG` to its 30 s `PING` waits behind the backlog (the
      `PING` itself is not held up: before the change it reached the hub within 1 ms): it kept the same hub
      connection in every run, two of its checks passing on bytes from the hub alone, and the hub never held fewer
      than both reservations. The stall rule closed the relayed connection 6.31–10.84 s after the start; the
      receiver then read the finite backlog already queued for it, 9.39–10.51 MB read over the 100 s in all
      (93.9–105.1 KB/s averaged over the 100 s: the backlog, not the throttle's rate). In one later run on the same
      code the backlog was smaller, 6.96 MB read over the 100 s: the receiver kept its connection with one check,
      not two, passing on bytes alone, and the stall rule closed the relayed connection at 6.38 s;
    - a sender that ignores writability, to a receiver read at 350 KB/s: the hub held the sender paused in
      98.6–98.9 % of the 20 ms samples, kept the same reservation throughout and credited 9 checks per run, and the
      sender kept its connection with no check passing on traffic alone. That those checks passed on the hub's
      unasked `PONG`s is inferred, not counted: the hub credited checks with no `PING` in 60 s, so it sent no
      solicited `PONG` then, and with the unasked `PONG` removed the sender dropped its connection (one run). No
      relayed connection or connection was closed;
    - two such senders, one of which hangs and one of which stops, each while the hub holds it paused: the hub read
      the hung sender's queued bytes for 23.6–28.5 s and dropped its reservation 60.6–62.7 s after the last of
      them; it read the stopped sender's for 22.3–28.3 s and dropped it at once in seven runs, and 4.05 s later in
      one run on 2 CPUs. That the last of those bytes had paused its socket in that run is inferred (read from the
      code and consistent with the figure): that run's test did not record the hub's pauses or resumes. The test
      now records when the hub last paused and last resumed the stopped sender's socket;
    - in the first two, the most the hub held for the receiver in a run was 1,066,371–1,164,628 bytes (the bound
      is the 1 MiB mark plus about 263 KB).

  Not measured: real links, tuned kernel buffers, read rates other than 120 KB/s and 350 KB/s, more than
  one relayed connection per sender, more than two senders, and a sender that writes only while writable, with
  these rules.
- **A receiver that drains slowly but steadily still loses its relayed connection.** The
  stall limit is unchanged: a sender connection paused for more than 5 s has every relayed connection it carries
  whose receiver still holds half the mark closed, whether or not one of that relayed connection's own forwards found
  its receiver over the mark, although that receiver is draining. With a receiver read at 120 KB/s and a sender
  that writes only while writable, it closed the relayed connection 6.44–6.49 s after the start (three runs;
  7.2 s on an earlier revision; 17.4–32.7 s at 120–300 KB/s with a sender that ignores
  writability). The hub sees the drain only in steps: what it held for that receiver stood at exactly 1,066,158
  bytes from 1 s to 6 s while the receiver read about 131 KB/s (inferred: the receiver drains the kernel buffers
  first, and the hub's buffer moves only when they have room), so a 5 s check cannot see such a receiver make
  progress. Bytes the hub had already handed to the sockets still arrive after the close; the application reopens
  the relayed connection if it needs one.
- **Live-view `ACK`s from a node the hub pauses wait at most about one pause.** A
  subscriber whose node also sends bulk data through the hub, to a receiver that is behind, is paused by the hub
  like any such sender, and its `ACK`s to the provider share that connection, so each `ACK` waits behind the
  node's data queued before it: in the node's send buffer and the hub's receive buffer, drained at the rate the hub
  forwards to the slow receiver. The hub therefore sets `SO_RCVBUF` on each reserved node's connection, and each node
  `SO_SNDBUF` on its hub connection, to `CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES` (default 212,992 bytes; see
  "Configuration" above). The two short buffers keep that queue short only when the node writes its bulk data only
  while its connection is writable, as cqels-p2p's own live-view exporter (`ExporterSession.drain` in
  `ExporterSession.java`) and peer-query server (`PeerQueryServer`'s `Output.body` in `PeerQueryServer.java`) do:
  data a node writes regardless waits in its Netty outbound buffer, which has no bound, ahead of the `ACK`, as
  before. Both ends are needed: with only the hub's buffer set, `LiveViewThroughPausedHubTest` (below) still got
  `GAP overflow` at 71.5–71.7 s, and with only the node's at 55.9–58.6 s (three runs each, 2,000-frame send queue).
  Those runs used an earlier version of the test, before its checks that the scenario held; the values they logged
  (the node paused in 98.5–98.9 % of the samples, the receiver read at 349,947–350,255 B/s, no circuit closed for
  buffering) meet those checks. Measured on Linux loopback on one machine, NIO and mplex, production timing, the provider
  adding 50 records/s, the subscriber's bulk data written only while its connection was writable and read at
  350 KB/s by the test's throttle, three runs of 310 s per row unless it says otherwise:
  - with the kernel's default buffers (the setting at 0, as in older versions; 2026-12-12), about 10 MB waited ahead of each `ACK` (`ss`: the node's send buffer up to about 4.18 MB, the
    hub's receive buffer for it up to about 6.03 MB). The longest `ACK` delay was 29.3–33.4 s (median
    25.6–28.9 s); the provider's send queue reached its 10,000-frame cap at 247.1–252.6 s and the subscriber got
    `GAP overflow`, in 3 of 3 runs. In one run the provider's 30 s slow-consumer timer, which each `ACK` restarts,
    came within 0.1 s of firing, so either limit can end such a subscription;
  - with the same size set by test hooks (every request, 256 KiB and 1 MiB included, read back
    as 212,992 bytes: the kernel's clamp, inferred), the longest `ACK` delay was 4.1–4.8 s, no `GAP` came, the
    provider's queue peaked at 76–106 frames, the subscriber stayed `LIVE` and `FRESH`, the slow-consumer timer's
    oldest age was at most 2.1 s and the node's `PING`s reached the hub within 4.4 s. The hub's buffer bounds held (at
    most 1,148,548 bytes held for the receiver, nothing closed for buffering), and no reservation or hub connection
    dropped;
  - at the defaults (2026-12-13, one run of `LiveViewThroughPausedHubTest`'s opt-in 310 s test:
    the setting at 212,992, read back as that on both sockets, a 10,000-frame send queue, a credit window of 256,
    and the receiver's kernel buffers bounded by the test, see the next item), the longest `ACK` delay was 4.36 s
    (median 2.10 s), no `GAP` came, the provider's queue peaked at 89 frames, and the subscriber stayed `LIVE` and
    `FRESH` with one session on each side. The hub held the node paused in 98.8 % of the 20 ms samples, each pause
    for at most 2.38 s, the receiver was read at 350 KB/s throughout, the hub's buffer bounds held (at most 1,134,220
    bytes held for the receiver, nothing closed for buffering), and no reservation or hub connection dropped. Three
    earlier runs (2026-12-12) with the receiver's buffers left to the kernel measured a longest `ACK` delay of
    4.37–4.82 s (median 2.15–2.19 s), a queue peak of 88–111 frames and the node paused in 98.4–98.7 % of the
    samples, with the same outcome;
  - `LiveViewThroughPausedHubTest` runs the same setup in CI with a 2,000-frame send queue for 120 s; without
    the short buffers it got `GAP overflow` at 50.7 s and 50.9 s (two runs). The test
    bounds the receiver's side, its `SO_RCVBUF` and the hub's `SO_SNDBUF` towards it, to 212,992 bytes. Left
    to the kernel's autotuning on loopback (the receiver's buffer grew to about 2.5 MB), they let the hub see the
    receiver drain only in steps of about 1.4 MB, so each pause lasted about 4 s (longest 4.78 s in one run of
    120 s, 4.97 s in one under CPU contention), and on a CI runner one passed the 5 s stall limit: the hub closed
    the subscriber's circuit to the receiver, which ended the scenario. Bounded, the longest pause was 2.37–2.39 s
    in every run logged, and the resubscription test (the setting at 0) got `GAP overflow` at 50.4 s in three runs.

  What remains:
  - *The hub's pause cycle.* While the hub holds the node's socket paused, it reads nothing from it, and then it
    reads the node's data queued ahead of an `ACK` at the rate it forwards to the slow receiver, so an `ACK` can
    still wait seconds: at most 4.36 s in the 310 s run above (pauses of at most 2.38 s), and 4.37–4.82 s in the
    three earlier runs (pauses of about 4 s; at most 4.78 s in one run of 120 s). A pause lasts less than the 5 s
    stall limit. A subscription keeps up while its credit window divided by the `ACK` delay is at least its record
    rate: 256 / 50 per s ≈ 5 s at the defaults, and the measured margin was 0.2–0.9 s with the test hooks, 0.18–0.63 s in
    the three earlier 310 s runs and 0.64 s in the later one. At a higher record
    rate, or a smaller window, the subscriber falls behind and can get `GAP overflow` as before. The lever is
    `CQELS_P2P_LV_CREDIT_WINDOW` on both ends (deployment guide, section 7, "Throughput and the credit window"): with the kernel's
    default buffers and a window of 2,048 (three runs of 310 s), no `GAP` came and the provider's queue
    peaked at 416–445 frames, though the `ACK` delays stayed at 29.1–29.7 s.
  - *The kernel's clamp.* A size above `net.core.rmem_max` (hub) or `net.core.wmem_max` (node) is cut to it: a
    larger buffer needs those raised on that host, and was not measured. 212,992 bytes is that clamp on the host
    measured, inferred from every larger request reading back as it (`/proc/sys/net/core` was not readable there).
    The size is set after the connection's handshake, so the TCP window scale chosen then stays; a run
    that set the hub's buffer before the handshake (on its listener, which accepted sockets inherit) measured the same
    `ACK` delays, longest 4.2–4.7 s against 4.1–4.8 s set after the reservation.
  - *No lower bound.* The kernel raises a very small value to its own minimum, and a small buffer limits what a
    node can send to the hub.
  - *No isolation by protocol.* The subscriber's own data to its provider still delays its `ACK`s to that provider.
  - *The cost.* The short buffers bound what a node can have in flight towards the hub, so over a link with a long
    round trip its throughput to the hub is about the buffer per round trip (212,992 bytes at 100 ms is about
    2.1 MB/s; computed, not measured). 0 restores the kernel's default and its autotuning.
  - *Only reserving nodes.* A node that dials through the hub without reserving on it gets neither buffer on that
    connection.
  - *Resubscription.* A subscriber that got `GAP overflow` subscribes again only once the queue in front of it is
    short: with the kernel's default buffers and its bulk data stopped after the `GAP`, it was `LIVE`
    again 26.3–33.2 s after the stop, with a fresh snapshot of 14,644–14,978 records; while the bulk data goes on,
    each dial times out after 10 s and is retried. `LiveViewThroughPausedHubTest` checks this with a 2,000-frame
    queue and the setting at 0: `LIVE` again 22.1–29.7 s after the stop in twelve runs, one of them
    on 2 CPUs, and 27.1–27.9 s in three runs with the receiver's buffers bounded,
    against a bound of 60 s.

  Not measured: real links, other kernels or operating systems, a buffer size other than 212,992 bytes, record
  rates other than 50/s, and more than one subscription, circuit or subscriber per node.
- **Many senders to one receiver: two measured limits.** Measured on Linux loopback on one machine, in a
  probe of 2026-11-25 on an earlier revision with its per-receiver cap switched off, which is the
  hub as it is now; senders write only while writable:
  - with 64 senders to one receiver that reads normally, the default mark and the 5 s stall limit, the stall limit
    closed 17, 3 and 0 of the 64 relayed connections in three runs, about 5 s after the senders started. With 24
    senders this was not seen (0 in 12 runs, at the default and the 64 KiB mark);
  - before the liveness rules above, a throttled sender's control PING could reach the hub too late, and the sender's
    hub connection was then closed (the hub logged that no PING arrived and dropped the sender's reservation; the
    sender logged that the hub stopped answering and closed its connection to the hub): 38–58 of 64 sender
    connections closed
    55–60 s after the start (default mark, 64 senders), and 17–23 of 24 at the 64 KiB mark with senders writing
    1 KiB at a time. The hub now counts a sender's traffic and its own pauses of that sender as liveness, and
    answers it unasked (the item "A node whose hub connection is backed up" above); this many-sender row was not
    measured again with them.

  Nothing was measured off loopback or with more than 64 senders.
- **The bound is per receiver connection, not per relayed connection.** Pausing a sender's connection stalls every
  relayed connection it carries, and one receiver connection's buffer is shared by every relayed connection to it.
- **`p2p_status.relayBuffer`** reports the bytes buffered now and at peak, the relayed connections closed for
  buffering (stall limit) and the receiver connections closed (hub-wide cap and drain rule). The bytes buffered do
  not include what queues for a node whose own connection to the hub is relayed: of that, only the frames in flight
  are counted (see the item "On a hub that itself has `CQELS_P2P_RELAY_VIA` set" above).
- **cqels nodes only.** The relay protocol is `/cqels/relay/1.0.0`, not libp2p circuit relay v2, so it does not
  work with go- or rust-libp2p relays.

