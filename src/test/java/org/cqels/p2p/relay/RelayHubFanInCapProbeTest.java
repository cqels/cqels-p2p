package org.cqels.p2p.relay;

import io.libp2p.core.Connection;
import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.transport.tcp.TcpTransport;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Measurement probe for the hub-wide cap: several receivers that read normally, each fed by many senders, through one hub at
 * the production limits ({@code new RelayHub(Set.of(), mark)}: the default hub-wide cap, 64 times the mark but at
 * least {@link RelayHub#HUB_CAP_FLOOR}, stall 5 s, drain 30 s, 64 reservations, 256 circuits, SO_RCVBUF 212,992 on
 * reserved connections). Every sender writes 64 KiB chunks while its hub connection is writable, for a fixed time.
 * It prints the figures and asserts only its own setup; whether the cap closed a receiver is in its RESULT lines
 * ({@code connectionsClosedForBuffer}, and each receiver's {@code open}). It was first run before the floor,
 * when the cap at the 64 KiB mark was 4 MiB. Off unless {@code -Dprobe.hubCap=true}: it runs for minutes and measures,
 * so it is not part of the build.
 *
 * <p>Shape forced by the hub's limits: 64 reservations cannot hold 3 receivers plus 72 reserved senders, so every
 * sender is its own node that dials through the hub without reserving (one TCP connection to the hub each, one
 * circuit each). Such a connection gets neither the hub's SO_RCVBUF nor the node's SO_SNDBUF: kernel
 * defaults on the sender side, unless {@code -Dprobe.senderBuffers=true} sets both from the test. With
 * {@code -Dprobe.reservedSenders=true} the senders reserve instead (only shapes within 64 reservations). The receivers
 * reserve, as in production.
 */
@EnabledIfSystemProperty(named = "probe.hubCap", matches = "true")
@Timeout(2400)
class RelayHubFanInCapProbeTest {

    private static final int CHUNK = 64 * 1024;
    private static final long DURATION_MS = Long.getLong("probe.durationMs", 20_000);
    private static final int RUNS = Integer.getInteger("probe.runs", 3);
    private static final int SENDERS = Integer.getInteger("probe.senders", 24);
    /** Senders reserve on the hub (as in production); only shapes within 64 reservations. Off: dial only. */
    private static final boolean RESERVED_SENDERS = Boolean.getBoolean("probe.reservedSenders");
    /**
     * Dial-only senders get, from the test, the socket buffers a reservation gives in production: SO_RCVBUF
     * {@link RelayHub#DEFAULT_SOCKET_BUFFER_BYTES} on the hub's end of the sender's connection, SO_SNDBUF of the same
     * size on the sender's end, both set after the handshake as production does. Off: kernel defaults.
     */
    private static final boolean SENDER_BUFFERS = Boolean.getBoolean("probe.senderBuffers");
    /** Every this many milliseconds the sampler adds a timeline line (0: none). */
    private static final long TIMELINE_MS = Long.getLong("probe.timelineMs", 0);

    private final List<Host> hosts = new ArrayList<>();
    private final Map<PeerId, HubRelayTransportTest.Sink> sinks = new ConcurrentHashMap<>();

    @Test
    void threeReceiversAtTheMinimumMark() throws Exception {
        runs("3x" + SENDERS + "@64KiB", 3, RelayHub.MIN_HIGH_WATER);
    }

    @Test
    void fourReceiversAtTheMinimumMark() throws Exception {
        runs("4x" + SENDERS + "@64KiB", 4, RelayHub.MIN_HIGH_WATER);
    }

    @Test
    void threeReceiversAtTheDefaultMark() throws Exception {
        runs("3x" + SENDERS + "@1MiB", 3, RelayHub.DEFAULT_HIGH_WATER);
    }

    /** Extra shapes on request: -Dprobe.receivers=N. */
    @Test
    @EnabledIfSystemProperty(named = "probe.receivers", matches = "\\d+")
    void nReceiversAtTheMinimumMark() throws Exception {
        int n = Integer.getInteger("probe.receivers");
        runs(n + "x" + SENDERS + "@64KiB", n, RelayHub.MIN_HIGH_WATER);
    }

    /** Writes the sink sequence in 64 KiB chunks on the stream's loop while the sender's socket is writable. */
    static final class Pump {
        final Channel stream;
        final Channel root;
        final AtomicLong written = new AtomicLong(1);   // byte 0 went first, to prove the circuit
        volatile boolean stopped;

        Pump(Stream s) {
            stream = HubRelayTransportTest.nettyOf(s);
            root = HubRelayTransportTest.root(stream);
        }

        void start() {
            stream.eventLoop().execute(this::run);
        }

        private void run() {
            while (!stopped && stream.isActive() && root.isWritable()) {
                long pos = written.get();
                byte[] b = new byte[CHUNK];
                for (int i = 0; i < CHUNK; i++) {
                    b[i] = (byte) ((pos + i) % 251);
                }
                stream.writeAndFlush(Unpooled.wrappedBuffer(b));
                written.addAndGet(CHUNK);
            }
            if (!stopped && stream.isActive()) {
                stream.eventLoop().schedule(this::run, 1, TimeUnit.MILLISECONDS);
            }
        }
    }

    private void runs(String config, int receivers, long mark) throws Exception {
        String cpus;
        try {
            cpus = Files.readAllLines(Path.of("/proc/self/status")).stream()
                    .filter(l -> l.startsWith("Cpus_allowed_list")).findFirst().orElse("?").replaceAll("\\s+", " ");
        } catch (IOException e) {   // no /proc outside Linux
            cpus = "?";
        }
        System.out.printf("probe-1660 config=%s availableProcessors=%d %s durationMs=%d runs=%d"
                + " reservedSenders=%b senderBuffers=%b%n", config, Runtime.getRuntime().availableProcessors(), cpus,
                DURATION_MS, RUNS, RESERVED_SENDERS, SENDER_BUFFERS);
        for (int run = 1; run <= RUNS; run++) {
            try {
                run(config, run, receivers, mark);
            } finally {
                stopAll();
            }
        }
    }

    private void run(String config, int run, int nReceivers, long mark) throws Exception {
        long setupStart = System.nanoTime();
        RelayHub relayHub = new RelayHub(Set.of(), mark);   // every other limit the production default
        long hubCap = RelayHub.defaultHubCap(mark);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        List<Host> receivers = new ArrayList<>();
        for (int i = 0; i < nReceivers; i++) {
            receivers.add(node(null, circuit(hub)));
        }
        Channel[] hubToB = new Channel[nReceivers];
        List<List<Pump>> pumps = new ArrayList<>();
        List<Channel> hubToSenders = new ArrayList<>();
        for (int i = 0; i < nReceivers; i++) {
            hubToB[i] = connection(hub, receivers.get(i));
            List<Pump> mine = new ArrayList<>();
            for (int s = 0; s < SENDERS; s++) {
                // dials through the hub; holds no reservation unless probe.reservedSenders (see the class comment)
                Host sender = RESERVED_SENDERS ? node(null, circuit(hub)) : node(null);
                mine.add(new Pump(sink(sender, receivers.get(i))));
                Channel hubToSender = connection(hub, sender);
                if (SENDER_BUFFERS && !RESERVED_SENDERS) {
                    hubToSender.config().setOption(ChannelOption.SO_RCVBUF, RelayHub.DEFAULT_SOCKET_BUFFER_BYTES);
                    connection(sender, hub).config().setOption(ChannelOption.SO_SNDBUF,
                            RelayHub.DEFAULT_SOCKET_BUFFER_BYTES);
                }
                hubToSenders.add(hubToSender);
            }
            pumps.add(mine);
        }
        List<Pump> all = pumps.stream().flatMap(List::stream).toList();
        List<HubRelayTransportTest.Sink> sinksOfB = receivers.stream().map(b -> sinks.get(b.getPeerId())).toList();
        assertEquals(nReceivers + (RESERVED_SENDERS ? nReceivers * SENDERS : 0), relayHub.reservations(),
                "the receivers (and, with probe.reservedSenders, the senders) hold the reservations");
        assertEquals(nReceivers * SENDERS, relayHub.circuits(), "one circuit per sender");
        assertTrue(relayHub.bufferedPeakBytes() < hubCap, "the setup did not reach the cap");
        long setupMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - setupStart);

        // written by the sampler thread only, read after it is joined
        long[] peakHeld = new long[nReceivers];
        long[] lastHeldOpen = new long[nReceivers];
        long[] closedAtNs = new long[nReceivers];
        Arrays.fill(closedAtNs, -1);
        long[] atPeakTotal = new long[nReceivers];
        long[] sampledPeakTotal = {0};
        long[] hubPeakAtNs = {0};
        long[] firstStallCloseNs = {-1};
        long[] firstCapCloseNs = {-1};
        int[] maxPaused = {0};
        long[] samples = {0};
        StringBuilder timeline = new StringBuilder();
        AtomicBoolean running = new AtomicBoolean(true);
        long start = System.nanoTime();
        Thread sampler = new Thread(() -> {
            long[] held = new long[nReceivers];
            long nextLine = 0;
            long lastHubPeak = 0;
            while (running.get()) {
                long total = relayHub.bufferedBytes();
                long t = System.nanoTime() - start;
                for (int i = 0; i < nReceivers; i++) {
                    held[i] = RelayHub.held(hubToB[i]);
                    peakHeld[i] = Math.max(peakHeld[i], held[i]);
                    if (hubToB[i].isActive()) {
                        lastHeldOpen[i] = held[i];
                    } else if (closedAtNs[i] < 0) {
                        closedAtNs[i] = t;
                    }
                }
                if (total > sampledPeakTotal[0]) {
                    sampledPeakTotal[0] = total;
                    System.arraycopy(held, 0, atPeakTotal, 0, nReceivers);
                }
                long hubPeak = relayHub.bufferedPeakBytes();
                if (hubPeak > lastHubPeak) {
                    lastHubPeak = hubPeak;
                    hubPeakAtNs[0] = t;
                }
                if (firstStallCloseNs[0] < 0 && relayHub.circuitsClosedForBuffer() > 0) {
                    firstStallCloseNs[0] = t;
                }
                if (firstCapCloseNs[0] < 0 && relayHub.connectionsClosedForBuffer() > 0) {
                    firstCapCloseNs[0] = t;
                }
                int paused = 0;
                for (Channel c : hubToSenders) {
                    if (!c.config().isAutoRead()) {
                        paused++;
                    }
                }
                maxPaused[0] = Math.max(maxPaused[0], paused);
                if (TIMELINE_MS > 0 && t >= nextLine) {
                    nextLine = t + TimeUnit.MILLISECONDS.toNanos(TIMELINE_MS);
                    StringBuilder l = new StringBuilder(String.format("probe-1660 TL t=%.0fms total=%d paused=%d"
                                    + " circuitsClosed=%d connectionsClosed=%d", t / 1e6, total, paused,
                            relayHub.circuitsClosedForBuffer(), relayHub.connectionsClosedForBuffer()));
                    for (int i = 0; i < nReceivers; i++) {
                        l.append(String.format(" B%d[pend=%d infl=%d rcvd=%d]", i, RelayHub.pending(hubToB[i]),
                                RelayHub.inFlight(hubToB[i]), sinksOfB.get(i).received.get()));
                    }
                    timeline.append(l).append('\n');
                }
                samples[0]++;
                try {
                    Thread.sleep(1);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }, "probe-1660-sampler");
        sampler.setDaemon(true);
        sampler.start();
        all.forEach(Pump::start);
        Thread.sleep(DURATION_MS);
        all.forEach(p -> p.stopped = true);
        long tookNs = System.nanoTime() - start;
        int hubCircuitsAtEnd = relayHub.circuits();
        running.set(false);
        sampler.join(5_000);
        if (sampler.isAlive()) {
            fail("the sampler did not stop");
        }

        System.out.print(timeline);
        StringBuilder per = new StringBuilder();
        for (int i = 0; i < nReceivers; i++) {
            long lost = pumps.get(i).stream().filter(p -> !p.stream.isActive()).count();
            long rcvd = sinksOfB.get(i).received.get();
            per.append(String.format(" | B%d peak=%d atPeakTotal=%d open=%b%s received=%d (%.2f MB/s)"
                            + " senderStreamsEnded=%d/%d", i, peakHeld[i], atPeakTotal[i], hubToB[i].isActive(),
                    closedAtNs[i] < 0 ? "" : String.format(" closedAt=%.0fms heldBeforeClose=%d",
                            closedAtNs[i] / 1e6, lastHeldOpen[i]),
                    rcvd, rcvd / (tookNs / 1e9) / 1e6, lost, SENDERS));
        }
        long senderConnsClosed = hubToSenders.stream().filter(c -> !c.isActive()).count();
        boolean inOrder = sinksOfB.stream().allMatch(s -> s.inOrder.get());
        long written = all.stream().mapToLong(p -> p.written.get()).sum();
        System.out.printf("probe-1660 RESULT config=%s run=%d mark=%d hubCap=%d hubPeakTotal=%d (at %.0fms)"
                        + " sampledPeakTotal=%d capReached=%b connectionsClosedForBuffer=%d (first at %s)"
                        + " circuitsClosedForBuffer=%d (first at %s) senderConnsClosed=%d"
                        + " maxSendersPausedAtOnce=%d/%d samples=%d setup=%dms pumped=%.0fms written=%d"
                        + " hubCircuits=%d/%d inOrder=%b reservationsAfter=%d%s%n",
                config, run, mark, hubCap, relayHub.bufferedPeakBytes(), hubPeakAtNs[0] / 1e6,
                sampledPeakTotal[0],
                relayHub.bufferedPeakBytes() >= hubCap || relayHub.connectionsClosedForBuffer() > 0,
                relayHub.connectionsClosedForBuffer(), ms(firstCapCloseNs[0]),
                relayHub.circuitsClosedForBuffer(), ms(firstStallCloseNs[0]), senderConnsClosed,
                maxPaused[0], hubToSenders.size(), samples[0], setupMs, tookNs / 1e6, written, hubCircuitsAtEnd,
                nReceivers * SENDERS, inOrder,
                relayHub.reservations(), per);
    }

    private static String ms(long ns) {
        return ns < 0 ? "-" : String.format("%.0fms", ns / 1e6);
    }

    /** Stops every host at once, bounded: one at a time, hosts with full buffers took minutes. */
    private void stopAll() {
        long t0 = System.nanoTime();
        List<CompletableFuture<?>> stops = new ArrayList<>();
        for (Host h : hosts) {
            try {
                stops.add(h.stop());
            } catch (RuntimeException ignored) {
                // best-effort cleanup
            }
        }
        try {
            CompletableFuture.allOf(stops.toArray(CompletableFuture[]::new)).get(60, TimeUnit.SECONDS);
        } catch (Exception e) {
            System.out.printf("probe-1660 teardown: not every host stopped within 60 s (%s)%n", e);
        }
        System.out.printf("probe-1660 teardown: %d hosts in %d ms%n", hosts.size(),
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0));
        hosts.clear();
        sinks.clear();
    }

    private Host node(RelayHub hub, String... listen) throws Exception {
        RelayProtocol relay = new RelayProtocol(hub);
        HubRelayTransport[] transport = new HubRelayTransport[1];
        HubRelayTransportTest.Sink sink = new HubRelayTransportTest.Sink();
        Host host = new HostBuilder()
                .keyType(KeyType.ED25519)
                .transport(u -> new TcpTransport(u), u -> transport[0] = new HubRelayTransport(u, relay))
                .protocol(relay, new HubRelayTransportTest.SinkBinding(sink))
                .listen(listen)
                .build();
        transport[0].setHost(host);
        hosts.add(host);
        sinks.put(host.getPeerId(), sink);
        host.start().get(30, TimeUnit.SECONDS);
        return host;
    }

    private static String circuit(Host hub) {
        return hub.listenAddresses().get(0).withP2P(hub.getPeerId()) + "/p2p-circuit";
    }

    private static Channel connection(Host from, Host peer) {
        List<Connection> c = from.getNetwork().getConnections().stream()
                .filter(x -> x.secureSession().getRemoteId().equals(peer.getPeerId())).toList();
        assertEquals(1, c.size(), "one connection from " + from.getPeerId() + " to " + peer.getPeerId());
        return HubRelayTransportTest.nettyOf(c.get(0));
    }

    /** A sink stream from {@code from} to {@code to} through the hub, proven by its first byte. */
    private Stream sink(Host from, Host to) throws Exception {
        Multiaddr addr = Multiaddr.fromString(to.listenAddresses().get(0).toString());
        Stream s = new HubRelayTransportTest.SinkBinding(null).dial(from, HubRelayTransport.peerOf(addr), addr)
                .getController().get(15, TimeUnit.SECONDS);
        HubRelayTransportTest.Sink sink = sinks.get(to.getPeerId());
        long before = sink.received.get();
        s.writeAndFlush(Unpooled.wrappedBuffer(new byte[]{0}));
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (sink.received.get() != before + 1) {
            if (System.nanoTime() > until) {
                fail("timed out waiting for the first byte through the circuit");
            }
            Thread.sleep(5);
        }
        return s;
    }
}
