package org.cqels.p2p.relay;

import io.libp2p.core.Connection;
import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multiformats.Protocol;
import io.libp2p.transport.tcp.TcpTransport;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.socket.SocketChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.RepetitionInfo;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Measurement probe, off by default: the source of the figures in
 * {@code docs/RELAY_MEASUREMENTS.md} for a hub that itself has {@code CQELS_P2P_RELAY_VIA} set. It is not a
 * regression test: it asserts only its own setup, nothing about the hub's behaviour, and prints what it measures.
 *
 * <p><b>Topology.</b> Hub H2 reserves on hub H1, as a hub with {@code CQELS_P2P_RELAY_VIA=<H1>} does
 * ({@code P2pService} adds {@code <H1>/p2p-circuit} to its listen addresses), so a node can reach H2 through H1; that
 * node's own connection on H2 is relayed (a mux child channel of H2's socket to H1), and every relay stream the node
 * opens to H2 afterwards rides on it, because libp2p's {@code NetworkImpl.connect} reuses a connection it holds to the
 * peer (each run prints that it did). Both hubs use production limits (1 MiB mark, 64 MiB hub-wide cap, 5 s stall
 * limit, 30 s drain rule). The receiver R stops reading its own socket and never reads again; the sender S writes
 * 64 KiB chunks while its socket is writable. Each run is watched for 40 s; the run stops S itself if H2's socket to H1
 * holds 512 MiB or S has written 1 GiB. Three runs per case:
 * <ul>
 *   <li>{@link #senderOnARelayedConnection}: S reaches H2 through H1, R is direct on H2;</li>
 *   <li>{@link #receiverOnARelayedConnection}: R reaches H2 through H1 and reserves on H2 over that connection, S is
 *       direct on H2;</li>
 *   <li>{@link #bothDirect}, the control: S and R both direct on H2.</li>
 * </ul>
 * For each run it prints, every 500 ms and as peaks: what H2 counts ({@code bufferedBytes}, {@code held} for R), what
 * H2's socket to H1 holds in its outbound buffer and in the kernel, what H1 counts, and the first time of each pause
 * and close on either hub.
 *
 * <p><b>Figures recorded</b> (2026-12-18, Linux loopback on one machine, nine runs per case on the same hub
 * code; times from the start
 * of S; rates are least-squares slopes of the 500 ms rows from 0.5 s to 5.0 s):
 * <ul>
 *   <li>control: H2 held at most 1,066,126-1,066,592 bytes for R, paused S at 0.16-0.38 s, and its stall limit closed
 *       the relayed connection at 5.17-5.39 s;</li>
 *   <li>sender relayed: H2 held 67,171,860-67,172,924 bytes for R (67,172,924 in eight runs; 63 times the control),
 *       never paused S, its stall limit never ran, and the hub-wide cap closed R's connection at 4.0-8.2 s: at
 *       4.0-6.2 s with S writing 10.7-17.6 MB/s in the first six runs, at 7.5-8.2 s with 7.8-8.8 MB/s in the last
 *       three;</li>
 *   <li>receiver relayed: H2 counted at most 0.33 MB to 1,115,094 bytes for R (frames in flight) while 93-186 MB
 *       queued in the outbound buffer of its socket to H1, growing at 17.5-35.9 MB/s with S writing 16.9-34.6 MB/s.
 *       That count passed the mark and paused S in five runs; no rule of H2 closed anything. H1 paused H2's socket at
 *       0.21-0.41 s, and H1's stall limit closed the relayed connection carrying R's connection to H2 at
 *       5.22-5.42 s.</li>
 * </ul>
 *
 * <p>The queue grows with S's rate, which varied about twofold between runs: its peak was 5.2-6.2 times S's rate in
 * MB/s.
 *
 * <p><b>Running it.</b> It takes about 7 minutes (9 runs of 40 s plus setup and teardown), so it runs only when
 * {@value #PROPERTY} is {@code true}, as in {@code mvn test -Dtest=RelayHubViaHubProbeTest
 * -Dcqels.p2p.probe.viaHub=true} (surefire passes the property on to its fork).
 *
 * <p><b>Reflection.</b> It reads two private fields, for want of any other way: {@code stream} of jvm-libp2p's
 * {@code RelayTransport.ConnectionOverStream}, the relay stream a relayed connection was upgraded on (a library
 * class with no accessor for it; its channel is what {@code Splice.root()} returns for a stream on that connection);
 * and {@code receivers} of {@link RelayHub}, the set {@code bufferedBytes} sums, to print that H2's socket to H1 is not
 * in it (it has no accessor).
 */
@Timeout(150)
@EnabledIfSystemProperty(named = RelayHubViaHubProbeTest.PROPERTY, matches = "true")
class RelayHubViaHubProbeTest {

    /** Set to {@code true} to run the probe. */
    static final String PROPERTY = "cqels.p2p.probe.viaHub";

    private static final long MIB = 1024 * 1024;
    /** How long each run is watched after the sender starts. */
    private static final long WINDOW_MS = 40_000;
    /** The run's own bound: the sender stops when H2's socket to H1 holds this much in its outbound buffer. */
    private static final long QUEUE_BOUND = 512 * MIB;
    /** The run's own bound: the sender stops after writing this much. */
    private static final long WRITE_BOUND = 1024 * MIB;

    private final List<Host> hosts = new ArrayList<>();
    private final Map<PeerId, HubRelayTransportTest.Sink> sinks = new ConcurrentHashMap<>();

    @AfterEach
    void tearDown() {
        for (int i = hosts.size() - 1; i >= 0; i--) {
            try {
                hosts.get(i).stop().get(10, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // best-effort cleanup
            }
        }
    }

    private Host node(RelayHub hub, String... listen) throws Exception {
        RelayProtocol relay = new RelayProtocol(hub);
        HubRelayTransport[] transport = new HubRelayTransport[1];
        HubRelayTransportTest.Sink sink = new HubRelayTransportTest.Sink();
        Host host = new HostBuilder()
                .keyType(KeyType.ED25519)
                .transport(TcpTransport::new, u -> transport[0] = new HubRelayTransport(u, relay))
                .protocol(relay, new HubRelayTransportTest.EchoBinding(), new HubRelayTransportTest.SinkBinding(sink))
                .listen(listen)
                .build();
        transport[0].setHost(host);
        hosts.add(host);
        sinks.put(host.getPeerId(), sink);
        host.start().get(30, TimeUnit.SECONDS);
        return host;
    }

    private static RelayHub productionHub() {
        return new RelayHub(Set.of());   // 1 MiB mark, cap 64 x mark, stall 5 s, drain 30 s, SO_RCVBUF 212,992
    }

    private static Multiaddr tcp(Host h) {
        return h.listenAddresses().stream().filter(a -> !a.has(Protocol.P2PCIRCUIT)).findFirst().orElseThrow()
                .withP2P(h.getPeerId());
    }

    private static String circuit(Host hub) {
        return tcp(hub) + "/p2p-circuit";
    }

    private static List<Connection> connectionsTo(Host from, Host peer) {
        return from.getNetwork().getConnections().stream()
                .filter(c -> c.secureSession().getRemoteId().equals(peer.getPeerId())).toList();
    }

    private static Channel connection(Host from, Host peer) {
        List<Connection> c = connectionsTo(from, peer);
        assertEquals(1, c.size(), "one connection from " + from.getPeerId() + " to " + peer.getPeerId());
        return channelOf(c.get(0));
    }

    /**
     * A connection's channel: a TCP connection is its socket; a relayed one
     * ({@code RelayTransport.ConnectionOverStream}, not a Netty channel itself) is the relay stream it was upgraded
     * on, read from its private {@code stream} field.
     * That stream's channel is what {@code Splice.root()} returns for a stream on the relayed connection.
     */
    private static Channel channelOf(Connection c) {
        if (c instanceof io.libp2p.transport.implementation.P2PChannelOverNetty) {
            return HubRelayTransportTest.nettyOf(c);
        }
        try {
            java.lang.reflect.Field f = c.getClass().getDeclaredField("stream");
            f.setAccessible(true);
            return HubRelayTransportTest.nettyOf(f.get(c));
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("no stream under " + c.getClass(), e);
        }
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    /** Opens a relayed connection from {@code from} to hub {@code h2} through hub {@code h1}, proven by an echo. */
    private static void reachThrough(Host from, Host h1, Host h2) throws Exception {
        Multiaddr addr = Multiaddr.fromString(circuit(h1) + "/p2p/" + h2.getPeerId().toBase58());
        HubRelayTransportTest.Ctl ctl = (HubRelayTransportTest.Ctl) new HubRelayTransportTest.EchoBinding()
                .dial(from, h2.getPeerId(), addr).getController().get(15, TimeUnit.SECONDS);
        ctl.expected = 16;
        ctl.stream.writeAndFlush(Unpooled.wrappedBuffer(new byte[16]));
        ctl.echo.get(15, TimeUnit.SECONDS);
    }

    /** A sink stream from {@code from} to {@code to} through hub {@code hub}, proven by its first byte. */
    private Stream sink(Host from, Host hub, Host to) throws Exception {
        Multiaddr addr = Multiaddr.fromString(circuit(hub) + "/p2p/" + to.getPeerId().toBase58());
        Stream s = new HubRelayTransportTest.SinkBinding(null).dial(from, to.getPeerId(), addr).getController()
                .get(15, TimeUnit.SECONDS);
        HubRelayTransportTest.Sink sink = sinks.get(to.getPeerId());
        long before = sink.received.get();
        s.writeAndFlush(Unpooled.wrappedBuffer(new byte[]{0}));
        await(() -> sink.received.get() == before + 1, "the first byte through the circuit");
        return s;
    }

    /** Writes the sink sequence in 64 KiB chunks on the stream's loop while its socket is writable, until stopped. */
    static final class Pump {
        final Channel stream;
        final Channel root;
        final AtomicLong written = new AtomicLong(1);
        volatile String stopped;

        Pump(Stream s) {
            stream = HubRelayTransportTest.nettyOf(s);
            root = HubRelayTransportTest.root(stream);
        }

        void start() {
            stream.eventLoop().execute(this::run);
        }

        void stop(String why) {
            if (stopped == null) {
                stopped = why;
            }
        }

        /**
         * At most 16 chunks (1 MiB) per task, then yields the loop: a writer that never yields would keep the stream's
         * loop from reading, so a close from the hub would never be seen (the first probe run did that).
         */
        private void run() {
            int n = 0;
            while (n++ < 16 && stopped == null && stream.isActive() && root.isWritable()) {
                long pos = written.get();
                byte[] b = new byte[64 * 1024];
                for (int i = 0; i < b.length; i++) {
                    b[i] = (byte) ((pos + i) % 251);
                }
                stream.writeAndFlush(Unpooled.wrappedBuffer(b));
                written.addAndGet(b.length);
            }
            if (stopped == null && stream.isActive()) {
                if (root.isWritable()) {
                    stream.eventLoop().execute(this::run);
                } else {
                    stream.eventLoop().schedule(this::run, 1, TimeUnit.MILLISECONDS);
                }
            }
        }
    }

    /** The channels one case watches; null where the case has none. */
    record Topology(String name, RelayHub h1, RelayHub h2, Channel rRootOnH2, Channel sRootOnH2, Channel h2ToH1,
                    Channel h1ToH2, Channel h1ToR, Channel h1ToS, Channel stopped, Pump pump) {
    }

    /** Kernel queue of a loopback TCP socket from /proc/net/tcp: {tx_queue, rx_queue}, or {-1, -1}. */
    static long[] kernelQueue(Channel ch) {
        if (!(ch instanceof SocketChannel) || !(ch.localAddress() instanceof InetSocketAddress l)
                || !(ch.remoteAddress() instanceof InetSocketAddress r)) {
            return new long[]{-1, -1};
        }
        String local = String.format(":%04X", l.getPort());
        String remote = String.format(":%04X", r.getPort());
        for (String file : List.of("/proc/net/tcp", "/proc/net/tcp6")) {   // Java's sockets are dual-stack: tcp6
            try {
                for (String line : Files.readAllLines(Path.of(file))) {
                    String[] f = line.trim().split("\\s+");
                    if (f.length > 4 && f[1].endsWith(local) && f[2].endsWith(remote)) {
                        String[] q = f[4].split(":");
                        return new long[]{Long.parseLong(q[0], 16), Long.parseLong(q[1], 16)};
                    }
                }
            } catch (Exception e) {
                // not on Linux, or unreadable
            }
        }
        return new long[]{-1, -1};
    }

    private static boolean autoRead(Channel ch) {
        return ch == null || ch.config().isAutoRead();
    }

    private static long pending(Channel ch) {
        return ch == null ? -1 : RelayHub.pending(ch);
    }

    /**
     * Watches one run ({@link #observe}) and stops the pump however the watch ends, so that a {@code @Timeout}
     * interrupt does not leave it writing until {@code tearDown} stops the hosts.
     */
    private void watch(Topology t, int run) throws Exception {
        try {
            observe(t, run);
        } finally {
            t.pump().stop("watch ended");
        }
    }

    /** Watches one run for {@link #WINDOW_MS}, printing a row every 500 ms and the first time of each event. */
    private void observe(Topology t, int run) throws Exception {
        String tag = "[1577 " + t.name() + " run" + run + "]";
        System.out.printf("%s rRootOnH2=%s (socket? %b) sRootOnH2=%s (socket? %b) h2ToH1=%s%n", tag,
                t.rRootOnH2().getClass().getSimpleName(), t.rRootOnH2() instanceof SocketChannel,
                t.sRootOnH2().getClass().getSimpleName(), t.sRootOnH2() instanceof SocketChannel,
                t.h2ToH1() == null ? "-" : t.h2ToH1().getClass().getSimpleName());
        java.lang.reflect.Field rf = RelayHub.class.getDeclaredField("receivers");
        rf.setAccessible(true);
        Set<?> receivers = (Set<?>) rf.get(t.h2());
        System.out.printf("%s H2 tracks (receivers set, what bufferedBytes sums): rRootOnH2 %b, sRootOnH2 %b,"
                        + " H2's socket to H1 %b; set size %d%n", tag, receivers.contains(t.rRootOnH2()),
                receivers.contains(t.sRootOnH2()), t.h2ToH1() != null && receivers.contains(t.h2ToH1()),
                receivers.size());
        Map<String, Long> first = new java.util.LinkedHashMap<>();
        long peakHeldR = 0;
        long peakH2Buffered = 0;
        long peakH2ToH1 = 0;
        long peakH2ToH1Kernel = 0;
        long peakH1Buffered = 0;
        long peakH1ToR = 0;
        long peakInFlightR = 0;
        long peakDirect = 0;
        long start = System.nanoTime();
        long nextRow = 0;
        t.pump().start();
        while (true) {
            long ms = (System.nanoTime() - start) / 1_000_000;
            if (ms > WINDOW_MS) {
                break;
            }
            long heldR = RelayHub.held(t.rRootOnH2());
            long inFlightR = RelayHub.inFlight(t.rRootOnH2());
            long h2Buffered = t.h2().bufferedBytes();
            long h2ToH1 = t.h2ToH1() == null ? 0 : RelayHub.pending(t.h2ToH1());
            long h1Buffered = t.h1() == null ? 0 : t.h1().bufferedBytes();
            long h1ToR = t.h1ToR() == null ? 0 : RelayHub.held(t.h1ToR());
            long direct = PooledByteBufAllocator.DEFAULT.metric().usedDirectMemory();
            peakHeldR = Math.max(peakHeldR, heldR);
            peakInFlightR = Math.max(peakInFlightR, inFlightR);
            peakH2Buffered = Math.max(peakH2Buffered, h2Buffered);
            peakH2ToH1 = Math.max(peakH2ToH1, h2ToH1);
            peakH1Buffered = Math.max(peakH1Buffered, h1Buffered);
            peakH1ToR = Math.max(peakH1ToR, h1ToR);
            peakDirect = Math.max(peakDirect, direct);
            mark(first, "H2 paused sRoot", !autoRead(t.sRootOnH2()), ms);
            mark(first, "H2 paused its socket to H1", t.h2ToH1() != null && !autoRead(t.h2ToH1()), ms);
            mark(first, "H1 paused H2's socket", t.h1ToH2() != null && !autoRead(t.h1ToH2()), ms);
            mark(first, "H1 paused S's socket", t.h1ToS() != null && !autoRead(t.h1ToS()), ms);
            mark(first, "H2 circuit closed for buffer (stall)", t.h2().circuitsClosedForBuffer() > 0, ms);
            mark(first, "H2 connection closed for buffer (cap/drain)", t.h2().connectionsClosedForBuffer() > 0, ms);
            mark(first, "H1 circuit closed for buffer (stall)", t.h1() != null && t.h1().circuitsClosedForBuffer() > 0,
                    ms);
            mark(first, "H1 connection closed for buffer (cap/drain)",
                    t.h1() != null && t.h1().connectionsClosedForBuffer() > 0, ms);
            mark(first, "rRootOnH2 closed", !t.rRootOnH2().isActive(), ms);
            mark(first, "S stream closed", !t.pump().stream.isActive(), ms);
            mark(first, "H2 circuits 0", t.h2().circuits() == 0, ms);
            if (t.h2ToH1() != null && h2ToH1 >= QUEUE_BOUND) {
                t.pump().stop("queue bound: H2's socket to H1 held " + h2ToH1);
            }
            if (t.pump().written.get() >= WRITE_BOUND) {
                t.pump().stop("write bound: S wrote " + t.pump().written.get());
            }
            mark(first, "pump stopped by probe bound", t.pump().stopped != null, ms);
            if (ms >= nextRow) {
                nextRow += 500;
                long[] k = kernelQueue(t.h2ToH1());
                long[] kr = kernelQueue(t.stopped());
                peakH2ToH1Kernel = Math.max(peakH2ToH1Kernel, k[0]);
                System.out.printf("%s t=%5d ms S.written=%,d | H2: buffered=%,d heldR=%,d (pend %,d infl %,d)"
                                + " heldS=%,d sRootAutoRead=%b circuits=%d cClosed=%d connClosed=%d"
                                + " | H2->H1 sock: pend=%,d writable=%s kernel tx=%,d"
                                + " | H1: buffered=%,d heldR=%,d H2sockAutoRead=%b cClosed=%d connClosed=%d"
                                + " | R stopped sock kernel rx=%,d tx=%,d | pooledDirect=%,d%n",
                        tag, ms, t.pump().written.get(), h2Buffered, heldR, RelayHub.pending(t.rRootOnH2()),
                        inFlightR, RelayHub.held(t.sRootOnH2()), autoRead(t.sRootOnH2()), t.h2().circuits(),
                        t.h2().circuitsClosedForBuffer(), t.h2().connectionsClosedForBuffer(), h2ToH1,
                        t.h2ToH1() == null ? "-" : String.valueOf(t.h2ToH1().isWritable()), k[0], h1Buffered, h1ToR,
                        autoRead(t.h1ToH2()), t.h1() == null ? 0 : t.h1().circuitsClosedForBuffer(),
                        t.h1() == null ? 0 : t.h1().connectionsClosedForBuffer(), kr[1], kr[0], direct);
            }
            Thread.sleep(5);
        }
        t.pump().stop("window end");
        System.out.printf("%s SUMMARY peak H2.bufferedPeakBytes=%,d peak H2 bufferedBytes(sampled)=%,d"
                        + " peak heldR on H2=%,d (peak in flight %,d) peak H2->H1 outbound=%,d (kernel tx peak %,d)"
                        + " peak H1 buffered=%,d (peak H1.bufferedPeakBytes=%,d) peak H1 heldR=%,d S wrote=%,d"
                        + " pump stop=%s H2 cClosed=%d connClosed=%d H1 cClosed=%d connClosed=%d"
                        + " peak pooledDirect=%,d%n",
                tag, t.h2().bufferedPeakBytes(), peakH2Buffered, peakHeldR, peakInFlightR, peakH2ToH1,
                peakH2ToH1Kernel, peakH1Buffered, t.h1() == null ? 0 : t.h1().bufferedPeakBytes(), peakH1ToR,
                t.pump().written.get(), t.pump().stopped, t.h2().circuitsClosedForBuffer(),
                t.h2().connectionsClosedForBuffer(), t.h1() == null ? 0 : t.h1().circuitsClosedForBuffer(),
                t.h1() == null ? 0 : t.h1().connectionsClosedForBuffer(), peakDirect);
        first.forEach((k, v) -> System.out.printf("%s EVENT %6d ms  %s%n", tag, v, k));
    }

    private static void mark(Map<String, Long> first, String event, boolean holds, long ms) {
        if (holds) {
            first.putIfAbsent(event, ms);
        }
    }

    /** Case 1: the sender reaches H2 through H1 (relayed connection on H2); the receiver is direct on H2, stopped. */
    @RepeatedTest(3)
    void senderOnARelayedConnection(RepetitionInfo info) throws Exception {
        RelayHub relayHub1 = productionHub();
        RelayHub relayHub2 = productionHub();
        Host h1 = node(relayHub1, "/ip4/127.0.0.1/tcp/0");
        Host h2 = node(relayHub2, "/ip4/127.0.0.1/tcp/0", circuit(h1));
        await(() -> relayHub1.reservations() == 1, "H2 to reserve on H1");
        Host r = node(null, circuit(h2));
        await(() -> relayHub2.reservations() == 1, "R to reserve on H2");
        Host s = node(null);
        reachThrough(s, h1, h2);
        Stream stream = sink(s, h2, r);
        Channel sRootOnH2 = connection(h2, s);
        Topology t = new Topology("case1-sender-relayed", relayHub1, relayHub2, connection(h2, r), sRootOnH2,
                connection(h2, h1), connection(h1, h2), null, connection(h1, s), connection(r, h2),
                new Pump(stream));
        System.out.printf("[1577 %s run%d] S->H2 connections=%d (S's channel to H2 %s, its socket is to H1: %b)%n",
                t.name(), info.getCurrentRepetition(), connectionsTo(s, h2).size(),
                connection(s, h2).getClass().getSimpleName(),
                HubRelayTransportTest.root(sRootOnH2) == t.h2ToH1());
        t.stopped().config().setAutoRead(false);
        watch(t, info.getCurrentRepetition());
    }

    /**
     * Case 2: the receiver reaches H2 through H1 (it reserves on H2 over that relayed connection) and stops reading
     * its one socket, the one to H1; the sender is direct on H2.
     */
    @RepeatedTest(3)
    void receiverOnARelayedConnection(RepetitionInfo info) throws Exception {
        RelayHub relayHub1 = productionHub();
        RelayHub relayHub2 = productionHub();
        Host h1 = node(relayHub1, "/ip4/127.0.0.1/tcp/0");
        Host h2 = node(relayHub2, "/ip4/127.0.0.1/tcp/0", circuit(h1));
        await(() -> relayHub1.reservations() == 1, "H2 to reserve on H1");
        Host r = node(null);
        reachThrough(r, h1, h2);
        r.getNetwork().listen(Multiaddr.fromString(circuit(h2))).get(15, TimeUnit.SECONDS);
        await(() -> relayHub2.reservations() == 1, "R to reserve on H2 over its relayed connection");
        Host s = node(null);
        Stream stream = sink(s, h2, r);
        Channel rRootOnH2 = connection(h2, r);
        Topology t = new Topology("case2-receiver-relayed", relayHub1, relayHub2, rRootOnH2, connection(h2, s),
                connection(h2, h1), connection(h1, h2), connection(h1, r), null, connection(r, h1),
                new Pump(stream));
        System.out.printf("[1577 %s run%d] R->H2 connections=%d (R's channel to H2 %s), R's root socket is to H1;"
                        + " rRootOnH2's socket is H2's socket to H1: %b%n", t.name(), info.getCurrentRepetition(),
                connectionsTo(r, h2).size(), connection(r, h2).getClass().getSimpleName(),
                HubRelayTransportTest.root(rRootOnH2) == t.h2ToH1());
        t.stopped().config().setAutoRead(false);
        watch(t, info.getCurrentRepetition());
    }

    /** Case 3, the control: sender and receiver both direct on one hub (H2 reserves on nothing); receiver stopped. */
    @RepeatedTest(3)
    void bothDirect(RepetitionInfo info) throws Exception {
        RelayHub relayHub2 = productionHub();
        Host h2 = node(relayHub2, "/ip4/127.0.0.1/tcp/0");
        Host r = node(null, circuit(h2));
        await(() -> relayHub2.reservations() == 1, "R to reserve on H2");
        Host s = node(null);
        Stream stream = sink(s, h2, r);
        Topology t = new Topology("case3-both-direct", null, relayHub2, connection(h2, r), connection(h2, s),
                null, null, null, null, connection(r, h2), new Pump(stream));
        t.stopped().config().setAutoRead(false);
        watch(t, info.getCurrentRepetition());
    }
}
