package org.cqels.p2p.relay;

import io.libp2p.core.Connection;
import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multiformats.Protocol;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.etc.util.netty.AbstractChildChannel;
import io.libp2p.protocol.ProtocolHandler;
import io.libp2p.transport.ConnectionUpgrader;
import io.libp2p.transport.implementation.P2PChannelOverNetty;
import io.libp2p.transport.tcp.TcpTransport;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.concurrent.EventExecutorGroup;
import io.netty.util.concurrent.MultithreadEventExecutorGroup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.net.StandardSocketOptions;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.UnaryOperator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * {@code /cqels/relay/1.0.0} between real hosts on loopback: B has no TCP listener (only its reservation on the
 * hub) and A reaches it through the hub — far past the 2 KiB at which stock circuit relay v2 cuts the
 * connection — after the hub drops B's connection, and not at all where the hub refuses.
 */
@Timeout(120)
class HubRelayTransportTest {

    private static final String ECHO_ID = "/cqels/test/echo/1.0";
    private static final String SINK_ID = "/cqels/test/sink/1.0";
    private static final long MIB = 1024 * 1024;

    private final List<Host> hosts = new ArrayList<>();
    private final Map<PeerId, Sink> sinks = new ConcurrentHashMap<>();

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

    /** Dialer side: the test writes on {@code stream}; {@code echo} completes with {@code expected} bytes. */
    static final class Ctl {
        final CompletableFuture<byte[]> echo = new CompletableFuture<>();
        volatile int expected;
        Stream stream;
    }

    static final class Echo extends ChannelInboundHandlerAdapter {
        private final Ctl ctl;   // null on the responder
        private final ByteBuf received = Unpooled.buffer();

        Echo(Ctl ctl) {
            this.ctl = ctl;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf in = (ByteBuf) msg;
            if (ctl == null) {
                ctx.writeAndFlush(in);
                return;
            }
            received.writeBytes(in);
            in.release();
            if (received.readableBytes() >= ctl.expected) {
                byte[] got = new byte[received.readableBytes()];
                received.readBytes(got);
                ctl.echo.complete(got);
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            if (ctl != null) {
                ctl.echo.completeExceptionally(new IllegalStateException(
                        "stream closed after " + received.readableBytes() + " echoed bytes"));
            }
            ctx.fireChannelInactive();
        }
    }

    static final class EchoBinding extends StrictProtocolBinding<Ctl> {
        EchoBinding() {
            super(ECHO_ID, new ProtocolHandler<Ctl>(Long.MAX_VALUE, Long.MAX_VALUE) {
                @Override
                protected CompletableFuture<Ctl> onStartInitiator(Stream stream) {
                    Ctl ctl = new Ctl();
                    ctl.stream = stream;
                    stream.pushHandler(new Echo(ctl));
                    return CompletableFuture.completedFuture(ctl);
                }

                @Override
                protected CompletableFuture<Ctl> onStartResponder(Stream stream) {
                    stream.pushHandler(new Echo(null));
                    return CompletableFuture.completedFuture(new Ctl());
                }
            });
        }
    }

    /** Responder side of the sink protocol: counts what arrives and checks the order (byte {@code i} is i % 251). */
    static final class Sink {
        final AtomicLong received = new AtomicLong();
        final AtomicBoolean inOrder = new AtomicBoolean(true);
    }

    static final class SinkBinding extends StrictProtocolBinding<Stream> {
        SinkBinding(Sink sink) {
            super(SINK_ID, new ProtocolHandler<Stream>(Long.MAX_VALUE, Long.MAX_VALUE) {
                @Override
                protected CompletableFuture<Stream> onStartInitiator(Stream stream) {
                    return CompletableFuture.completedFuture(stream);
                }

                @Override
                protected CompletableFuture<Stream> onStartResponder(Stream stream) {
                    stream.pushHandler(new ChannelInboundHandlerAdapter() {
                        private long pos;

                        @Override
                        public void channelRead(ChannelHandlerContext ctx, Object msg) {
                            ByteBuf in = (ByteBuf) msg;
                            int n = in.readableBytes();
                            while (in.isReadable()) {
                                if (in.readByte() != (byte) (pos++ % 251)) {
                                    sink.inOrder.set(false);
                                }
                            }
                            in.release();
                            sink.received.addAndGet(n);
                        }
                    });
                    return CompletableFuture.completedFuture(stream);
                }
            });
        }
    }

    /**
     * Writes the sink sequence in chunks (64 KiB unless given) on the stream's own event loop, only while the sender's
     * connection socket is writable, up to {@code total} bytes: what a well-behaved sender does, so a stalled hub
     * stalls it.
     */
    static final class Pump {
        final Channel stream;
        final Channel root;
        final long total;
        final int chunk;
        final AtomicLong written = new AtomicLong(1);   // byte 0 went first, to prove the circuit

        Pump(Stream s, long total) {
            this(s, total, 64 * 1024);
        }

        Pump(Stream s, long total, int chunk) {
            this.stream = nettyOf(s);
            this.root = root(stream);
            this.total = total;
            this.chunk = chunk;
        }

        void start() {
            stream.eventLoop().execute(this::run);
        }

        private void run() {
            while (step()) {
                // write while writable
            }
            if (live()) {
                stream.eventLoop().schedule(this::run, 1, TimeUnit.MILLISECONDS);
            }
        }

        private boolean live() {
            return written.get() < total && stream.isActive();
        }

        /** Writes one chunk if there is more to write and the socket is writable; on the stream's loop. */
        private boolean step() {
            if (!live() || !root.isWritable()) {
                return false;
            }
            long pos = written.get();
            int n = (int) Math.min(chunk, total - pos);
            byte[] b = new byte[n];
            for (int i = 0; i < n; i++) {
                b[i] = (byte) ((pos + i) % 251);
            }
            stream.writeAndFlush(Unpooled.wrappedBuffer(b));
            written.addAndGet(n);
            return true;
        }

        /**
         * Starts pumps that share one connection socket (so one event loop) as one writer that takes turns, a chunk
         * each: separate pumps would let the first one scheduled take every writable moment.
         */
        static void startTakingTurns(Pump... pumps) {
            Channel stream = pumps[0].stream;
            Runnable[] run = new Runnable[1];
            run[0] = () -> {
                boolean wrote = true;
                while (wrote) {
                    wrote = false;
                    for (Pump p : pumps) {
                        wrote |= p.step();
                    }
                }
                if (Arrays.stream(pumps).anyMatch(Pump::live)) {
                    stream.eventLoop().schedule(run[0], 1, TimeUnit.MILLISECONDS);
                }
            };
            stream.eventLoop().execute(run[0]);
        }
    }

    /** Samples {@link RelayHub#bufferedBytes} every millisecond: the hub's own figure, at the test's resolution. */
    static final class Sampler implements AutoCloseable {
        final AtomicLong peak = new AtomicLong();
        /** The longest run of consecutive samples at or above {@code threshold}, first to last sample, in ns. */
        final AtomicLong longestAtOrAboveNs = new AtomicLong();
        private final Thread thread;
        private volatile boolean running = true;

        Sampler(RelayHub hub) {
            this(hub, Long.MAX_VALUE);
        }

        Sampler(RelayHub hub, long threshold) {
            thread = new Thread(() -> {
                long since = -1;
                while (running) {
                    long total = hub.bufferedBytes();
                    peak.accumulateAndGet(total, Math::max);
                    long now = System.nanoTime();
                    if (total < threshold) {
                        since = -1;
                    } else if (since < 0) {
                        since = now;
                    } else {
                        long run = now - since;
                        longestAtOrAboveNs.accumulateAndGet(run, Math::max);
                    }
                    try {
                        Thread.sleep(1);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            }, "relay-buffer-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        long peak(RelayHub hub) {
            return Math.max(peak.get(), hub.bufferedPeakBytes());
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            thread.join(5_000);
        }
    }

    static Channel nettyOf(Object p2pChannel) {
        return ((P2PChannelOverNetty) p2pChannel).getNettyChannel();
    }

    /** A channel's connection socket: up through the mux levels (a relayed connection is one). */
    static Channel root(Channel ch) {
        Channel c = ch;
        while (c instanceof AbstractChildChannel && c.parent() != null) {
            c = c.parent();
        }
        return c;
    }

    /** {@code from}'s one connection channel to {@code peer}. */
    private static Channel connection(Host from, Host peer) {
        List<Connection> c = connectionsTo(from, peer.getPeerId());
        assertEquals(1, c.size(), "one connection from " + from.getPeerId() + " to " + peer.getPeerId());
        return nettyOf(c.get(0));
    }

    /** A sink stream from {@code from} to {@code to} through the hub, proven by its first byte. */
    private Stream sink(Host from, Host to) throws Exception {
        Multiaddr addr = Multiaddr.fromString(to.listenAddresses().get(0).toString());
        Stream s = new SinkBinding(null).dial(from, HubRelayTransport.peerOf(addr), addr).getController()
                .get(15, TimeUnit.SECONDS);
        Sink sink = sinks.get(to.getPeerId());
        long before = sink.received.get();
        s.writeAndFlush(Unpooled.wrappedBuffer(new byte[]{0}));
        await(() -> sink.received.get() == before + 1, "the first byte through the circuit");
        return s;
    }

    /** Waits, bounded, until no pump has written for {@code quietMs}. */
    private static void awaitQuiet(List<Pump> pumps, long quietMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        long last = -1;
        long since = System.nanoTime();
        while (System.nanoTime() < deadline) {
            long w = pumps.stream().mapToLong(p -> p.written.get()).sum();
            if (w != last) {
                last = w;
                since = System.nanoTime();
            } else if (System.nanoTime() - since > TimeUnit.MILLISECONDS.toNanos(quietMs)) {
                return;
            }
            Thread.sleep(10);
        }
        fail("the senders never went quiet");
    }

    private Host node(RelayHub hub, String... listen) throws Exception {
        return node(hub, Set.of(), listen);
    }

    /** @param gate non-empty: wrap the upgrader in an {@link AllowlistUpgrader}, as P2pService does for a hub */
    private Host node(RelayHub hub, Set<PeerId> gate, String... listen) throws Exception {
        return node(hub, gate, HubRelayTransport::new, listen);
    }

    private Host node(RelayHub hub, Set<PeerId> gate,
                      BiFunction<ConnectionUpgrader, RelayProtocol, HubRelayTransport> relayTransport,
                      String... listen) throws Exception {
        RelayProtocol relay = new RelayProtocol(hub);
        HubRelayTransport[] transport = new HubRelayTransport[1];
        UnaryOperator<ConnectionUpgrader> g = gate.isEmpty() ? u -> u : u -> new AllowlistUpgrader(u, gate);
        Sink sink = new Sink();
        Host host = new HostBuilder()
                .keyType(KeyType.ED25519)
                .transport(u -> new TcpTransport(g.apply(u)), u -> transport[0] = relayTransport.apply(g.apply(u), relay))
                .protocol(relay, new EchoBinding(), new SinkBinding(sink))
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

    private static byte[] payload(int size) {
        byte[] p = new byte[size];
        for (int i = 0; i < p.length; i++) {
            p[i] = (byte) (i * 31);
        }
        return p;
    }

    private static byte[] echo(Host from, String to, byte[] payload) throws Exception {
        Multiaddr addr = Multiaddr.fromString(to);
        Ctl ctl = (Ctl) new EchoBinding().dial(from, HubRelayTransport.peerOf(addr), addr).getController()
                .get(15, TimeUnit.SECONDS);
        ctl.expected = payload.length;
        ctl.stream.writeAndFlush(Unpooled.wrappedBuffer(payload));
        return ctl.echo.get(30, TimeUnit.SECONDS);
    }

    /** A raw {@code /cqels/relay/1.0.0} stream from {@code from} to the hub, for driving the protocol by hand. */
    private static RelayProtocol.Control relayStream(Host from, Host hub) throws Exception {
        return new RelayProtocol(null).dial(from, hub.getPeerId(), hub.listenAddresses().get(0)).getController()
                .get(15, TimeUnit.SECONDS);
    }

    private static CompletableFuture<Void> connect(RelayProtocol.Control ctl, Host target) {
        return ctl.request("CONNECT " + target.getPeerId().toBase58(), () -> CompletableFuture.completedFuture(null),
                10_000);
    }

    /** The reason {@code step} failed with. */
    private static String refusal(CompletableFuture<?> step) {
        ExecutionException e = assertThrows(ExecutionException.class, () -> step.get(15, TimeUnit.SECONDS));
        return e.getCause().getMessage();
    }

    private static List<Connection> connectionsTo(Host from, PeerId peer) {
        return from.getNetwork().getConnections().stream()
                .filter(c -> c.secureSession().getRemoteId().equals(peer)).toList();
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

    @Test
    void natNodeIsReachableThroughTheHubPastTwoKib() throws Exception {
        RelayHub relayHub = new RelayHub(Set.of());
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));   // "behind NAT": no TCP listener, only the reservation
        assertEquals(1, b.listenAddresses().size(), "reserved during start: " + b.listenAddresses());
        String bViaHub = b.listenAddresses().get(0).toString();
        assertEquals(circuit(hub) + "/p2p/" + b.getPeerId().toBase58(), bViaHub);
        Host a = node(null, circuit(hub));

        byte[] big = payload(1024 * 1024);
        assertArrayEquals(big, echo(a, bViaHub, big));

        Connection relayed = a.getNetwork().getConnections().stream()
                .filter(c -> c.secureSession().getRemoteId().equals(b.getPeerId())).findFirst().orElseThrow();
        assertTrue(relayed.remoteAddress().has(Protocol.P2PCIRCUIT), relayed.remoteAddress().toString());
        assertEquals(2, relayHub.reservations());
        assertEquals(1, relayHub.circuits());

        // the relayed connection is a full libp2p connection: B can open streams back to A on it
        String aViaHub = a.listenAddresses().get(0).toString();
        assertArrayEquals(payload(5000), echo(b, aViaHub, payload(5000)));
    }

    @Test
    void reservationComesBackAfterTheHubDropsTheNode() throws Exception {
        RelayHub relayHub = new RelayHub(Set.of());
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host a = node(null);
        String bViaHub = b.listenAddresses().get(0).toString();
        assertArrayEquals(payload(4096), echo(a, bViaHub, payload(4096)));

        // what a NAT dropping the idle TCP mapping looks like from the hub: B's connection goes away
        for (Connection c : hub.getNetwork().getConnections()) {
            if (c.secureSession().getRemoteId().equals(b.getPeerId())) {
                c.close().get(10, TimeUnit.SECONDS);
            }
        }
        await(() -> relayHub.reservations() == 0 && relayHub.circuits() == 0, "the hub to drop B and the circuit");
        await(() -> relayHub.reservations() == 1, "B to reserve again");
        assertArrayEquals(payload(4096), echo(a, bViaHub, payload(4096)));
    }

    @Test
    void nodeReconnectsWhenTheHubStopsAnswering() throws Exception {
        RelayHub relayHub = new RelayHub(Set.of());
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, Set.of(), (u, r) -> new HubRelayTransport(u, r, 200, 3_000), circuit(hub));
        assertEquals(1, relayHub.reservations());
        Connection first = connectionsTo(b, hub.getPeerId()).get(0);

        // the TCP connection stays up but nothing answers on it, as when a NAT silently drops the mapping
        relayHub.ignorePings(true);
        first.closeFuture().get(10, TimeUnit.SECONDS);   // B gives up the connection, not just its control stream
        relayHub.ignorePings(false);
        await(() -> !connectionsTo(b, hub.getPeerId()).isEmpty() && !connectionsTo(b, hub.getPeerId()).contains(first)
                && b.listenAddresses().size() == 1 && relayHub.reservations() == 1, "B to reserve on a new connection");
        Host a = node(null);
        assertArrayEquals(payload(4096), echo(a, b.listenAddresses().get(0).toString(), payload(4096)));
    }

    /**
     * Holds every worker of the common pool busy until closed: one task per worker, each sleeping in a loop
     * until released (a sleeping task makes the pool start no spare worker), and a canary queued behind them, which
     * runs only once a worker is free. Close it in a {@code finally} (try-with-resources): other tests in the same
     * fork use the pool.
     */
    static final class BusyCommonPool implements AutoCloseable {
        private final AtomicBoolean released = new AtomicBoolean();
        private final AtomicLong canaryRanAt = new AtomicLong(-1);

        BusyCommonPool() throws InterruptedException {
            ForkJoinPool pool = ForkJoinPool.commonPool();
            int n = pool.getParallelism();
            CountDownLatch started = new CountDownLatch(n);
            try {
                for (int i = 0; i < n; i++) {
                    pool.execute(() -> {
                        started.countDown();
                        while (!released.get()) {
                            try {
                                Thread.sleep(10);
                            } catch (InterruptedException e) {
                                return;
                            }
                        }
                    });
                }
                assertTrue(started.await(10, TimeUnit.SECONDS), "every common-pool worker took a blocking task"
                        + " within 10 s: " + started.getCount() + " of " + n + " not started");
                pool.execute(() -> canaryRanAt.set(System.nanoTime()));
            } catch (Throwable t) {
                released.set(true);
                throw t;
            }
        }

        /** Whether no common-pool worker has been free since the pool was made busy. */
        boolean stillBusy() {
            return canaryRanAt.get() < 0;
        }

        @Override
        public void close() {
            released.set(true);
        }
    }

    @Test
    @Timeout(120)   // the pool is held busy until 45 s after the reservation, after a setup of a few seconds
    void theHubsUnaskedPongIsOnTimeWhileTheCommonPoolIsBusy() throws Exception {
        // the hub's watch once ran on the common pool, so blocking work there held back its unasked PONG, and a
        // node whose PING is overdue drops its hub 40 s after the last answer. The node here reserves on a raw
        // control stream and never sends PING; the hub has read the RESERVE line, so it counts the node as alive
        // and sends PONG unasked 30-35 s after the reservation. The common pool is held busy from 20 s to 45 s
        // after the reservation, past the node's 40 s limit; the PONG must still come by 37 s (the hub's 35 s plus
        // 2 s for its timer). The pool's parallelism is 1 on 2 CPUs or fewer, where CompletableFuture's delayed
        // executor starts a thread per task instead of using the pool: there this test passes without the fix
        RelayHub relayHub = new RelayHub(Set.of());   // production timing
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host n = node(null);
        List<Long> pongs = new CopyOnWriteArrayList<>();
        relayStream(n, hub).control("RESERVE", line -> {
            if ("PONG".equals(line)) {
                pongs.add(System.nanoTime());
            }
        }, 10_000).get(15, TimeUnit.SECONDS);
        long reserved = System.nanoTime();   // the node's last answer is the hub's OK
        assertEquals(1, relayHub.reservations());
        TimeUnit.NANOSECONDS.sleep(reserved + TimeUnit.SECONDS.toNanos(20) - System.nanoTime());
        boolean busy;
        try (BusyCommonPool pool = new BusyCommonPool()) {
            TimeUnit.NANOSECONDS.sleep(reserved + TimeUnit.SECONDS.toNanos(45) - System.nanoTime());
            busy = pool.stillBusy();
        }
        long limitNs = TimeUnit.MILLISECONDS.toNanos(HubRelayTransport.PING_MS + RelayHub.WATCH_MS + 2_000);
        System.out.printf("relay-liveness busy common pool, hub: parallelism %d, pool busy to the end=%b, unasked"
                        + " PONGs at %s s after the reservation%n", ForkJoinPool.getCommonPoolParallelism(), busy,
                pongs.stream().map(t -> String.format("%.2f", sec(t - reserved))).toList());
        assertTrue(busy, "the common pool stayed busy from 20 s to 45 s after the reservation");
        assertFalse(pongs.isEmpty(), "the hub sent PONG unasked within 45 s of the reservation");
        long first = pongs.get(0) - reserved;
        assertTrue(first <= limitNs, "the first unasked PONG came within " + sec(limitNs) + " s of the reservation: "
                + sec(first) + " s");
        assertTrue(first >= TimeUnit.MILLISECONDS.toNanos(HubRelayTransport.PING_MS - 1_000),
                "and not before the node's PING was overdue: " + sec(first) + " s");
    }

    @Test
    void aNodeKeepsItsHubWhileTheCommonPoolIsBusy() throws Exception {
        // the node's PING check once ran on the common pool, and a check that runs late counts its own delay as the
        // hub's silence: here B pings every 500 ms with a 3 s PONG limit, and the common pool is held busy for 8 s.
        // A check held back by the pool would find the last PONG and the last byte from the hub about 8 s old and
        // drop the connection once the pool is free; on the connection's event loop the checks run on time. The
        // pool's parallelism is 1 on 2 CPUs or fewer, where this test passes without the fix (see above)
        RelayHub relayHub = new RelayHub(Set.of());
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, Set.of(), (u, r) -> new HubRelayTransport(u, r, 500, 3_000), circuit(hub));
        assertEquals(1, relayHub.reservations(), "B reserved during its start");
        Connection first = theConnection(b, hub);
        boolean busy;
        try (BusyCommonPool pool = new BusyCommonPool()) {
            Thread.sleep(8_000);
            busy = pool.stillBusy();
        }
        Thread.sleep(2_000);   // a check the pool held back runs now
        assertTrue(busy, "the common pool stayed busy for 8 s");
        assertFalse(first.closeFuture().isDone(), "B kept its hub connection");
        assertEquals(List.of(first), connectionsTo(b, hub.getPeerId()), "and holds no other");
        assertEquals(1, relayHub.reservations(), "the hub kept B's reservation");
    }

    @Test
    void hubEnforcesItsBounds() throws Exception {
        RelayHub relayHub = new RelayHub(Set.of(), 1, 1, 2_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host silent = node(null);   // reserves, then never answers INCOMING
        Host x = node(null);
        Host y = node(null);
        relayStream(silent, hub).control("RESERVE", line -> { }, 10_000).get(15, TimeUnit.SECONDS);
        assertEquals(1, relayHub.reservations());

        assertEquals("ERR full", refusal(relayStream(x, hub).control("RESERVE", line -> { }, 10_000)));
        assertEquals(1, relayHub.reservations());

        RelayProtocol.Control second = relayStream(y, hub);   // opened up front: only its CONNECT races the window
        CompletableFuture<Void> pending = connect(relayStream(x, hub), silent);
        await(() -> relayHub.circuits() == 1, "the first CONNECT to be pending");
        assertEquals("ERR busy", refusal(connect(second, silent)));
        assertEquals("ERR timeout", refusal(pending));
        await(() -> relayHub.circuits() == 0, "the timed-out circuit to be released");

        // more early bytes than the hub buffers before the target accepts: closed at once, not at the timeout
        RelayProtocol.Control flood = relayStream(x, hub);
        CompletableFuture<Void> flooded = connect(flood, silent);
        flood.stream().writeAndFlush(Unpooled.wrappedBuffer(new byte[RelayHub.MAX_EARLY_BYTES + 1]));
        assertEquals("stream closed", refusal(flooded));   // the timeout would have answered ERR timeout first
        await(() -> relayHub.circuits() == 0, "the flooded circuit to be released");
    }

    @Test
    void hubBoundsEachSourcePeerAndDropsSilentStreams() throws Exception {
        RelayHub relayHub = new RelayHub(Set.of(), 4, 8, 1_000);   // a source peer holds at most 8 / 8 = 1 circuit
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host target = node(null);   // reserves, then never answers INCOMING
        Host x = node(null);
        Host y = node(null);
        relayStream(target, hub).control("RESERVE", line -> { }, 10_000).get(15, TimeUnit.SECONDS);

        assertEquals("ERR bad-request", refusal(connect(relayStream(target, hub), target)), "no circuit to itself");

        RelayProtocol.Control xSecond = relayStream(x, hub);
        CompletableFuture<Void> xFirst = connect(relayStream(x, hub), target);
        await(() -> relayHub.circuits() == 1, "x's first CONNECT to be pending");
        assertEquals("ERR busy", refusal(connect(xSecond, target)), "x's share is used up");
        CompletableFuture<Void> yFirst = connect(relayStream(y, hub), target);
        await(() -> relayHub.circuits() == 2, "another peer still connects");
        assertEquals("ERR timeout", refusal(xFirst));
        assertEquals("ERR timeout", refusal(yFirst));
        await(() -> relayHub.circuits() == 0, "both released");

        // a relay stream that never sends its first line is closed after the accept timeout
        relayStream(x, hub).stream().closeFuture().get(10, TimeUnit.SECONDS);

        // a reservation whose node stops sending PING is dropped
        relayHub.controlIdleMs(500);
        RelayProtocol.Control quiet = relayStream(y, hub);
        quiet.control("RESERVE", line -> { }, 10_000).get(15, TimeUnit.SECONDS);
        assertEquals(2, relayHub.reservations());
        quiet.stream().closeFuture().get(10, TimeUnit.SECONDS);
        await(() -> relayHub.reservations() == 1, "the silent reservation to be dropped");
    }

    @Test
    void hubRefusesWhatItMayNotRelay() throws Exception {
        Host allowed = node(null);
        RelayHub relayHub = new RelayHub(Set.of(allowed.getPeerId()));
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");

        Host denied = node(null, circuit(hub));   // start does not fail on a refused reservation …
        assertTrue(denied.listenAddresses().isEmpty(), "… but nothing is reserved: " + denied.listenAddresses());
        assertEquals(0, relayHub.reservations());

        String nobody = circuit(hub) + "/p2p/" + PeerId.random().toBase58();
        ExecutionException e = assertThrows(ExecutionException.class, () -> echo(allowed, nobody, payload(10)));
        assertTrue(e.getMessage().contains("no-reservation"), e.toString());
        e = assertThrows(ExecutionException.class, () -> echo(denied, circuit(hub) + "/p2p/"
                + allowed.getPeerId().toBase58(), payload(10)));
        assertTrue(e.getMessage().contains("denied"), e.toString());

        // a node without the hub role answers no relay stream
        Host plain = node(null, "/ip4/127.0.0.1/tcp/0");
        e = assertThrows(ExecutionException.class, () -> echo(allowed, circuit(plain) + "/p2p/"
                + denied.getPeerId().toBase58(), payload(10)));
        assertTrue(e.getMessage().contains("closed"), e.toString());
        assertEquals(0, relayHub.circuits());
    }

    @Test
    void hubWithAnAllowlistTalksToNoOtherPeer() throws Exception {
        Host a = node(null);
        Host b = node(null);
        Host stranger = node(null);
        Set<PeerId> allow = Set.of(a.getPeerId(), b.getPeerId());
        RelayHub relayHub = new RelayHub(allow);
        Host hub = node(relayHub, allow, "/ip4/127.0.0.1/tcp/0");
        String hubAddr = hub.listenAddresses().get(0).withP2P(hub.getPeerId()).toString();

        b.getNetwork().listen(Multiaddr.fromString(circuit(hub))).get(30, TimeUnit.SECONDS);
        await(() -> relayHub.reservations() == 1, "B to reserve");
        String bViaHub = circuit(hub) + "/p2p/" + b.getPeerId().toBase58();
        assertArrayEquals(payload(4096), echo(a, bViaHub, payload(4096)), "allowed peers relay as before");
        assertArrayEquals(payload(10), echo(a, hubAddr, payload(10)), "and reach the hub's own protocols");

        // the stranger gets no stream at all on the hub: not its echo, not a reservation, not a relay
        assertThrows(ExecutionException.class, () -> echo(stranger, hubAddr, payload(10)));
        assertThrows(ExecutionException.class, () -> echo(stranger, bViaHub, payload(10)));
        stranger.getNetwork().listen(Multiaddr.fromString(circuit(hub))).get(30, TimeUnit.SECONDS);
        assertTrue(stranger.listenAddresses().isEmpty(), stranger.listenAddresses().toString());
        assertEquals(1, relayHub.reservations());
        await(() -> hub.getNetwork().getConnections().stream()
                        .noneMatch(c -> c.secureSession().getRemoteId().equals(stranger.getPeerId())),
                "the hub to hold no connection to the stranger");
    }

    /** A hub with these buffer limits and the default reservation, circuit and accept bounds. */
    private static RelayHub hub(long highWater, long hubCap, long stallMs, long drainStallMs) {
        return new RelayHub(Set.of(), RelayHub.DEFAULT_MAX_RESERVATIONS, RelayHub.DEFAULT_MAX_CIRCUITS,
                RelayHub.DEFAULT_ACCEPT_TIMEOUT_MS, highWater, hubCap, stallMs, drainStallMs);
    }

    @Test
    void hubBufferPlateausNearTheHighWaterMarkWhileTheReceiverStopsAndDrainsInOrderAfter() throws Exception {
        long total = 64 * MIB;
        RelayHub relayHub = hub(MIB, 64 * MIB, 60_000, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Pump pump = new Pump(sink(a, b), total);
        Channel hubToB = connection(hub, b);
        Channel bToHub = connection(b, hub);
        bToHub.config().setAutoRead(false);   // B stops reading: its kernel buffers fill, then the hub's

        long peak;
        long buffered;
        long written;
        try (Sampler sampler = new Sampler(relayHub)) {
            pump.start();
            awaitQuiet(List.of(pump), 500);
            written = pump.written.get();
            buffered = relayHub.bufferedBytes();
            peak = sampler.peak(relayHub);
            Thread.sleep(500);
            System.out.printf("relay-buffer plateau: highWater=%d peak=%d overshoot=%d buffered=%d"
                            + " (500 ms later %d; of it in flight %d, in B's outbound buffer %d) A wrote=%d"
                            + " (500 ms later %d)%n", MIB, sampler.peak(relayHub), sampler.peak(relayHub) - MIB,
                    buffered, relayHub.bufferedBytes(), RelayHub.inFlight(hubToB), RelayHub.pending(hubToB), written,
                    pump.written.get());
            assertTrue(sampler.peak(relayHub) <= MIB + SLACK, "hub buffered at most high-water + "
                    + SLACK + ", peak " + sampler.peak(relayHub));
            assertTrue(peak >= MIB, "the receiver's buffer reached the mark: " + peak);
            // within 1 KiB, not exactly: a PONG the hub queues for the stopped B (218 bytes when measured) may land
            // in the 500 ms window
            assertTrue(Math.abs(sampler.peak(relayHub) - peak) <= 1024, "the plateau holds: " + peak + " then "
                    + sampler.peak(relayHub));
            assertTrue(Math.abs(relayHub.bufferedBytes() - buffered) <= 1024, "nothing more buffered 500 ms later: "
                    + buffered + " then " + relayHub.bufferedBytes());
            assertEquals(written, pump.written.get(), "A's writes stalled");
            assertTrue(written < total, "A stalled before writing everything: " + written);
        }

        bToHub.config().setAutoRead(true);
        Sink sink = sinks.get(b.getPeerId());
        await(() -> sink.received.get() == total, "every byte to arrive once B reads again");
        assertTrue(sink.inOrder.get(), "in order");
        await(() -> relayHub.bufferedBytes() == 0, "the hub's buffer to drain");
        assertEquals(0, relayHub.circuitsClosedForBuffer());
        assertEquals(1, relayHub.circuits());
    }

    /**
     * Spins on its own thread until {@code done}, recording the first {@link System#nanoTime} at which each
     * condition held: the test's view of when the hub paused a socket or closed a circuit, at sub-millisecond
     * resolution.
     */
    static final class FirstTimes implements AutoCloseable {
        final long[] at;
        private final BooleanSupplier[] conditions;
        private final Thread thread;
        private volatile boolean running = true;

        FirstTimes(BooleanSupplier... conditions) {
            this.conditions = conditions;
            at = new long[conditions.length];
            Arrays.fill(at, -1);
            thread = new Thread(() -> {
                while (running) {
                    for (int i = 0; i < conditions.length; i++) {
                        if (at[i] < 0 && conditions[i].getAsBoolean()) {
                            at[i] = System.nanoTime();
                        }
                    }
                    Thread.onSpinWait();
                }
            }, "relay-buffer-first-times");
            thread.setDaemon(true);
            thread.start();
        }

        /**
         * Stops the spinning thread, then records now any condition it has not recorded and that holds: the thread
         * can be descheduled between its last look and the stop (the caller saw the condition hold, on its own poll,
         * before calling this), and would otherwise leave it at -1. The instant recorded then is the caller's, so no
         * earlier than the condition first held.
         */
        @Override
        public void close() throws InterruptedException {
            if (!running) {
                return;
            }
            running = false;
            thread.join(5_000);
            assertTrue(!thread.isAlive(), "the spinning thread stopped");
            for (int i = 0; i < conditions.length; i++) {
                if (at[i] < 0 && conditions[i].getAsBoolean()) {
                    at[i] = System.nanoTime();
                }
            }
        }
    }

    @Test
    void firstTimesRecordsAConditionItsThreadHadNotSeenBeforeTheClose() throws Exception {
        // the spinning thread never sees this condition hold, as when it is descheduled from the moment the condition
        // starts to hold until the close (CI: the stall test read -1 for the circuit's close, "-1.68E10 ms")
        long before;
        FirstTimes t = new FirstTimes(() -> !Thread.currentThread().getName().equals("relay-buffer-first-times"));
        try (t) {
            Thread.sleep(50);
            before = System.nanoTime();
        }
        assertTrue(t.at[0] >= before, "the close recorded the condition, at or after it held: " + t.at[0]);
    }

    @Test
    void hubClosesTheCircuitOfAStalledReceiverAndTheSenderReadsAgain() throws Exception {
        long stallMs = 500;
        RelayHub relayHub = hub(MIB, 64 * MIB, stallMs, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host c = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Pump pump = new Pump(sink(a, b), 64 * MIB);
        Channel hubToA = connection(hub, a);
        connection(b, hub).config().setAutoRead(false);

        long pausedToClosedNs;
        try (FirstTimes t = new FirstTimes(() -> !hubToA.config().isAutoRead(),
                () -> relayHub.circuitsClosedForBuffer() >= 1)) {
            pump.start();
            await(() -> relayHub.circuitsClosedForBuffer() == 1 && relayHub.circuits() == 0,
                    "the stalled circuit to be closed");
            t.close();
            assertTrue(t.at[0] > 0, "the hub paused A's socket before closing the circuit");
            // the start of the pause is the hub's own instant (B never reads, so A is paused once): the close is
            // observed at or after it happened, so this lower bound holds however late the spinning thread runs
            pausedToClosedNs = t.at[1] - RelayHub.pausedSince(hubToA);
        }
        double pausedToClosedMs = pausedToClosedNs / 1e6;
        System.out.printf("relay-buffer stall: circuit closed %.3f ms after A's socket was paused (stallMs %d)%n",
                pausedToClosedMs, stallMs);
        // the recheck runs every RECHECK_MS (20 ms) on A's loop, so the close lands within one recheck after the
        // limit (the figure printed above, recorded on the PR); 100 ms leaves room for a loaded machine and still
        // fails a hub that waits a second stall window
        assertTrue(pausedToClosedNs >= TimeUnit.MILLISECONDS.toNanos(stallMs), "not closed before the stall limit: "
                + pausedToClosedMs + " ms");
        assertTrue(pausedToClosedMs <= stallMs + 100, "closed within the stall limit + 100 ms: "
                + pausedToClosedMs + " ms");
        assertTrue(pump.written.get() < 64 * MIB, "A had stalled: " + pump.written.get());
        // A's connection was paused while the circuit was blocked: an echo to C proves the hub reads it again
        assertArrayEquals(payload(4096), echo(a, c.listenAddresses().get(0).toString(), payload(4096)));
    }

    @Test
    void hubClosesAReceiverConnectionThatNeverDrainsAndTheSenderKeepsItsOtherCircuits() throws Exception {
        long drainStallMs = 1_000;
        RelayHub relayHub = hub(MIB, 64 * MIB, 300, drainStallMs);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host c = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Multiaddr cAddr = Multiaddr.fromString(c.listenAddresses().get(0).toString());
        Ctl toC = (Ctl) new EchoBinding().dial(a, HubRelayTransport.peerOf(cAddr), cAddr).getController()
                .get(15, TimeUnit.SECONDS);
        Channel hubToA = connection(hub, a);
        Channel hubToB = connection(hub, b);
        Pump pump = new Pump(sink(a, b), 64 * MIB);
        connection(b, hub).config().setAutoRead(false);   // B never reads again on this connection
        long ms;
        try (FirstTimes t = new FirstTimes(() -> relayHub.circuitsClosedForBuffer() >= 1, () -> !hubToB.isActive())) {
            pump.start();
            await(() -> relayHub.circuitsClosedForBuffer() == 1 && relayHub.circuits() == 1,
                    "B's circuit to be closed, A's circuit to C kept");
            assertTrue(RelayHub.pending(hubToB) > 0, "bytes pinned for B after its circuit closed");
            await(() -> !hubToB.isActive(), "the hub to close B's connection");
            t.close();
            ms = TimeUnit.NANOSECONDS.toMillis(t.at[1] - t.at[0]);
        }
        System.out.printf("relay-buffer drain: B's connection closed %d ms after its circuit (limit %d ms)%n",
                ms, drainStallMs);
        // the watch starts on B's loop after the circuit closed and its first look is the minimum, so the hub closes
        // B no earlier than drainStallMs after the circuit; both instants are seen by one spinning thread, and the
        // 50 ms allows for its seeing the circuit's close late. A watch built with half the limit fails this
        assertTrue(ms >= drainStallMs - 50, "not closed before the drain limit: " + ms + " ms");
        assertTrue(ms <= drainStallMs + 2_000, "closed within the drain limit: " + ms + " ms");
        assertEquals(1, relayHub.connectionsClosedForBuffer());

        // the sender keeps its connection, its reservation and its circuit to C
        assertSame(hubToA, connection(hub, a));
        assertTrue(hubToA.isActive());
        toC.expected = 4096;
        toC.stream.writeAndFlush(Unpooled.wrappedBuffer(payload(4096)));
        assertArrayEquals(payload(4096), toC.echo.get(30, TimeUnit.SECONDS), "A's open circuit to C");
        assertArrayEquals(payload(4096), echo(c, a.listenAddresses().get(0).toString(), payload(4096)),
                "A's reservation");
    }

    @Test
    void hubKeepsAReceiverConnectionThatDrainsBeforeTheDrainLimit() throws Exception {
        long drainStallMs = 3_000;
        RelayHub relayHub = hub(MIB, 64 * MIB, 300, drainStallMs);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Channel hubToB = connection(hub, b);
        Channel bToHub = connection(b, hub);
        Pump pump = new Pump(sink(a, b), 64 * MIB);
        bToHub.config().setAutoRead(false);
        pump.start();

        await(() -> relayHub.circuitsClosedForBuffer() == 1 && relayHub.circuits() == 0,
                "the stalled circuit to be closed");
        long closedAt = System.nanoTime();
        bToHub.config().setAutoRead(true);   // B reads again before the drain limit
        await(() -> RelayHub.pending(hubToB) == 0, "B to drain what the hub held for it");
        long left = drainStallMs + 1_000 - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - closedAt);
        if (left > 0) {
            Thread.sleep(left);   // past the drain limit, counted from the circuit's close
        }
        assertTrue(hubToB.isActive(), "the hub kept B's connection");
        assertEquals(0, relayHub.connectionsClosedForBuffer());
        assertSame(bToHub, connection(b, hub));
        assertEquals(2, relayHub.reservations());
        assertArrayEquals(payload(4096), echo(a, b.listenAddresses().get(0).toString(), payload(4096)),
                "B's reservation");
    }

    @Test
    void manySendersToOneReceiverThatReadsLoseNoCircuit() throws Exception {
        // decision E5: no circuit is closed because its receiver connection's outbound buffer is large. The removed
        // per-receiver cap closed a circuit on a forward made while B's outbound buffer at the hub held 4 times the
        // mark. The test makes that state instead of hoping for it, in three phases, at the smallest mark.
        // Phase 1: B stops reading, and the hub's own stream to B (not a circuit, so the hub never pauses it) writes
        // until B's outbound buffer holds 4 times the mark. Circuits alone cannot be relied on to get there: the
        // pause holds what senders add for a stopped B to about the mark plus what each forwards from its last read,
        // which depends on where in that read the pausing forward falls (in diagnostic runs on 2 CPUs, 24 senders
        // settled at 85,336 bytes in 1 KiB writes and 23 at 66,543 in 64 KiB writes), and with B reading, the peak
        // in B's buffer depended on scheduling (one run of the earlier shape on 2 CPUs peaked at 201,703).
        // Phase 2: with B still stopped, 24 senders start. Each one's first forward finds B's buffer at 4 times the
        // mark or more (B reads nothing, so it cannot fall): a cap at that level closes the circuit; the real hub
        // pauses the sender instead, and the test waits until it has paused every one of them.
        // Phase 3: B reads again; every byte must arrive, in order, with the senders paused and resumed as B drains.
        // Phases 1 and 2 serve the precondition only and are far shorter than every limit of this hub (stall and
        // drain limits 60 s, hub-wide cap 64 MiB), so with the real code nothing can close a circuit in them; only a
        // rule on B's buffer could close one in this test
        long mark = RelayHub.MIN_HIGH_WATER;
        int senders = 24;
        int chunk = 1024;
        long total = 2 * MIB;
        RelayHub relayHub = hub(mark, 64 * MIB, 60_000, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Channel hubToB = connection(hub, b);
        Channel bToHub = connection(b, hub);
        List<Pump> pumps = new ArrayList<>();
        List<Channel> hubToSenders = new ArrayList<>();
        for (int i = 0; i < senders; i++) {
            Host sender = node(null, circuit(hub));
            pumps.add(new Pump(sink(sender, b), total, chunk));
            hubToSenders.add(connection(hub, sender));
        }
        Sink sink = sinks.get(b.getPeerId());
        Channel fill = nettyOf(new SinkBinding(null).dial(hub, b.getPeerId()).getController()
                .get(15, TimeUnit.SECONDS));
        assertSame(hubToB, root(fill), "the hub's own stream to B runs on B's connection");
        long filled = 0;
        long peak;
        AtomicLong peakPending = new AtomicLong();
        long fillNs;
        long stoppedNs;
        long tookNs;
        try (Sampler sampler = new Sampler(relayHub);
             FirstTimes t = new FirstTimes(() -> {
                 peakPending.accumulateAndGet(RelayHub.pending(hubToB), Math::max);
                 return false;
             })) {
            bToHub.config().setAutoRead(false);   // phase 1: B stops reading; the hub's own stream fills its buffer
            long start = System.nanoTime();
            long deadline = start + TimeUnit.SECONDS.toNanos(30);
            while (peakPending.accumulateAndGet(RelayHub.pending(hubToB), Math::max) < 4 * mark) {
                assertTrue(System.nanoTime() < deadline, "B's outbound buffer at the hub reached 4 times the mark"
                        + " within 30 s: " + RelayHub.pending(hubToB));
                byte[] c = new byte[64 * 1024];
                for (int i = 0; i < c.length; i++) {
                    c[i] = (byte) ((filled + i) % 251);
                }
                assertTrue(fill.writeAndFlush(Unpooled.wrappedBuffer(c)).await(10, TimeUnit.SECONDS),
                        "a write on the hub's own stream to B completed");
                filled += c.length;
            }
            fillNs = System.nanoTime() - start;
            pumps.forEach(Pump::start);   // phase 2: every sender's first forward finds that buffer
            await(() -> hubToSenders.stream().noneMatch(c -> c.config().isAutoRead())
                            || relayHub.circuitsClosedForBuffer() > 0,
                    "the hub to pause every sender, or a circuit to be closed");
            stoppedNs = System.nanoTime() - start;
            bToHub.config().setAutoRead(true);   // phase 3: B reads again
            long expected = senders * total + filled;
            await(() -> sink.received.get() == expected || relayHub.circuitsClosedForBuffer() > 0,
                    "every byte to arrive, or a circuit to be closed");
            tookNs = System.nanoTime() - start;
            peak = sampler.peak(relayHub);
        }
        System.out.printf("relay-buffer fan-in: mark=%d senders=%d chunk=%d bytes per sender=%d filled=%d in %.1f ms,"
                        + " B stopped for %.1f ms, peak held=%d peak in B's buffer=%d circuitsClosed=%d received=%d"
                        + " of %d in %.1f ms%n", mark, senders, chunk, total, filled, fillNs / 1e6, stoppedNs / 1e6,
                peak, peakPending.get(), relayHub.circuitsClosedForBuffer(), sink.received.get(),
                senders * total + filled, tookNs / 1e6);
        assertEquals(0, relayHub.circuitsClosedForBuffer(), "no circuit to a receiver that reads was closed");
        assertEquals(senders * total + filled, sink.received.get(), "every byte arrived");
        assertTrue(sink.inOrder.get(), "in order on every circuit");
        assertEquals(senders, relayHub.circuits());
        assertTrue(peakPending.get() >= 4 * mark, "B's outbound buffer reached 4 times the mark, where the removed"
                + " per-receiver cap closed circuits: " + peakPending.get());
    }

    @Test
    void aStoppedReceiverWithManySendersHasEveryCircuitClosedByTheStallRule() throws Exception {
        // the smallest mark, with the stall limit shortened to 1 s: there is no per-receiver cap (decision E5), and
        // every sender pauses on what the hub holds (buffer plus in flight), so what bounds a stopped receiver is the
        // pause and then the stall rule
        long mark = RelayHub.MIN_HIGH_WATER;
        int senders = 24;
        long stallMs = 1_000;
        RelayHub relayHub = hub(mark, 64 * MIB, stallMs, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Channel hubToB = connection(hub, b);
        List<Pump> pumps = new ArrayList<>();
        for (int i = 0; i < senders; i++) {
            pumps.add(new Pump(sink(node(null, circuit(hub)), b), 64 * MIB));
        }
        connection(b, hub).config().setAutoRead(false);
        long peak;
        long start;
        long firstCloseNs;
        long lastCloseNs;
        try (Sampler sampler = new Sampler(relayHub);
             FirstTimes t = new FirstTimes(() -> relayHub.circuitsClosedForBuffer() >= 1,
                     () -> relayHub.circuitsClosedForBuffer() >= senders)) {
            start = System.nanoTime();
            pumps.forEach(Pump::start);
            await(() -> relayHub.circuitsClosedForBuffer() == senders && relayHub.circuits() == 0,
                    "every circuit to B to be closed");
            t.close();
            peak = sampler.peak(relayHub);
            firstCloseNs = t.at[0] - start;
            lastCloseNs = t.at[1] - start;
        }
        long bound = stoppedBound(mark, senders);
        System.out.printf("relay-buffer stopped, many senders: mark=%d senders=%d stallMs=%d peak held=%d"
                        + " (bound %d) circuits closed from %.1f to %.1f ms after the pumps started, held for B"
                        + " after=%d%n", mark, senders, stallMs, peak, bound, firstCloseNs / 1e6,
                lastCloseNs / 1e6, RelayHub.held(hubToB));
        // a pause starts after the pumps do, so a close before stallMs from their start is not the stall rule
        assertTrue(firstCloseNs >= TimeUnit.MILLISECONDS.toNanos(stallMs), "no circuit closed before the stall"
                + " limit, so none by another rule: first close at " + firstCloseNs / 1e6 + " ms");
        assertTrue(peak <= bound, "held for B " + peak + " within " + bound);
        assertEquals(0, relayHub.connectionsClosedForBuffer());
        assertTrue(hubToB.isActive(), "B keeps its connection until the drain limit (60 s here)");
        assertEquals(senders + 1, relayHub.reservations(), "the senders and B keep their reservations");
    }

    @Test
    void aFailedForwardGivesItsBytesBack() throws Exception {
        // B's loop on the hub is held up while A floods the circuit until one of A's forwards waits for it as a
        // write counted in flight; still on that loop, the hub's end of the circuit to B is closed, so every one of
        // those writes then fails. B's connection stays open: bytes counted in flight for it and not given back on a
        // failed write would stay in what the hub holds for it
        RelayHub relayHub = hub(MIB, 64 * MIB, 60_000, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Channel hubToB = connection(hub, b);
        Channel hubToA = connection(hub, a);
        // a precondition, not the property: it holds by construction (each transport has its own worker group and
        // the hub accepts B, then A, on consecutive loops)
        assertTwoHubLoops(hubToA, hubToB);
        Pump pump = new Pump(sink(a, b), 256 * MIB);
        Channel hubEndToB = hub.getStreams().stream().filter(st -> st.remotePeerId().equals(b.getPeerId()))
                .map(st -> nettyOf(st)).filter(ch -> ch.pipeline().get(RelayHub.Splice.class) != null)
                .findFirst().orElseThrow();
        Sink sink = sinks.get(b.getPeerId());
        pump.start();
        await(() -> sink.received.get() > 4 * MIB, "A to stream to B");
        // Only B's loop drains B's outbound buffer, so while it is held that buffer stays as it is. At or above the
        // low-water mark (half the high-water mark) a paused A stays paused and forwards nothing: give the loop back
        // and hold it again. Below it, A forwards (a paused A resumes on its next recheck), so the wait ends
        Long atClose = null;
        int holds = 0;
        while (atClose == null) {
            await(() -> RelayHub.pending(hubToB) < MIB / 2, "B's outbound buffer to fall below the low-water mark");
            holds++;
            atClose = hubToB.eventLoop().submit(() -> {
                if (RelayHub.pending(hubToB) >= MIB / 2) {
                    return null;
                }
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (RelayHub.inFlight(hubToB) == 0 && System.nanoTime() < until) {
                    Thread.sleep(1);
                }
                long n = RelayHub.inFlight(hubToB);
                hubEndToB.close();   // on B's loop: closed before any of the writes waiting behind this task run
                return n;
            }).get(30, TimeUnit.SECONDS);
        }
        await(() -> relayHub.circuits() == 0, "the hub to close the circuit");
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while ((RelayHub.inFlight(hubToB) != 0 || relayHub.bufferedBytes() != 0) && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        System.out.printf("relay-buffer failed forward: in flight for B when its circuit closed %d (hold %d),"
                + " after %d, held %d%n", atClose, holds, RelayHub.inFlight(hubToB), RelayHub.held(hubToB));
        assertTrue(atClose > 0, "writes to B were waiting when the circuit closed: " + atClose);
        assertTrue(hubToB.isActive(), "B's connection stays open");
        assertEquals(0, RelayHub.inFlight(hubToB), "every byte counted in flight for B was given back");
        assertEquals(0, relayHub.bufferedBytes(), "the hub holds nothing");
        assertEquals(0, relayHub.circuitsClosedForBuffer());
    }

    /** Holds a channel's event loop with a task until closed (at most 60 s): nothing else runs on it meanwhile. */
    private static final class LoopHold implements AutoCloseable {
        private final CountDownLatch running = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final Future<Boolean> task;

        LoopHold(Channel ch) throws InterruptedException {
            task = ch.eventLoop().submit(() -> {
                running.countDown();
                return release.await(60, TimeUnit.SECONDS);   // false: the hold ran out before the test released it
            });
            if (!running.await(10, TimeUnit.SECONDS)) {
                release.countDown();   // the task, if it starts later, returns at once
                fail("the hold did not start within 10 s on " + ch.eventLoop());
            }
        }

        @Override
        public void close() throws Exception {
            release.countDown();
            assertTrue(task.get(10, TimeUnit.SECONDS), "the hold ran out after 60 s, before the test released it");
        }
    }

    /**
     * The precondition of the tests that hold one hub loop while another runs: A's and B's hub connections on two
     * loops. It fails, never skips: first if the hub's worker group has fewer than two loops, then if the two
     * connections share one loop.
     */
    private static void assertTwoHubLoops(Channel hubToA, Channel hubToB) {
        EventExecutorGroup group = hubToA.eventLoop().parent();
        assertTrue(group instanceof MultithreadEventExecutorGroup m && m.executorCount() >= 2,
                "the hub's worker group has at least two loops: " + group);
        assertTrue(hubToA.eventLoop() != hubToB.eventLoop(), "A's and B's connections run on two hub loops");
    }

    @Test
    void bytesSentBeforeTheTargetAcceptsAreForwardedAndCountedAtTheLink() throws Exception {
        // The early-bytes path, driven by hand: A sends its CONNECT line and its first bytes in one write, so the hub
        // reads both in one read and holds the bytes in the CONNECT stream's Splice until the link. A's hub loop is
        // held while B accepts, so the link (queued on A's loop by the ACCEPT) runs only after B's hub loop is held
        // in turn: its forward of the early bytes then waits for B's loop, counted in flight, and the accounting that
        // follows every forward (afterForward) pauses A above the mark. Then B's loop runs and B gets the bytes
        long mark = 1024;
        byte[] early = new byte[8 * 1024];
        for (int i = 0; i < early.length; i++) {
            early[i] = (byte) (i % 251);
        }
        RelayHub relayHub = hub(mark, 64 * MIB, 60_000, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null);   // reserves by hand below, and accepts by hand
        Host a = node(null);
        LinkedBlockingQueue<String> events = new LinkedBlockingQueue<>();
        relayStream(b, hub).control("RESERVE", events::add, 10_000).get(15, TimeUnit.SECONDS);
        RelayProtocol.Control fromA = relayStream(a, hub);
        Channel hubToA = connection(hub, a);
        Channel hubToB = connection(hub, b);
        // a precondition, as in aFailedForwardGivesItsBytesBack: B's ACCEPT must run while A's loop is held
        assertTwoHubLoops(hubToA, hubToB);

        ByteBuf first = Unpooled.buffer();
        first.writeCharSequence("CONNECT " + b.getPeerId().toBase58() + "\n", StandardCharsets.US_ASCII);
        first.writeBytes(early);
        fromA.stream().writeAndFlush(first);   // one mplex frame in one Noise message: one read on the hub
        String incoming = null;
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (incoming == null || !incoming.startsWith("INCOMING ")) {   // an unasked PONG may come first
            long left = until - System.nanoTime();
            assertTrue(left > 0, "B was told of A's CONNECT within 15 s; last line " + incoming);
            incoming = events.poll(left, TimeUnit.NANOSECONDS);
        }
        String token = incoming.split(" ")[1];

        AtomicLong received = new AtomicLong();
        AtomicBoolean inOrder = new AtomicBoolean(true);
        long pausedAt;
        // held after INCOMING: the read that wrote it, and buffered the early bytes, has finished on A's loop
        try (LoopHold holdA = new LoopHold(hubToA)) {
            RelayProtocol.Control acceptB = relayStream(b, hub);
            acceptB.request("ACCEPT " + token, () -> {
                acceptB.stream().pushHandler(new ChannelInboundHandlerAdapter() {
                    private long pos;

                    @Override
                    public void channelRead(ChannelHandlerContext ctx, Object msg) {
                        ByteBuf in = (ByteBuf) msg;
                        int n = in.readableBytes();
                        while (in.isReadable()) {
                            if (in.readByte() != (byte) (pos++ % 251)) {
                                inOrder.set(false);
                            }
                        }
                        in.release();
                        received.addAndGet(n);
                    }
                });
                return CompletableFuture.completedFuture(null);
            }, 10_000).get(15, TimeUnit.SECONDS);   // B's OK: the hub has queued the link on A's held loop
            assertSame(hubToB, connection(hub, b), "B's ACCEPT stream runs on B's one connection");
            try (LoopHold holdB = new LoopHold(hubToB)) {
                holdA.close();   // the link runs now; its forward waits for B's loop
                await(() -> RelayHub.inFlight(hubToB) == early.length, "the early bytes to wait in flight for B");
                pausedAt = RelayHub.pausedSince(hubToA);   // on A's loop, after the link's task: throws if never paused
                assertEquals(0, received.get(), "nothing reached B while its hub loop was held");
            }
        }
        await(() -> received.get() == early.length, "B to receive the early bytes");
        await(() -> RelayHub.inFlight(hubToB) == 0, "the bytes in flight for B to be given back");
        await(() -> hubToA.config().isAutoRead(), "the hub to read A again once B drained");
        System.out.printf("relay-buffer early bytes: %d forwarded at the link, A paused by that forward%n",
                early.length);
        assertTrue(pausedAt > 0, "the forward of the early bytes paused A above the mark");
        assertTrue(inOrder.get(), "the early bytes arrived in order");
        assertEquals(1, relayHub.circuits());
        assertEquals(0, relayHub.circuitsClosedForBuffer());
        assertEquals(0, relayHub.connectionsClosedForBuffer());
    }

    @Test
    void recheckResumesTheSenderWhenItsBodyThrows() throws Exception {
        // recheck's finally: if its body throws, the sender's socket is read again all the same (no later recheck would
        // do it). B's hub loop is held, so what the hub holds for B only grows: a paused A is never resumed by the
        // low-water rule. A Splice linked to nothing sits on A's connection beside A's circuit; at the stall limit the
        // sweep over A's circuits reaches it and throws (it has no peer), before it closes any circuit. So the only way
        // A is read again, and paused a second time, is recheck's finally
        long stallMs = 300;
        RelayHub relayHub = hub(MIB, 64 * MIB, stallMs, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Channel hubToB = connection(hub, b);
        Channel hubToA = connection(hub, a);
        assertTwoHubLoops(hubToA, hubToB);
        Pump pump = new Pump(sink(a, b), 64 * MIB);
        Stream hubsStreamToA = new SinkBinding(null).dial(hub, a.getPeerId()).getController()
                .get(15, TimeUnit.SECONDS);
        assertSame(hubToA, root(nettyOf(hubsStreamToA)), "the hub's own stream to A runs on A's connection");
        // relies on the sweep reading s.peer without a null check: if one is added, this test fails (no second
        // pause), and needs another way to make recheck's body throw
        RelayHub.Splice unlinked = new RelayHub.Splice(relayHub, hubsStreamToA, new AtomicBoolean());
        hubToA.eventLoop().submit(() -> {
            hubsStreamToA.pushHandler(unlinked);   // on the loop, so the handler is added now
            unlinked.link(null);   // queued on this loop: joins A's circuits with no peer
        }).get(10, TimeUnit.SECONDS);
        hubToA.eventLoop().submit(() -> { }).get(10, TimeUnit.SECONDS);   // after the link's task

        long first;
        long second;
        int closedWhileHeld;
        try (LoopHold holdB = new LoopHold(hubToB)) {
            pump.start();
            await(() -> !hubToA.config().isAutoRead(), "the hub to pause A");
            first = RelayHub.pausedSince(hubToA);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            long since;
            while ((since = RelayHub.pausedSince(hubToA)) == first) {
                if (System.nanoTime() > deadline) {
                    fail("A was not paused a second time: the throw left its socket paused");
                }
                Thread.sleep(20);
            }
            second = since;
            closedWhileHeld = relayHub.circuitsClosedForBuffer();
        }
        System.out.printf("relay-buffer recheck throws: A paused again %.1f ms after its first pause (stallMs %d)%n",
                (second - first) / 1e6, stallMs);
        assertTrue(second - first >= TimeUnit.MILLISECONDS.toNanos(stallMs), "read again at the stall limit, where"
                + " the sweep threw, not before: " + (second - first) / 1e6 + " ms");
        assertEquals(0, closedWhileHeld, "the sweep threw before it closed a circuit");
        assertEquals(1, relayHub.circuits(), "A's circuit to B is open");
    }

    @Test
    void recheckCountsAReceiverThatIsClosingButStillOpenByWhatItHolds() throws Exception {
        // A receiver connection the hub-wide cap chose is marked closing at once, but its close runs on its own loop,
        // behind the writes queued there, so until then it is open. The total and afterForward count it as zero;
        // recheck counts what it still holds (held), in both of its tests: the low-water rule keeps the blocked
        // circuit blocked, and the stall sweep adds every other circuit on the paused socket whose receiver holds half
        // the mark. B's hub loop is held, so B stays open and closing for the whole test. The cap is the mark, so the
        // forward that takes B over the mark pauses A and then reaches the cap, which chooses B. Beside A's circuit to
        // B, a second Splice on A's connection is linked to B's connection but never forwards anything, so it is never
        // blocked: only the sweep's own held test can close it
        long stallMs = 300;
        RelayHub relayHub = hub(MIB, MIB, stallMs, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Channel hubToB = connection(hub, b);
        Channel hubToA = connection(hub, a);
        assertTwoHubLoops(hubToA, hubToB);
        Pump pump = new Pump(sink(a, b), 64 * MIB);
        Stream hubsStreamToA = new SinkBinding(null).dial(hub, a.getPeerId()).getController()
                .get(15, TimeUnit.SECONDS);
        Stream hubsStreamToB = new SinkBinding(null).dial(hub, b.getPeerId()).getController()
                .get(15, TimeUnit.SECONDS);
        assertSame(hubToA, root(nettyOf(hubsStreamToA)), "the hub's own stream to A runs on A's connection");
        assertSame(hubToB, root(nettyOf(hubsStreamToB)), "the hub's own stream to B runs on B's connection");
        RelayHub.Splice idle = new RelayHub.Splice(relayHub, hubsStreamToA, new AtomicBoolean());
        RelayHub.Splice idlePeer = new RelayHub.Splice(relayHub, hubsStreamToB, idle.circuitClosed);
        hubToA.eventLoop().submit(() -> {
            hubsStreamToA.pushHandler(idle);   // on the loop, so the handler is added now
            idle.link(idlePeer);   // queued on this loop: joins A's circuits, forwarding to B's connection
        }).get(10, TimeUnit.SECONDS);
        hubToA.eventLoop().submit(() -> { }).get(10, TimeUnit.SECONDS);   // after the link's task

        long pausedAt;
        long heldWhenChosen;
        long totalWhenChosen;
        long closedSeenAt;
        int closedBySweep;
        try (LoopHold holdB = new LoopHold(hubToB)) {
            pump.start();
            await(() -> relayHub.connectionsClosedForBuffer() == 1, "the hub-wide cap to choose B");
            // relies on block running before the cap's check in afterForward, and on B's held bytes passing the mark
            // (block) in the same forward that brings the total to the cap; throws if the cap chose B first
            pausedAt = RelayHub.pausedSince(hubToA);
            heldWhenChosen = RelayHub.held(hubToB);
            totalWhenChosen = relayHub.bufferedBytes();
            assertTrue(hubToB.isOpen(), "B's close waits behind the hold on its loop");
            await(() -> relayHub.circuitsClosedForBuffer() >= 1, "the stall sweep to close A's circuit to B");
            closedSeenAt = System.nanoTime();
            hubToA.eventLoop().submit(() -> { }).get(10, TimeUnit.SECONDS);   // after the whole sweep, one task
            closedBySweep = relayHub.circuitsClosedForBuffer();
            assertTrue(hubToB.isOpen(), "B was still open, and closing, when the sweep counted it");
        }
        System.out.printf("relay-buffer closing receiver: B held %d when the cap chose it (total then %d), A's circuit"
                + " closed by %.1f ms after A's pause (stallMs %d)%n", heldWhenChosen, totalWhenChosen,
                (closedSeenAt - pausedAt) / 1e6, stallMs);
        assertTrue(heldWhenChosen >= MIB / 2, "B, closing, held at least the low-water mark: " + heldWhenChosen);
        assertTrue(totalWhenChosen < MIB, "the total counted B as zero: " + totalWhenChosen);
        assertTrue(closedSeenAt - pausedAt >= TimeUnit.MILLISECONDS.toNanos(stallMs), "closed at the stall limit");
        assertEquals(2, closedBySweep, "the sweep also closed the circuit that was never blocked, counting B by held");
        assertEquals(1, relayHub.connectionsClosedForBuffer(), "B was counted once");
        await(() -> !hubToB.isActive(), "B's connection to close once its loop runs");
    }

    /**
     * The largest frame the hub forwards: one Noise transport message of the sender's relayed connection, at most
     * 65,535 bytes plus its 2-byte length. A sender writing larger mplex frames itself is not covered (mplex allows
     * up to 1 MiB).
     */
    private static final long MAX_FRAME = 2 + 65_535;
    /** What one frame may add in B's connection when the hub re-frames it: mplex header, Noise length and tag. */
    private static final long FRAME_OVERHEAD = 64;
    /** One frame as B's connection holds it. */
    private static final long FRAME = MAX_FRAME + FRAME_OVERHEAD;
    /**
     * What one sender connection can forward after the forward that pauses it. The hub stops reading the socket
     * on its own loop, so the read in progress is the last (measured); one read is at most 64 KiB
     * (Netty's default receive allocator; libp2p 1.3.5's TCP transport sets none: read from its classes, not
     * measured). Those bytes complete at most the Noise frame carried from the previous read and the mplex frame
     * carried inside it, so at most three frames, the pausing one included.
     */
    private static final long PER_SENDER = 3 * FRAME;

    /**
     * Above the high-water mark, one sender to a stopped receiver: what that sender forwards from its last read,
     * one frame a sampler may see in both figures while the receiver's loop hands it over
     * ({@code MuxChannel.doWrite}), and 1 KiB for the PONGs queued for the receiver.
     */
    private static final long SLACK = PER_SENDER + FRAME + 1024;

    /** The most the hub can hold for one stopped receiver fed by {@code senders} senders: see {@link #SLACK}. */
    private static long stoppedBound(long mark, int senders) {
        return mark + senders * PER_SENDER + FRAME + 1024;
    }

    /**
     * Above the hub-wide cap, {@code n} senders: each one checks the total right after adding a frame to it and
     * closes receiver connections at once while it is at the cap, so the total passes the cap only by the frames
     * the senders add at the same moment, one each, plus one frame seen twice during the hand-off and 1 KiB of
     * PONGs.
     */
    private static long hubCapSlack(int n) {
        return (n + 1) * FRAME + 1024;
    }

    @Test
    void oneSenderConnectionHasItsCircuitsToTwoStoppedReceiversClosedInOneStallWindow() throws Exception {
        long stallMs = 1_000;
        RelayHub relayHub = hub(MIB, 64 * MIB, stallMs, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b1 = node(null, circuit(hub));
        Host b2 = node(null, circuit(hub));
        Host c = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Channel hubToB1 = connection(hub, b1);
        Channel hubToB2 = connection(hub, b2);
        Pump p1 = new Pump(sink(a, b1), 64 * MIB);
        Pump p2 = new Pump(sink(a, b2), 64 * MIB);
        assertSame(p1.root, p2.root, "both circuits ride A's one connection to the hub");
        AtomicLongArray closedAt = new AtomicLongArray(new long[]{-1, -1});
        AtomicLongArray heldAtClose = new AtomicLongArray(2);
        p1.stream.closeFuture().addListener(f -> {
            closedAt.set(0, System.nanoTime());
            heldAtClose.set(0, RelayHub.pending(hubToB1));
        });
        p2.stream.closeFuture().addListener(f -> {
            closedAt.set(1, System.nanoTime());
            heldAtClose.set(1, RelayHub.pending(hubToB2));
        });
        // small kernel buffers both ways, so both receivers' bytes pile up on the hub rather than in the kernel: the
        // hub can then see that neither drains (bytes in kernel buffers it cannot see)
        for (Host b : List.of(b1, b2)) {
            connection(b, hub).config().setOption(ChannelOption.SO_RCVBUF, 64 * 1024);
            connection(hub, b).config().setOption(ChannelOption.SO_SNDBUF, 64 * 1024);
            connection(b, hub).config().setAutoRead(false);
        }
        long[] atFirstClose = {-1, -1};
        Thread watch = new Thread(() -> {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (relayHub.circuitsClosedForBuffer() == 0 && System.nanoTime() < deadline) {
                atFirstClose[0] = RelayHub.held(hubToB1);
                atFirstClose[1] = RelayHub.held(hubToB2);
                Thread.onSpinWait();
            }
        });
        watch.start();
        Pump.startTakingTurns(p1, p2);

        await(() -> relayHub.circuitsClosedForBuffer() == 2 && relayHub.circuits() == 0
                && closedAt.get(0) > 0 && closedAt.get(1) > 0, "both circuits to be closed");
        watch.join(5_000);
        System.out.printf("relay-buffer stall, one sender, two receivers: just before the first close B1=%d B2=%d%n",
                atFirstClose[0], atFirstClose[1]);
        // the case this test is for: one receiver was never blocked. Neither reads, so what the hub holds for each
        // only grows; one still at or below the mark just before the first close never passed it, so its circuit
        // was not blocked when the pause began and is closed only because the stall rule takes every circuit whose
        // receiver holds half the mark
        assertTrue(Math.min(atFirstClose[0], atFirstClose[1]) <= MIB, "one receiver below the mark when the pause"
                + " began: B1=" + atFirstClose[0] + " B2=" + atFirstClose[1]);
        assertTrue(Math.min(atFirstClose[0], atFirstClose[1]) >= MIB / 2, "and at or above half of it, so the stall"
                + " rule takes it: B1=" + atFirstClose[0] + " B2=" + atFirstClose[1]);
        long apartMs = TimeUnit.NANOSECONDS.toMillis(Math.abs(closedAt.get(0) - closedAt.get(1)));
        System.out.printf("relay-buffer stall, one sender, two receivers: circuits closed %d ms apart (stallMs %d),"
                + " held for B1=%d B2=%d%n", apartMs, stallMs, heldAtClose.get(0), heldAtClose.get(1));
        // both are closed by one recheck on A's loop; the gap is A's side seeing the two closes: measured 0-3 ms
        // over fourteen runs (with the head's rule, which waits a second window: 1,007-1,352 ms at stallMs 1000)
        assertTrue(apartMs <= 100, "both closed in one stall window, not one after the other: " + apartMs + " ms");
        // A's connection was paused while the circuits were blocked: an echo to C proves the hub reads it again
        assertArrayEquals(payload(4096), echo(a, c.listenAddresses().get(0).toString(), payload(4096)));
    }

    @Test
    void aCircuitOfTheStalledSenderWhoseReceiverKeepsUpSurvivesTheStall() throws Exception {
        long stallMs = 1_000;
        RelayHub relayHub = hub(MIB, 64 * MIB, stallMs, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, circuit(hub));
        Host h = node(null, circuit(hub));
        Host a = node(null, circuit(hub));
        Channel hubToH = connection(hub, h);
        Pump toB = new Pump(sink(a, b), 64 * MIB);
        RatePump toH = new RatePump(sink(a, h));
        assertSame(toB.root, root(toH.stream), "both circuits ride A's one connection to the hub");
        Sink sinkH = sinks.get(h.getPeerId());
        connection(b, hub).config().setAutoRead(false);
        long[] heldForH = {-1};
        Thread watch = new Thread(() -> {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (relayHub.circuitsClosedForBuffer() == 0 && System.nanoTime() < deadline) {
                heldForH[0] = RelayHub.held(hubToH);
                Thread.onSpinWait();
            }
        });
        watch.start();
        toH.start();
        toB.start();

        await(() -> relayHub.circuitsClosedForBuffer() == 1 && relayHub.circuits() == 1, "B's circuit to be closed");
        watch.join(5_000);
        // What A wrote for H during the stall is on A's connection behind the bytes for B that A sent before it, and
        // the hub reads those first. So H is given time, with a bound, to receive what A had written for it by the
        // close: 0.07 to 0.09 s in four runs, 0.16 to 1.04 s in ten runs on one CPU. A first version asserted on the
        // 500 ms after the close, and H received nothing in them in one CI run and in one run on one CPU
        long closeSeen = System.nanoTime();
        long writtenAtClose = toH.written.get();
        long before = sinkH.received.get();
        long deadline = closeSeen + TimeUnit.SECONDS.toNanos(10);
        while (sinkH.received.get() < writtenAtClose && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        long tookNs = System.nanoTime() - closeSeen;
        long after = sinkH.received.get();
        System.out.printf("relay-buffer stall, receiver keeping up: held for H just before the close %d (low-water"
                + " %d), H had received %d of the %d bytes A had written for it when the close was seen and %d"
                + " %.2f s later%n", heldForH[0], MIB / 2, before, writtenAtClose, after, sec(tookNs));
        assertTrue(heldForH[0] < MIB / 2, "H held less than the low-water mark at the stall: " + heldForH[0]);
        assertTrue(toH.stream.isActive(), "H's circuit survived the stall of A's connection");
        assertTrue(after >= writtenAtClose, "and keeps streaming: within 10 s H received what A had written for it"
                + " by the close, " + after + " of " + writtenAtClose);
        assertEquals(1, relayHub.circuitsClosedForBuffer(), "only B's circuit was closed");
        assertTrue(sinkH.inOrder.get(), "in order");
        toH.stop();
    }

    /**
     * Writes the sink sequence at a steady rate, 16 KiB every 5 ms (3.2 MB/s), on the stream's own loop while it
     * is open: a healthy circuit whose receiver keeps up.
     */
    static final class RatePump {
        private static final int CHUNK = 16 * 1024;
        final Channel stream;
        final AtomicLong written = new AtomicLong(1);   // byte 0 went first, to prove the circuit
        private volatile boolean stopped;

        RatePump(Stream s) {
            this.stream = nettyOf(s);
        }

        void start() {
            stream.eventLoop().execute(this::run);
        }

        void stop() {
            stopped = true;
        }

        private void run() {
            if (stopped || !stream.isActive()) {
                return;
            }
            long pos = written.get();
            byte[] b = new byte[CHUNK];
            for (int i = 0; i < CHUNK; i++) {
                b[i] = (byte) ((pos + i) % 251);
            }
            stream.writeAndFlush(Unpooled.wrappedBuffer(b));
            written.addAndGet(CHUNK);
            stream.eventLoop().schedule(this::run, 5, TimeUnit.MILLISECONDS);
        }
    }

    /** {@code n} receivers that stop reading, each fed by its own sender; returns the pumps, not yet started. */
    private List<Pump> stalledReceivers(Host hub, int n, List<Host> receivers, List<Host> senders) throws Exception {
        List<Pump> pumps = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            receivers.add(node(null, circuit(hub)));
        }
        for (Host b : receivers) {
            Host a = node(null, circuit(hub));
            senders.add(a);
            pumps.add(new Pump(sink(a, b), 64 * MIB));
            connection(b, hub).config().setAutoRead(false);
        }
        return pumps;
    }

    @Test
    void atTheHubWideCapTheHubClosesTheReceiverConnectionsHoldingTheMostAndTheyReserveAgain() throws Exception {
        // eight stalled receivers each paused near the 1 MiB mark would hold ~9 MiB: the 4 MiB hub-wide cap is
        // reached; the stall and drain limits (60 s) close nothing in the run
        int n = 8;
        long hubCap = 4 * MIB;
        RelayHub relayHub = hub(MIB, hubCap, 60_000, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        List<Host> receivers = new ArrayList<>();
        List<Host> senders = new ArrayList<>();
        List<Pump> pumps = stalledReceivers(hub, n, receivers, senders);
        List<Channel> hubToSenders = new ArrayList<>();
        List<Channel> hubToReceivers = new ArrayList<>();
        List<Channel> receiversToHub = new ArrayList<>();
        senders.forEach(a -> hubToSenders.add(connection(hub, a)));
        receivers.forEach(b -> hubToReceivers.add(connection(hub, b)));
        receivers.forEach(b -> receiversToHub.add(connection(b, hub)));

        long peak;
        long longestAtCapMs;
        try (Sampler sampler = new Sampler(relayHub, hubCap)) {
            pumps.forEach(Pump::start);
            awaitQuiet(pumps, 500);
            peak = sampler.peak(relayHub);
            longestAtCapMs = TimeUnit.NANOSECONDS.toMillis(sampler.longestAtOrAboveNs.get());
        }
        long buffered = relayHub.bufferedBytes();
        System.out.printf("relay-buffer hub cap: receivers=%d hubCap=%d peak=%d overshoot=%d longestAtCapMs=%d"
                        + " bufferedAfter=%d connectionsClosed=%d circuitsClosed=%d%n", n, hubCap, peak,
                peak - hubCap, longestAtCapMs, buffered, relayHub.connectionsClosedForBuffer(),
                relayHub.circuitsClosedForBuffer());
        assertTrue(relayHub.connectionsClosedForBuffer() >= 1, "receiver connections closed at the hub-wide cap");
        assertEquals(0, relayHub.circuitsClosedForBuffer(), "no circuit closed for buffering: the receivers'"
                + " connections were");
        assertTrue(buffered < hubCap, "back under the hub-wide cap: " + buffered);
        // measured 2-5 ms at a time over ten runs (before the change: until the end of the run, 12.6 s); 100 ms
        // leaves room for a loaded machine and still fails a hub that waits for the drain limit
        assertTrue(longestAtCapMs <= 100, "at or above the hub-wide cap for at most 100 ms at a time: "
                + longestAtCapMs + " ms");
        assertTrue(peak <= hubCap + hubCapSlack(n), "total buffered " + peak + " within the hub-wide cap + "
                + hubCapSlack(n));
        long closed = hubToReceivers.stream().filter(ch -> !ch.isActive()).count();
        assertEquals(relayHub.connectionsClosedForBuffer(), closed, "each closed receiver connection counted once");

        // a closed receiver is alive: once it reads again it sees the close and reserves on a new connection
        // (while its reads stay off it sees nothing until its own PONG timeout); the senders keep theirs
        for (int i = 0; i < n; i++) {
            if (!hubToReceivers.get(i).isActive()) {
                receiversToHub.get(i).config().setAutoRead(true);
            }
        }
        await(() -> relayHub.reservations() == 2 * n, "every node to hold a reservation again");
        for (int i = 0; i < n; i++) {
            if (!hubToReceivers.get(i).isActive()) {
                Host b = receivers.get(i);
                Channel old = receiversToHub.get(i);
                await(() -> connectionsTo(b, hub.getPeerId()).stream().map(c -> nettyOf(c))
                        .anyMatch(ch -> ch != old && ch.isActive()), "a closed receiver's new connection");
            }
            assertSame(hubToSenders.get(i), connection(hub, senders.get(i)), "a sender keeps its connection");
            assertTrue(hubToSenders.get(i).isActive());
        }
    }

    @Test
    void atTheHubWideCapTheHubClosesTheConnectionHoldingTheMostNotTheOneForwardedTo() throws Exception {
        // B1 stops and fills to its plateau above the 1 MiB mark; A1 is paused and forwards nothing more. Then B2
        // stops and A2 fills it: the total reaches the 1.5 MiB hub-wide cap on a forward to B2 while B2 holds less
        // than B1, so the connection holding the most is B1 and the receiver of the circuit that forwarded is B2
        long hubCap = MIB + MIB / 2;
        RelayHub relayHub = hub(MIB, hubCap, 60_000, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b1 = node(null, circuit(hub));
        Host b2 = node(null, circuit(hub));
        Host a1 = node(null, circuit(hub));
        Host a2 = node(null, circuit(hub));
        Channel hubToB1 = connection(hub, b1);
        Channel hubToB2 = connection(hub, b2);
        Channel hubToA1 = connection(hub, a1);
        Pump p1 = new Pump(sink(a1, b1), 64 * MIB);
        Pump p2 = new Pump(sink(a2, b2), 64 * MIB);
        connection(b1, hub).config().setAutoRead(false);
        connection(b2, hub).config().setAutoRead(false);
        p1.start();
        awaitQuiet(List.of(p1), 500);
        // B1's plateau is the 16th frame, the first above the mark (1,066,158 bytes in most runs). After the hub
        // paused A1, B1's kernel can still take a frame of it: one CI run read 999,517 here, 15 frames, under the
        // mark. A1 stays paused until B1 holds less than half the mark, so the scenario is unchanged: it needs A1
        // paused, and B1 holding more than B2 can before the total reaches the hub-wide cap (half the cap, plus
        // the frame B2's last forward adds)
        long heldB1 = RelayHub.held(hubToB1);
        assertTrue(!hubToA1.config().isAutoRead(), "the hub holds A1's socket paused");
        assertTrue(heldB1 > hubCap / 2 + FRAME && heldB1 < hubCap, "B1 at its plateau, more than half the hub-wide"
                + " cap and a frame, and below the cap: " + heldB1);
        assertEquals(0, relayHub.connectionsClosedForBuffer());

        long[] heldB2AtCap = {-1};
        try (FirstTimes t = new FirstTimes(() -> {
            if (relayHub.connectionsClosedForBuffer() == 0) {
                heldB2AtCap[0] = RelayHub.held(hubToB2);
                return false;
            }
            return true;
        })) {
            p2.start();
            await(() -> relayHub.connectionsClosedForBuffer() >= 1, "the hub-wide cap to close a receiver connection");
            awaitQuiet(List.of(p2), 500);
        }
        System.out.printf("relay-buffer hub cap, holder vs forwarded-to: B1 held %d, B2 held %d just before the"
                        + " close, B1 open=%b B2 open=%b connectionsClosed=%d circuitsClosed=%d%n", heldB1,
                heldB2AtCap[0], hubToB1.isActive(), hubToB2.isActive(), relayHub.connectionsClosedForBuffer(),
                relayHub.circuitsClosedForBuffer());
        assertTrue(heldB2AtCap[0] < heldB1, "B2, the receiver forwarded to, held less than B1 at the cap: "
                + heldB2AtCap[0] + " < " + heldB1);
        await(() -> !hubToB1.isActive(), "B1's connection, the one holding the most, to close");
        assertTrue(hubToB2.isActive(), "B2's connection, the receiver of the forwarding circuit, stays open");
        assertEquals(1, relayHub.connectionsClosedForBuffer(), "one connection closed");
        assertEquals(0, relayHub.circuitsClosedForBuffer(), "no circuit closed for buffering");
        assertTrue(p2.stream.isActive(), "A2's circuit to B2 stays open");
    }

    @Test
    void atTheHubWideCapHealthyCircuitsSurviveAndNewOnesOpen() throws Exception {
        // six stalled receivers push the hub to its 4 MiB cap; the healthy pairs' receivers drain as they go
        long hubCap = 4 * MIB;
        RelayHub relayHub = hub(MIB, hubCap, 60_000, 60_000);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host h1 = node(null, circuit(hub));
        Host h2 = node(null, circuit(hub));
        Host h3 = node(null, circuit(hub));
        Host h4 = node(null, circuit(hub));
        List<Pump> pumps = stalledReceivers(hub, 6, new ArrayList<>(), new ArrayList<>());
        Sink toH2 = sinks.get(h2.getPeerId());
        Sink toH4 = sinks.get(h4.getPeerId());
        RatePump streaming = new RatePump(sink(h1, h2));
        streaming.start();
        Thread.sleep(300);
        assertTrue(toH2.received.get() > 1, "the healthy circuit streams before the fill");

        pumps.forEach(Pump::start);
        await(() -> relayHub.bufferedPeakBytes() >= hubCap, "the stalled receivers to bring the hub to its cap");
        long atCap = System.nanoTime();
        Thread.sleep(200);
        long before = toH2.received.get();
        Thread.sleep(500);
        long during = toH2.received.get() - before;
        System.out.printf("relay-buffer collateral: healthy circuit open=%b, received %d bytes in the 500 ms after"
                        + " the cap, circuitsClosed=%d connectionsClosed=%d%n", streaming.stream.isActive(), during,
                relayHub.circuitsClosedForBuffer(), relayHub.connectionsClosedForBuffer());
        assertTrue(streaming.stream.isActive(), "the healthy circuit streaming at the cap is still open");
        assertTrue(during > 0, "and its bytes keep arriving");

        // a new circuit between two healthy nodes, right after the cap
        long openedAfterMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - atCap);
        RatePump fresh = new RatePump(sink(h3, h4));
        fresh.start();
        Thread.sleep(500);
        long freshBefore = toH4.received.get();
        Thread.sleep(500);
        System.out.printf("relay-buffer collateral: new circuit opened %d ms after the cap, open=%b, received %d"
                        + " bytes in 500 ms%n", openedAfterMs, fresh.stream.isActive(),
                toH4.received.get() - freshBefore);
        assertTrue(fresh.stream.isActive(), "the new circuit is open");
        assertTrue(toH4.received.get() > freshBefore, "and its bytes arrive");
        assertTrue(streaming.stream.isActive(), "the first healthy circuit is still open");
        assertEquals(0, relayHub.circuitsClosedForBuffer(), "neither healthy circuit was closed for buffering");
        streaming.stop();
        fresh.stop();
    }

    @Test
    void bufferLimitsAreChecked() {
        hub(2, 2, 1, 1);   // the smallest accepted: a low-water mark of 1 byte
        assertThrows(IllegalArgumentException.class, () -> hub(1, 64, 1, 1), "no positive low-water mark");
        assertThrows(IllegalArgumentException.class, () -> hub(MIB, MIB - 1, 1, 1), "hub-wide cap below the mark");
        assertThrows(IllegalArgumentException.class, () -> hub(MIB, 64 * MIB, 0, 1), "stallMs");
        assertThrows(IllegalArgumentException.class, () -> hub(MIB, 64 * MIB, 1, 0), "drainStallMs");
        assertThrows(IllegalArgumentException.class, () -> hub(MIB, 64 * MIB, -1, 1), "negative stallMs");
    }

    @Test
    @EnabledOnOs(value = OS.LINUX, disabledReason = "macOS grows a socket buffer again after it was set, so the requested size does not hold")
    void eachEndOfAReservedNodesHubConnectionSetsItsSocketBuffer() throws Exception {
        // when a node reserves, the hub sets SO_RCVBUF on that node's connection and the node SO_SNDBUF on
        // its end; the test hooks report what each read back. On Linux the JDK reports a request as
        // min(request, net.core.rmem_max or wmem_max), and /proc/sys/net/core is not readable in a container's
        // network namespace, so the host's clamp is read from a scratch socket (the largest request, read back) and
        // each read-back must equal min(size, that clamp): 65,536 on the machines this ran on (clamp 212,992)
        int size = 65_536;
        int rcvClamp;
        int sndClamp;
        try (SocketChannel probe = SocketChannel.open()) {
            probe.setOption(StandardSocketOptions.SO_RCVBUF, Integer.MAX_VALUE);
            probe.setOption(StandardSocketOptions.SO_SNDBUF, Integer.MAX_VALUE);
            rcvClamp = probe.getOption(StandardSocketOptions.SO_RCVBUF);
            sndClamp = probe.getOption(StandardSocketOptions.SO_SNDBUF);
        }
        int rcv = Math.min(size, rcvClamp);
        int snd = Math.min(size, sndClamp);
        System.out.printf("relay socket buffers: requested %d; the host's clamp read back as SO_RCVBUF %d, SO_SNDBUF"
                + " %d%n", size, rcvClamp, sndClamp);
        RelayHub relayHub = new RelayHub(Set.of(), RelayHub.DEFAULT_HIGH_WATER, size);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, Set.of(), (u, r) -> new HubRelayTransport(u, r, size), circuit(hub));
        Channel hubToB = connection(hub, b);
        Channel bToHub = connection(b, hub);
        await(() -> RelayHub.receiveBufferBytes(hubToB) != 0, "the hub to set B's receive buffer");
        assertEquals(rcv, RelayHub.receiveBufferBytes(hubToB), "the hub's SO_RCVBUF for B, read back");
        assertEquals(rcv, (int) hubToB.config().getOption(ChannelOption.SO_RCVBUF));
        assertEquals(snd, relayTransport(b).sendBufferBytes(), "B's SO_SNDBUF to the hub, read back");
        assertEquals(snd, (int) bToHub.config().getOption(ChannelOption.SO_SNDBUF));
        assertEquals(0, relayHub.socketBufferFailures());
        assertEquals(0, relayTransport(b).socketBufferFailures());
        // B reserves again on the same connection: the hub leaves the buffer it set alone, B sets its own again
        Stream first = relayHub.controlStream(b.getPeerId());
        first.close();
        await(() -> relayHub.controlStream(b.getPeerId()) != null && relayHub.controlStream(b.getPeerId()) != first,
                "B to reserve again");
        assertSame(hubToB, connection(hub, b), "on the same connection");
        assertEquals(rcv, RelayHub.receiveBufferBytes(hubToB));
        assertEquals(0, relayHub.socketBufferFailures());
        // B's side: its reservation is active again only after it set its buffer
        await(() -> relayTransport(b).getActiveListeners() == 1, "B's reservation to be active again");
        assertEquals(snd, relayTransport(b).sendBufferBytes(), "B's SO_SNDBUF to the hub after reserving again");
        assertEquals(0, relayTransport(b).socketBufferFailures());

        // 0: neither end sets anything
        RelayHub off = new RelayHub(Set.of(), RelayHub.DEFAULT_HIGH_WATER, 0);
        Host hub2 = node(off, "/ip4/127.0.0.1/tcp/0");
        Host c = node(null, Set.of(), (u, r) -> new HubRelayTransport(u, r, 0), circuit(hub2));
        assertEquals(1, off.reservations());
        assertEquals(0, RelayHub.receiveBufferBytes(connection(hub2, c)));
        assertEquals(0, relayTransport(c).sendBufferBytes());
        assertThrows(IllegalArgumentException.class, () -> new RelayHub(Set.of(), RelayHub.DEFAULT_HIGH_WATER, -1));
    }

    // ------------------------------------------------------------------------------------------------------------
    // A node keeps its reservation while its hub connection is backed up. Production timing throughout:
    // PING every 30 s, PONG limit 40 s, stall limit 5 s, control idle 60 s, mark 1 MiB, default kernel buffers.
    // The one exception is the stall limit of the two tests that throttle a sender: THROTTLED_STALL_MS.

    /**
     * These tests reproduce a backlog queued in the kernel buffers of a node's hub connection, so the hub and
     * every node in them keep the kernel's default buffers ({@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES} 0), with which
     * the figures in {@code docs/RELAY_MEASUREMENTS.md} were measured. In one run at the default size the
     * hub read a hung sender's last byte 4.8 s after it hung (23-29 s with these buffers): that test then no longer
     * reproduces a sender whose backlog the hub reads long after it hung. The other two passed at the default size
     * too (a slow reader's backlog 7.5 MB, against 7.8-10.5 MB with these buffers; the throttled sender's backlog
     * waits in its own outbound buffer, and the hub credited 9 checks either way), and keep these buffers so that
     * they run the setup measured.
     */
    private static final BiFunction<ConnectionUpgrader, RelayProtocol, HubRelayTransport> KERNEL_BUFFERS =
            (u, r) -> new HubRelayTransport(u, r, 0);

    /**
     * How long each liveness test watches: three of the node's checks (one per {@code PING_MS}, 30 s) and the hub's
     * 60 s control-idle limit passed at least once after the throttling starts.
     */
    private static final long OBSERVE_MS = 100_000;

    /**
     * The stall limit of the hub in the two tests whose senders the hub throttles for the whole run, behind a
     * receiver read at 350 KB/s. A pause of such a sender's socket lasted 4.1 to 5.1 s (the last pause of each of
     * 22 runs), on either side of the production limit of 5 s. A pause that reached that limit had its circuit
     * closed by the stall rule, as it should, and with the circuit the throttling these tests need ended: the
     * sender's PING then arrived, or the sender was never paused again. With the production limit two of three runs
     * of the first test failed that way in a Linux container, as three CI runs of 2026-12-12 had. Every other limit
     * of these hubs is the production one.
     */
    private static final long THROTTLED_STALL_MS = 30_000;

    /**
     * A hub with the production limits, except that a sender socket may stay paused for {@code stallMs}, and with the
     * kernel's default buffers as {@link #KERNEL_BUFFERS}.
     */
    private static RelayHub hubWithStallLimit(long stallMs) {
        return new RelayHub(Set.of(), RelayHub.DEFAULT_MAX_RESERVATIONS, RelayHub.DEFAULT_MAX_CIRCUITS,
                RelayHub.DEFAULT_ACCEPT_TIMEOUT_MS, RelayHub.DEFAULT_HIGH_WATER, 64 * RelayHub.DEFAULT_HIGH_WATER,
                stallMs, RelayHub.DEFAULT_DRAIN_STALL_MS, 0);
    }

    /**
     * Throttles a connection socket's reads at the socket, so the backlog waits in the kernel buffers as behind a slow
     * reader: auto-read off, and every {@code periodMs} one read while a token bucket of {@code bytesPerTick} per tick
     * (refilled to at most one tick's credit) has credit. The bucket is charged after the read, so one read can
     * overshoot a tick's credit and the next ticks pay it back: the read rate averages at most {@code bytesPerTick}
     * per {@code periodMs} over time, but it is not capped, and a short window can read faster.
     */
    static final class Throttle extends ChannelDuplexHandler {
        final AtomicLong released = new AtomicLong();
        private final ScheduledFuture<?> task;
        private final Channel ch;
        private final int bytesPerTick;
        private long budget;
        private boolean mine;
        private ChannelHandlerContext ctx;

        Throttle(Channel ch, int bytesPerTick, long periodMs) {
            this.ch = ch;
            this.bytesPerTick = bytesPerTick;
            ch.config().setAutoRead(false);
            ch.pipeline().addFirst("relay-test-throttle", this);
            task = ch.eventLoop().scheduleAtFixedRate(this::tick, periodMs, periodMs, TimeUnit.MILLISECONDS);
        }

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            this.ctx = ctx;
        }

        @Override
        public void read(ChannelHandlerContext ctx) {
            if (mine) {
                ctx.read();
            }
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            int n = ((ByteBuf) msg).readableBytes();
            budget -= n;
            released.addAndGet(n);
            ctx.fireChannelRead(msg);
        }

        private void tick() {
            if (!ch.isActive()) {
                return;
            }
            budget = Math.min(budget + bytesPerTick, bytesPerTick);
            if (budget > 0) {
                mine = true;
                try {
                    ctx.read();
                } finally {
                    mine = false;
                }
            }
        }

        void stop() {
            task.cancel(false);
        }
    }

    /**
     * Writes the sink sequence without checking writability: one fixed
     * 64,256-byte chunk (251 × 256, so the sequence repeats in it) at a time while the sender connection's outbound
     * buffer holds less than {@code cap}, at most 256 writes per pass, then again 1 ms later, on the stream's loop.
     */
    static final class Flood {
        static final int CHUNK = 251 * 256;
        private static final byte[] PATTERN = new byte[CHUNK];

        static {
            for (int i = 0; i < CHUNK; i++) {
                PATTERN[i] = (byte) (i % 251);
            }
        }

        final Channel stream;
        final Channel root;
        final long cap;
        final AtomicLong written = new AtomicLong(1);   // byte 0 went first, to prove the circuit

        Flood(Stream s, long cap) {
            this.stream = nettyOf(s);
            this.root = root(stream);
            this.cap = cap;
        }

        void start() {
            stream.eventLoop().execute(() -> {
                byte[] align = new byte[250];   // 1..250 after byte 0, so the next byte is position 251, value 0
                for (int i = 0; i < align.length; i++) {
                    align[i] = (byte) (i + 1);
                }
                stream.writeAndFlush(Unpooled.wrappedBuffer(align));
                written.set(251);
                run();
            });
        }

        private void run() {
            for (int n = 0; n < 256 && stream.isActive() && RelayHub.pending(root) < cap; n++) {
                stream.writeAndFlush(Unpooled.wrappedBuffer(PATTERN));
                written.addAndGet(CHUNK);
            }
            if (stream.isActive()) {
                stream.eventLoop().schedule(this::run, 1, TimeUnit.MILLISECONDS);
            }
        }
    }

    /** Runs {@code look} every 20 ms on its own thread until closed. */
    static final class Every20Ms implements AutoCloseable {
        private final Thread thread;
        private volatile boolean running = true;

        Every20Ms(Runnable look) {
            thread = new Thread(() -> {
                while (running) {
                    look.run();
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            }, "relay-liveness-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            thread.join(5_000);
        }
    }

    /** Stamps the {@link System#nanoTime} of each read at the head of a channel's pipeline: the test's own clock. */
    static final class LastRead extends ChannelInboundHandlerAdapter {
        final AtomicLong at = new AtomicLong(-1);

        LastRead(Channel ch) {
            ch.pipeline().addFirst("relay-test-last-read", this);
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            at.set(System.nanoTime());
            ctx.fireChannelRead(msg);
        }
    }

    private static HubRelayTransport relayTransport(Host host) {
        return (HubRelayTransport) host.getNetwork().getTransports().stream()
                .filter(t -> t instanceof HubRelayTransport).findFirst().orElseThrow();
    }

    /** {@code from}'s one connection to {@code peer}. */
    private static Connection theConnection(Host from, Host peer) {
        List<Connection> c = connectionsTo(from, peer.getPeerId());
        assertEquals(1, c.size(), "one connection from " + from.getPeerId() + " to " + peer.getPeerId());
        return c.get(0);
    }

    private static double sec(long nanos) {
        return nanos / 1e9;
    }

    /**
     * The SO_RCVBUF of B's hub connection and the SO_SNDBUF of the hub's socket to B in
     * {@link #aSlowReaderKeepsItsHubConnectionWhileItsBacklogDrains}: the default {@code net.core.rmem_max} and
     * {@code wmem_max} of Linux, so a stock kernel grants it as asked (and doubles it for its own accounting).
     */
    private static final int BUFFER_BYTES = 212_992;

    @Test
    @Timeout(200)   // 20 s after B reserved, then OBSERVE_MS (100 s): measured 126 s in all, so 74 s to spare
    void aSlowReaderKeepsItsHubConnectionWhileItsBacklogDrains() throws Exception {
        // A writes only while writable, B's hub socket is read through a throttle of
        // 200 bytes per 10 ms tick (20 KB/s). The stall rule closes the circuit about 5.2 s in, so
        // B then reads a finite backlog. B checks the hub every PING_MS (30 s) after it reserved, with a PONG limit of
        // 40 s (HubRelayTransport.ping): the 30 s check passes on the reservation's own PONG time, and the 60 s check
        // passes on bytes from the hub alone (keptByTraffic) only if the hub's PONG to B's 30 s PING has not reached
        // B by then. B's PING reaches the hub at once; the PONG waits behind every byte queued for B before it. On
        // an older build B dropped its own hub connection at that 60 s check (measured: 59.6-59.9 s): bytes
        // from the hub kept arriving, but no PONG had
        // What this test fixes: the hub's mark (DEFAULT_HIGH_WATER, 1 MiB) and the two socket buffers that hold the rest
        // of B's backlog, B's SO_RCVBUF and the SO_SNDBUF of the hub's socket to B, each set to BUFFER_BYTES after
        // connect (the kernel then no longer autotunes them; each counts 425,984 bytes in its own accounting). The
        // backlog sits in the hub's outbound buffer for B (RelayHub.held) and in those two kernel queues. The stall
        // rule closes the one circuit about 5.2 s in (asserted below): RelayHub.recheck closes it only while the hub
        // holds at least lowWater (half the mark, 524,288 bytes) for B, and B, reading at most about 0.17 MB in 5 s,
        // cannot bring the hub below that, so the hub never resumes A first. Ahead of the PONG to B's 30 s PING:
        // that held figure, plus what the two queues hold, less what B reads between the close and the PING (about
        // 0.1 MB, plus up to one 64 KiB read ahead of the bucket). The test does not assert how much the two queues
        // hold. Counting the hub's queue at two thirds of its buffer (about 0.27 MB, where the kernel lets Netty
        // refill it while the hub holds bytes for B) and B's queue as empty: 0.52 + 0.27 - 0.17 = 0.63 MB, 31 s at
        // 20 KB/s, so the PONG reaches B at about 61 s or later, after the 60 s check. Measured with these sizes: the
        // two queues held 0.65-0.79 MB of wire bytes (Noise and mplex framed) at the close, and the PONG reached B
        // at 105.8-106.2 s, after the 90 s check too. The result line prints "B read", the bytes the throttle let
        // through in 100 s; a total under 2.0 MB, what 20 KB/s reads in 100 s, shows that B read the whole backlog.
        // Nothing asserted needs that drain: a later PONG only means more checks pass on traffic.
        // connectionsClosedForBuffer() == 0 rests on the hub's drain watch (RelayHub.DrainWatch.tick) seeing a new
        // minimum of what it holds for B within drainStallMs (30 s): runs at this rate saw one every 8 to
        // 13 s
        // The earlier version left both buffers to the kernel's autotuning and read at 120 KB/s: it needed 3.6 MB
        // ahead of the PONG. When B's receive buffer did not grow before the close, 3.7 MB were queued in all, the
        // PONG reached B at about 51 s, and the test failed on keptByTraffic. A first version of that one
        // started the throttle about 3 s after B reserved: the backlog drained before the 60 s check, and B kept
        // its connection on an older build too. The nodes still keep the kernel's buffers
        // otherwise (KERNEL_BUFFERS), as the class's other liveness tests do
        RelayHub relayHub = new RelayHub(Set.of(), RelayHub.DEFAULT_HIGH_WATER, 0);   // production, KERNEL_BUFFERS
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, Set.of(), KERNEL_BUFFERS, circuit(hub));
        long bReserved = System.nanoTime();   // the start returns once the first reservation attempt ended
        assertEquals(1, relayHub.reservations(), "B reserved during its start");
        Host a = node(null, Set.of(), KERNEL_BUFFERS, circuit(hub));
        Connection bConn = theConnection(b, hub);
        Channel bToHub = nettyOf(bConn);
        Channel hubToB = connection(hub, b);
        bToHub.config().setOption(ChannelOption.SO_RCVBUF, BUFFER_BYTES);
        hubToB.config().setOption(ChannelOption.SO_SNDBUF, BUFFER_BYTES);
        int bReceiveBuffer = bToHub.config().getOption(ChannelOption.SO_RCVBUF);
        int hubSendBuffer = hubToB.config().getOption(ChannelOption.SO_SNDBUF);
        String precondition = " (a precondition, not the behaviour under test: this host grants less than the "
                + BUFFER_BYTES + " bytes the backlog arithmetic needs)";
        assertEquals(BUFFER_BYTES, bReceiveBuffer, "B's SO_RCVBUF on its hub connection" + precondition);
        assertEquals(BUFFER_BYTES, hubSendBuffer, "the SO_SNDBUF of the hub's socket to B" + precondition);
        Pump pump = new Pump(sink(a, b), Long.MAX_VALUE);
        Sink sink = sinks.get(b.getPeerId());
        AtomicInteger minReservations = new AtomicInteger(Integer.MAX_VALUE);
        AtomicLong circuitClosedNs = new AtomicLong(-1);
        long peak;
        long wait = bReserved + TimeUnit.SECONDS.toNanos(20) - System.nanoTime();
        assertTrue(wait > 0, "the setup after B reserved took 20 s or more, " + sec(-wait) + " s over");
        TimeUnit.NANOSECONDS.sleep(wait);
        long start = System.nanoTime();
        Throttle throttle = new Throttle(bToHub, 200, 10);   // 20 KB/s
        try (Sampler sampler = new Sampler(relayHub);
             Every20Ms look = new Every20Ms(() -> {
                 minReservations.accumulateAndGet(relayHub.reservations(), Math::min);
                 if (relayHub.circuitsClosedForBuffer() > 0) {
                     circuitClosedNs.compareAndSet(-1, System.nanoTime() - start);
                 }
             })) {
            pump.start();
            Thread.sleep(OBSERVE_MS);
            peak = sampler.peak(relayHub);
        } finally {
            throttle.stop();
        }
        long tookNs = System.nanoTime() - start;
        System.out.printf("relay-liveness slow reader: observed %.1f s, B read %d bytes (%.0f B/s), received %d,"
                        + " A wrote %d, circuit closed by the stall rule at %.2f s, B's checks kept by traffic %d,"
                        + " hub reservations at least %d, peak held %d, circuitsClosed=%d connectionsClosed=%d,"
                        + " B's connection kept=%b, B's SO_RCVBUF %d, hub's SO_SNDBUF to B %d%n", sec(tookNs),
                throttle.released.get(),
                throttle.released.get() / sec(tookNs), sink.received.get(), pump.written.get(),
                circuitClosedNs.get() < 0 ? -1 : sec(circuitClosedNs.get()), relayTransport(b).keptByTraffic(),
                minReservations.get(), peak, relayHub.circuitsClosedForBuffer(),
                relayHub.connectionsClosedForBuffer(), connectionsTo(b, hub.getPeerId()).equals(List.of(bConn)),
                bReceiveBuffer, hubSendBuffer);
        List<Connection> now = connectionsTo(b, hub.getPeerId());
        assertEquals(1, now.size(), "B holds one hub connection: " + now);
        assertSame(bConn, now.get(0), "B kept its hub connection");
        assertTrue(bToHub.isActive(), "and it is open");
        assertTrue(minReservations.get() >= 2, "the hub never dropped a reservation: " + minReservations.get());
        assertTrue(relayTransport(b).keptByTraffic() >= 1, "a check of B's passed on bytes from the hub alone");
        assertTrue(sink.inOrder.get(), "in order");
        assertTrue(peak <= MIB + SLACK, "held for B at most the mark + " + SLACK + ": " + peak);
        assertEquals(0, relayHub.connectionsClosedForBuffer());
        assertEquals(1, relayHub.circuitsClosedForBuffer(), "the stall rule closed the one circuit, as the backlog"
                + " arithmetic assumes");
    }

    @Test
    @Timeout(200)   // OBSERVE_MS (100 s) after a setup of a few seconds: measured 106 s in all
    void aThrottledSenderKeepsItsReservationOnBothClocks() throws Exception {
        // B's hub socket read at 350 KB/s, A ignores writability. No pause of A's socket reaches
        // the stall limit (THROTTLED_STALL_MS), so the hub throttles A all along and A's PING waits behind its own
        // data. On an older build A's first PING never reached the hub: the hub dropped A's reservation at 59.8-59.95 s
        // ("no PING") and A its connection 1-2 ms later ("stopped answering")
        RelayHub relayHub = hubWithStallLimit(THROTTLED_STALL_MS);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b = node(null, Set.of(), KERNEL_BUFFERS, circuit(hub));
        Host a = node(null, Set.of(), KERNEL_BUFFERS, circuit(hub));
        Connection aConn = theConnection(a, hub);
        Channel hubToA = connection(hub, a);
        Channel bToHub = connection(b, hub);
        Stream aControl = relayHub.controlStream(a.getPeerId());
        Flood flood = new Flood(sink(a, b), 32 * MIB);
        Sink sink = sinks.get(b.getPeerId());
        AtomicBoolean aKept = new AtomicBoolean(true);
        AtomicLong aDroppedNs = new AtomicLong(-1);
        AtomicLong samples = new AtomicLong();
        AtomicLong pausedSamples = new AtomicLong();
        long peak;
        long start = System.nanoTime();
        Throttle throttle = new Throttle(bToHub, 3_500, 10);   // 350 KB/s
        try (Sampler sampler = new Sampler(relayHub);
             Every20Ms look = new Every20Ms(() -> {
                 samples.incrementAndGet();
                 if (!hubToA.config().isAutoRead()) {
                     pausedSamples.incrementAndGet();
                 }
                 if (relayHub.controlStream(a.getPeerId()) != aControl && aKept.getAndSet(false)) {
                     aDroppedNs.set(System.nanoTime() - start);
                 }
             })) {
            flood.start();
            Thread.sleep(OBSERVE_MS);
            peak = sampler.peak(relayHub);
        } finally {
            throttle.stop();
        }
        long tookNs = System.nanoTime() - start;
        System.out.printf("relay-liveness throttled sender: observed %.1f s, hub held A paused in %.1f%% of samples,"
                        + " A wrote %d, B read %d bytes (%.0f B/s), received %d, A's reservation at the hub kept=%b"
                        + " (dropped at %.2f s), hub checks credited %d, A's checks kept by traffic %d, peak held %d,"
                        + " circuitsClosed=%d connectionsClosed=%d%n", sec(tookNs),
                100.0 * pausedSamples.get() / Math.max(1, samples.get()), flood.written.get(),
                throttle.released.get(), throttle.released.get() / sec(tookNs), sink.received.get(), aKept.get(),
                aDroppedNs.get() < 0 ? -1 : sec(aDroppedNs.get()), relayHub.creditedChecks(),
                relayTransport(a).keptByTraffic(), peak, relayHub.circuitsClosedForBuffer(),
                relayHub.connectionsClosedForBuffer());
        assertTrue(pausedSamples.get() > 0, "the hub throttled A");
        List<Connection> now = connectionsTo(a, hub.getPeerId());
        assertEquals(1, now.size(), "A holds one hub connection: " + now);
        assertSame(aConn, now.get(0), "A kept its hub connection");
        assertTrue(aKept.get(), "the hub never dropped A's reservation");
        assertTrue(relayHub.creditedChecks() >= 1, "the hub kept A's reservation at least once without a PING");
        assertTrue(sink.inOrder.get(), "in order");
        assertTrue(peak <= MIB + SLACK, "held for B at most the mark + " + SLACK + ": " + peak);
        assertEquals(0, relayHub.connectionsClosedForBuffer());
        assertEquals(0, relayHub.circuitsClosedForBuffer(), "no pause of A's socket reached the stall limit");
    }

    @Test
    @Timeout(200)   // measured 108 s: A1 hangs at 10 s, the hub reads its last byte ~24 s later, then 60-65 s;
                    // its waits add up to at most 183 s (the budget below)
    void aSenderThatDiesWhileTheHubHoldsItPausedLosesItsReservation() throws Exception {
        // the edge of crediting traffic and pauses: two senders the hub throttles, each to its own receiver read at
        // 350 KB/s with a writer that ignores writability. While the hub holds its socket paused, A1 hangs (its
        // event loop stops: no byte, no PING, no close; its kernel still delivers what it had queued) and A2 stops
        // (its connection closes after the bytes queued in the kernel). An earlier measurement saw the hub read a closed sender's
        // backlog until 13-27 s after the close. Each must lose its reservation: A2 when the hub reads the close,
        // A1 at most the control-idle limit (60 s) plus one watch period, plus any delay of the hub's timer (the
        // assertion allows 2 s), after the last byte the hub reads from it.
        // The forward of A2's last bytes may pause A2's socket (block), and the hub reads the close only once it
        // resumes it (recheck: when B2 holds less than half the mark). A first version asserted the drop within 2 s
        // of the last byte: 0.00 s in four runs, 4.05 s in one run at 2 CPUs. If that pause lasts to the stall limit
        // instead, the hub closes the circuit first, and its write of that close fails on A2's closed socket and
        // closes the connection: A2 is dropped then, and the socket is never resumed (5.01 to 5.02 s after the
        // last byte in three runs at the production limit of 5 s, which the second version failed on)
        // Budget, so that a slow run ends on an assertion after the result line rather than on @Timeout(200): the
        // setup at most 20 s (asserted); 10 s for the hub to start throttling; at most 40 s to find A1 paused (30 s,
        // plus up to 10 s on the last look); and from A1's hang at most 113 s for A2's part (at most 30 + 10 s) and
        // the wait for both drops, which stops at A1's hang + 45 s (A1's backlog: the hub read its last byte
        // 22.2-28.5 s after the hang in the PR's runs, and tcp_wmem max 4 MiB + tcp_rmem max 6 MiB hold about 30 s at
        // 350 KB/s) + 67 s (A1's asserted bound below: control idle 60 s + WATCH_MS 5 s + 2 s) + 1 s. In all at most
        // 20 + 10 + 40 + 113 = 183 s, 17 s under the timeout. The wait also stops once A1 is still held 1 s past
        // that bound after the last byte the hub read from it: the assertion on A1 fails then either way
        long entered = System.nanoTime();
        RelayHub relayHub = hubWithStallLimit(THROTTLED_STALL_MS);
        Host hub = node(relayHub, "/ip4/127.0.0.1/tcp/0");
        Host b1 = node(null, Set.of(), KERNEL_BUFFERS, circuit(hub));
        Host b2 = node(null, Set.of(), KERNEL_BUFFERS, circuit(hub));
        Host a1 = node(null, Set.of(), KERNEL_BUFFERS, circuit(hub));
        Host a2 = node(null, Set.of(), KERNEL_BUFFERS, circuit(hub));
        Channel hubToA1 = connection(hub, a1);
        Channel hubToA2 = connection(hub, a2);
        Channel a1ToHub = connection(a1, hub);
        for (Channel other : List.of(hubToA1, hubToA2, connection(a2, hub), connection(b1, hub), connection(b2, hub),
                connection(hub, b1), connection(hub, b2))) {
            assertTrue(a1ToHub.eventLoop() != other.eventLoop(), "A1's loop runs no other end of these connections");
        }
        Stream control1 = relayHub.controlStream(a1.getPeerId());
        Stream control2 = relayHub.controlStream(a2.getPeerId());
        AtomicLong dropped1 = new AtomicLong(-1);
        AtomicLong dropped2 = new AtomicLong(-1);
        control1.closeFuture().thenRun(() -> dropped1.set(System.nanoTime()));
        control2.closeFuture().thenRun(() -> dropped2.set(System.nanoTime()));
        LastRead read1 = new LastRead(hubToA1);
        LastRead read2 = new LastRead(hubToA2);
        AtomicBoolean a2Reading = new AtomicBoolean(true);
        AtomicLong resumed2 = new AtomicLong(-1);   // the last time the hub resumed A2's socket, at 20 ms resolution
        Flood f1 = new Flood(sink(a1, b1), 32 * MIB);
        Flood f2 = new Flood(sink(a2, b2), 32 * MIB);
        Throttle t1 = new Throttle(connection(b1, hub), 3_500, 10);
        Throttle t2 = new Throttle(connection(b2, hub), 3_500, 10);
        CountDownLatch release = new CountDownLatch(1);
        long idleNs = TimeUnit.MILLISECONDS.toNanos(relayHub.controlIdleMs());
        long bound1Ns = idleNs + TimeUnit.MILLISECONDS.toNanos(RelayHub.WATCH_MS + 2_000);   // A1's drop, at most
        long start = System.nanoTime();
        assertTrue(start - entered <= TimeUnit.SECONDS.toNanos(20), "the setup took " + sec(start - entered)
                + " s, over the 20 s this method's budget allows");
        try (Every20Ms look = new Every20Ms(() -> {
            boolean reading = hubToA2.config().isAutoRead();
            if (reading && !a2Reading.getAndSet(true)) {
                resumed2.set(System.nanoTime());
            } else if (!reading) {
                a2Reading.set(false);
            }
        })) {
            f1.start();
            f2.start();
            Thread.sleep(10_000);   // the kernel buffers fill and the hub throttles both senders
            long hungAt = -1;
            for (long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30); hungAt < 0; ) {
                assertTrue(System.nanoTime() < deadline, "the hub paused A1 within 30 s, circuitsClosed="
                        + relayHub.circuitsClosedForBuffer());
                if (!hubToA1.config().isAutoRead()) {
                    CompletableFuture<Long> hung = new CompletableFuture<>();
                    a1ToHub.eventLoop().execute(() -> {
                        if (hubToA1.config().isAutoRead()) {
                            hung.complete(-1L);   // resumed meanwhile: try again
                            return;
                        }
                        hung.complete(System.nanoTime());
                        try {
                            release.await(180, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                    hungAt = hung.get(10, TimeUnit.SECONDS);
                }
                Thread.sleep(1);
            }
            long stoppedAt = -1;
            for (long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30); stoppedAt < 0; Thread.sleep(1)) {
                assertTrue(System.nanoTime() < deadline, "the hub paused A2 within 30 s, circuitsClosed="
                        + relayHub.circuitsClosedForBuffer());
                if (!hubToA2.config().isAutoRead()) {
                    stoppedAt = System.nanoTime();
                    a2.stop().get(10, TimeUnit.SECONDS);
                }
            }
            long slackNs = TimeUnit.SECONDS.toNanos(1);
            long deadline = hungAt + TimeUnit.SECONDS.toNanos(45) + bound1Ns + slackNs;   // the budget above
            for (long now = System.nanoTime(); now < deadline; now = System.nanoTime()) {
                boolean wait1 = dropped1.get() < 0 && now < read1.at.get() + bound1Ns + slackNs;
                if (!wait1 && dropped2.get() >= 0) {
                    break;
                }
                Thread.sleep(20);
            }
            long a2PausedAt = RelayHub.pausedSince(hubToA2);   // the start of the hub's last pause of A2's socket
            System.out.printf("relay-liveness dead while paused: setup %.2f s, A1 hung at %.2f s, the hub read its last"
                            + " byte %.2f s later and dropped its reservation %.2f s after that; A2 stopped at %.2f s,"
                            + " the hub read its last byte %.2f s later and dropped its reservation %.2f s after that"
                            + " (the hub last paused its socket %.2f s and last resumed it %.2f s after that byte); hub"
                            + " checks credited %d, circuitsClosed=%d connectionsClosed=%d%n", sec(start - entered),
                    sec(hungAt - start),
                    sec(read1.at.get() - hungAt), dropped1.get() < 0 ? -1 : sec(dropped1.get() - read1.at.get()),
                    sec(stoppedAt - start), sec(read2.at.get() - stoppedAt),
                    dropped2.get() < 0 ? -1 : sec(dropped2.get() - read2.at.get()),
                    sec(a2PausedAt - read2.at.get()), sec(resumed2.get() - read2.at.get()), relayHub.creditedChecks(),
                    relayHub.circuitsClosedForBuffer(), relayHub.connectionsClosedForBuffer());
            assertTrue(dropped1.get() > 0, "the hung sender lost its reservation");
            assertTrue(dropped2.get() > 0, "the stopped sender lost its reservation");
            assertTrue(read1.at.get() > hungAt, "the hub read A1's queued bytes after it hung");
            long after1 = dropped1.get() - read1.at.get();
            assertTrue(after1 >= idleNs - TimeUnit.MILLISECONDS.toNanos(100), "A1 kept its reservation for the"
                    + " control-idle limit after the last byte: " + sec(after1) + " s");
            assertTrue(after1 <= bound1Ns,
                    "A1 dropped within the control-idle limit + one watch period (5 s) + 2 s: " + sec(after1) + " s");
            // a pause ends within the stall limit plus one recheck; the 1 s allows for the sampler and the close
            long stallNs = TimeUnit.MILLISECONDS.toNanos(THROTTLED_STALL_MS);
            long readAgain = Math.max(read2.at.get(), resumed2.get());
            assertTrue(readAgain - read2.at.get() <= stallNs + TimeUnit.SECONDS.toNanos(1),
                    "the hub read A2's socket again within the stall limit after its last byte: "
                            + sec(readAgain - read2.at.get()) + " s");
            // no resume seen after a pause that A2's last bytes started: that pause ended at the stall limit
            boolean endedAtStallLimit = resumed2.get() < read2.at.get() && a2PausedAt >= read2.at.get();
            long closeSeen = endedAtStallLimit ? a2PausedAt + stallNs : readAgain;
            assertTrue(dropped2.get() - closeSeen <= TimeUnit.SECONDS.toNanos(1), "A2 dropped once the hub read its"
                    + " close: " + sec(dropped2.get() - closeSeen) + " s after "
                    + (endedAtStallLimit ? "its pause of A2's socket reached the stall limit"
                    : "it read A2's socket again"));
        } finally {
            release.countDown();
            t1.stop();
            t2.stop();
        }
    }
}
