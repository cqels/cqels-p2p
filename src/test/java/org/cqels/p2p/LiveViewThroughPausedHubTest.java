package org.cqels.p2p;

import io.libp2p.core.Connection;
import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.etc.util.netty.AbstractChildChannel;
import io.libp2p.protocol.ProtocolHandler;
import io.libp2p.transport.implementation.P2PChannelOverNetty;
import io.libp2p.transport.tcp.TcpTransport;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import org.cqels.engine.CQELSEngine;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.p2p.relay.HubRelayTransport;
import org.cqels.p2p.relay.RelayHub;
import org.cqels.p2p.relay.RelayProtocol;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A live-view subscriber whose hub connection the relay hub keeps pausing. P exports a live view and adds 50
 * records/s; S subscribes to it through the hub and also pumps bulk data, only while writable, through the hub to B,
 * whose hub socket the test reads at 350 KB/s. The hub then pauses S's socket for most of the run, and S's
 * live-view {@code ACK}s to P wait behind S's bulk data on that one connection. Production timing throughout, except
 * {@code CQELS_P2P_LV_SEND_QUEUE_FRAMES} 2,000: without the short socket buffers, P's send queue for S
 * then overflows at about 50 s (measured: 50.7 s) and S gets {@code GAP overflow}.
 *
 * <p>Linux loopback on one machine. The receiver's side, B's hub connection, has both its kernel buffers bounded by
 * the test ({@link #boundTheReceiversPath}): B's {@code SO_RCVBUF} and the hub's {@code SO_SNDBUF} towards B, each
 * {@link RelayHub#DEFAULT_SOCKET_BUFFER_BYTES}. Left to the kernel's autotuning on loopback (B's receive buffer grew
 * to about 2.5 MB), they held B's backlog, and the hub saw B drain only when the kernel let it write to B again, in
 * steps of about 1.4 MB: about 4 s at B's 350 KB/s. Each pause of S then lasted about one step (one run of 120 s on
 * the machine measured: median 4.07 s, longest 4.78 s; 4.97 s under CPU contention), within 0.2-1 s of the hub's
 * stall rule (a sender paused 5 s with its receiver still behind has that circuit closed), and on a CI runner
 * a pause passed it: the hub closed S's circuit to B, S's bulk data stopped, the hub no longer
 * paused S, and the second test's {@code GAP} never came. With the receiver's path bounded the pauses were
 * 1.45-2.38 s (64 pauses in one run of 120 s, 2026-12-13), and the second test's {@code GAP} came at 50.4 s as
 * before. S's side, the path under test, keeps the settings each test names. On a slow link B's backlog would wait in
 * the hub's send buffer and the network instead; that is not measured. Each test prints one result line, and fails
 * first, naming when, if the hub closed S's circuit for buffering anyway. A third test, off unless a system property
 * is set, runs the same scenario as the first at production defaults for 310 s: the acceptance runs, which are
 * made locally.
 */
class LiveViewThroughPausedHubTest {

    private static final String SINK_ID = "/cqels/test/sink/1.0";
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final SourceRef SRC = new SourceRef("urn:example:source:yard-A", "urn:example:source:yard-A/hw");
    private static final long MIB = 1024 * 1024;
    /** The hub's bound over the 1 MiB mark, as {@code HubRelayTransportTest.SLACK}: four 64 KiB frames + 1 KiB. */
    private static final long SLACK = 4 * (2 + 65_535 + 64) + 1024;
    /** The send-queue cap that overflows, without the short socket buffers, within the observed time. */
    private static final Map<String, String> LV = Map.of("CQELS_P2P_LV_SEND_QUEUE_FRAMES", "2000");
    private static final long FEED_EVERY_MS = 20;   // 50 records/s
    private static final int B_BYTES_PER_TICK = 3_500;   // every 10 ms: 350 KB/s
    private static final long OBSERVE_MS = 120_000;
    /** The setup (four nodes, S caught up, the S-to-B circuit open) must end within this, so waits stay bounded. */
    private static final long SETUP_BUDGET_MS = 60_000;

    private final List<Host> hosts = new ArrayList<>();
    private final List<CQELSEngine> engines = new ArrayList<>();
    private final List<P2pPlugin> plugins = new ArrayList<>();

    @AfterEach
    void tearDown() {
        for (int i = hosts.size() - 1; i >= 0; i--) {
            try {
                hosts.get(i).stop().get(10, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // best-effort cleanup
            }
        }
        for (int i = plugins.size() - 1; i >= 0; i--) {
            try {
                plugins.get(i).close();
            } catch (Exception ignored) {
                // best-effort cleanup
            }
        }
        engines.forEach(CQELSEngine::close);
        hosts.clear();
        plugins.clear();
        engines.clear();
    }

    // ------------------------------------------------------------------------------------------------ helpers

    private static Object field(Object o, String name) throws Exception {
        for (Class<?> c = o.getClass(); c != null; c = c.getSuperclass()) {
            try {
                Field f = c.getDeclaredField(name);
                f.setAccessible(true);
                return f.get(o);
            } catch (NoSuchFieldException ignored) {
                // up the hierarchy
            }
        }
        throw new NoSuchFieldException(name + " in " + o.getClass());
    }

    private static Channel nettyOf(Object p2pChannel) {
        return ((P2PChannelOverNetty) p2pChannel).getNettyChannel();
    }

    private static Channel root(Channel ch) {
        Channel c = ch;
        while (c instanceof AbstractChildChannel && c.parent() != null) {
            c = c.parent();
        }
        return c;
    }

    /** {@code from}'s one connection channel to {@code peer}. */
    private static Channel connection(Host from, PeerId peer) {
        List<Connection> c = from.getNetwork().getConnections().stream()
                .filter(x -> x.secureSession().getRemoteId().equals(peer)).toList();
        assertEquals(1, c.size(), "one connection from " + from.getPeerId() + " to " + peer);
        return nettyOf(c.get(0));
    }

    private static boolean await(BooleanSupplier condition, long ms) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.sleep(5);
        }
        return true;
    }

    private static int occurrences(Object msg, String s) {
        if (!(msg instanceof ByteBuf b)) {
            return 0;
        }
        String text = b.toString(b.readerIndex(), b.readableBytes(), StandardCharsets.ISO_8859_1);
        int n = 0;
        for (int i = text.indexOf(s); i >= 0; i = text.indexOf(s, i + s.length())) {
            n++;
        }
        return n;
    }

    private static double sec(long ms) {
        return ms / 1000.0;
    }

    /**
     * {@code /proc/sys/net/ipv4/<name>} (min, default and max bytes), or "n/a" where there is none: read as a
     * stream, since on JDK 17 {@code Files.readString} returns only the first byte of a {@code /proc} file, which
     * reports size 0.
     */
    private static String ipv4Setting(String name) {
        try (InputStream in = Files.newInputStream(Path.of("/proc/sys/net/ipv4", name))) {
            String v = new String(in.readAllBytes(), StandardCharsets.US_ASCII);
            return "[" + v.trim().replaceAll("\\s+", " ") + "]";
        } catch (IOException | RuntimeException e) {
            return "n/a";
        }
    }

    /**
     * Throttles a connection socket's reads at the socket, as {@code HubRelayTransportTest.Throttle}: auto-read off,
     * and every {@code periodMs} one read while a token bucket of {@code bytesPerTick} (refilled to at most one tick's
     * credit) has credit.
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
            ch.pipeline().addFirst("lv-test-throttle", this);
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

    /** B's end of the bulk data: checks the sequence {@code i % 251} and counts bytes. */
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
     * Writes the sink sequence in 64 KiB chunks while the sender's connection is writable, on the stream's loop, and
     * again 1 ms later. Byte 0 went first, to prove the circuit.
     */
    static final class Pump {
        private static final int CHUNK = 64 * 1024;
        final Channel stream;
        final Channel root;
        final AtomicLong written = new AtomicLong(1);
        volatile boolean stop;

        Pump(Stream s) {
            this.stream = nettyOf(s);
            this.root = root(stream);
        }

        void start() {
            stream.eventLoop().execute(this::run);
        }

        private void run() {
            while (!stop && stream.isActive() && root.isWritable()) {
                long pos = written.get();
                byte[] b = new byte[CHUNK];
                for (int i = 0; i < CHUNK; i++) {
                    b[i] = (byte) ((pos + i) % 251);
                }
                stream.writeAndFlush(Unpooled.wrappedBuffer(b));
                written.addAndGet(CHUNK);
            }
            if (!stop && stream.isActive()) {
                stream.eventLoop().schedule(this::run, 1, TimeUnit.MILLISECONDS);
            }
        }
    }

    /**
     * Runs {@code look} every 20 ms on its own thread until closed, counting the looks. The first {@link Throwable} a
     * look throws is kept in {@link #failure} (the thread goes on), so a dead or failing sampler fails the test instead
     * of leaving its counters short.
     */
    static final class Every20Ms implements AutoCloseable {
        final AtomicLong looks = new AtomicLong();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Thread thread;
        private volatile boolean running = true;

        Every20Ms(Runnable look) {
            thread = new Thread(() -> {
                while (running) {
                    try {
                        look.run();
                        looks.incrementAndGet();
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    }
                    try {
                        Thread.sleep(20);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            }, "lv-paused-hub-sampler");
            thread.setDaemon(true);
            thread.start();
        }

        @Override
        public void close() throws InterruptedException {
            running = false;
            thread.join(5_000);
        }
    }

    private P2pPlugin plugin(String id, Map<String, String> extra) throws Exception {
        CQELSEngine e = CQELSEngine.builder().id(id).withMemoryStore().build();
        e.start();
        engines.add(e);
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0"));
        env.putAll(extra);
        P2pPlugin p = new P2pPlugin(env::get);
        p.initialize(e, Map.of());
        plugins.add(p);
        return p;
    }

    private static Host hostOf(P2pPlugin p) throws Exception {
        return (Host) field(p.service(), "host");
    }

    /** B: a bare host that reserves on the hub and serves the sink protocol. */
    private Host sinkNode(Host hub, int socketBufferBytes, Sink sink) throws Exception {
        RelayProtocol relay = new RelayProtocol(null);
        HubRelayTransport[] transport = new HubRelayTransport[1];
        Host host = new HostBuilder()
                .keyType(KeyType.ED25519)
                .transport(TcpTransport::new, u -> transport[0] = new HubRelayTransport(u, relay, socketBufferBytes))
                .protocol(relay, new SinkBinding(sink))
                .listen(hub.listenAddresses().get(0).withP2P(hub.getPeerId()) + "/p2p-circuit")
                .build();
        transport[0].setHost(host);
        hosts.add(host);
        host.start().get(30, TimeUnit.SECONDS);
        return host;
    }

    private static List<Statement> obs(String obs, int value) {
        IRI o = VF.createIRI(obs);
        return List.of(VF.createStatement(o, VF.createIRI("urn:p:result"), VF.createLiteral(value),
                VF.createIRI("urn:g")));
    }

    private static LiveView.SourceState sourceState(LiveView view) {
        return view.state().sources().get(SRC);
    }

    private static boolean caughtUp(LiveView view, LiveViewExporter.ExportHandle h) {
        LiveView.SourceState s = sourceState(view);
        return s != null && s.connection() == LiveView.Connection.LIVE && s.cursor() != null
                && s.cursor().gen().equals(h.gen()) && s.cursor().rev() == h.rev();
    }

    private static long gaps(LiveView view) {
        LiveView.SourceState s = sourceState(view);
        return s == null ? 0 : s.counters().getOrDefault("gaps", 0L);
    }

    private static long overflows(LiveViewExporter exporter) {
        return exporter.counters().entrySet().stream().filter(e -> e.getKey().startsWith("overflow:"))
                .mapToLong(Map.Entry::getValue).sum();
    }

    private static int subscriberSessions(P2pPlugin s) throws Exception {
        return ((Map<?, ?>) field(s.service().subscriber(), "active")).size();
    }

    private static List<Object> exporterSessions(LiveViewExporter exporter) throws Exception {
        Set<?> set = (Set<?>) field(exporter, "sessions");
        synchronized (exporter) {
            return new ArrayList<>(set);
        }
    }

    /** The hub, P, B and S, with S caught up and its circuit to B open: what both tests start from. */
    private final class Rig {
        final long entered = System.nanoTime();
        final P2pPlugin hub;
        final P2pPlugin p;
        final P2pPlugin s;
        final Host hubHost;
        final Host pHost;
        final Host sHost;
        final Host b;
        final RelayHub relayHub;
        final LiveViewExporter exporter;
        final LiveViewExporter.ExportHandle handle;
        final LiveView view;
        final Sink sink = new Sink();
        final Stream toB;
        /** How long the setup took. */
        final long setupMs;

        /**
         * @param socketBuffer {@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES} on every node, or {@code null} for the
         *                     default
         * @param lv           the live-view settings of P and S ({@link #LV}, or none for the defaults)
         */
        Rig(String socketBuffer, Map<String, String> lv) throws Exception {
            Map<String, String> relayEnv = socketBuffer == null ? Map.of()
                    : Map.of(P2pConfig.ENV_RELAY_SOCKET_BUFFER_BYTES, socketBuffer);
            Map<String, String> hubEnv = new HashMap<>(relayEnv);
            hubEnv.put(P2pConfig.ENV_RELAY_HUB, "true");
            hub = plugin("lv-paused-hub", hubEnv);
            String via = hub.service().dialableAddress();
            Map<String, String> pEnv = new HashMap<>(lv);
            pEnv.putAll(relayEnv);
            pEnv.put(P2pConfig.ENV_RELAY_VIA, via);
            pEnv.put(P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream());
            p = plugin("lv-paused-provider", pEnv);
            String pAddr = p.service().dialableAddress();
            assertTrue(pAddr.contains("/p2p-circuit/p2p/"), pAddr);
            exporter = p.service().exporter();
            handle = exporter.exports().get(0);
            for (int i = 0; i < 10; i++) {
                handle.insert("urn:obs:" + i, 1_000L + i, obs("urn:obs:" + i, i));
            }
            hubHost = hostOf(hub);
            pHost = hostOf(p);
            relayHub = ((RelayProtocol) field(hub.service(), "relayBinding")).hub();
            b = sinkNode(hubHost, socketBuffer == null ? RelayHub.DEFAULT_SOCKET_BUFFER_BYTES
                    : Integer.parseInt(socketBuffer), sink);
            Map<String, String> sEnv = new HashMap<>(lv);
            sEnv.putAll(relayEnv);
            sEnv.put(P2pConfig.ENV_RELAY_VIA, via);
            sEnv.put(P2pConfig.ENV_LV_SUBSCRIBE, pAddr + "|" + SRC.source() + "|" + SRC.stream());
            s = plugin("lv-paused-subscriber", sEnv);
            sHost = hostOf(s);
            view = s.service().subscriber().view();
            assertTrue(await(() -> caughtUp(view, handle), left()), "S caught up through the hub");
            // S's plugin host has no handler of its own for the sink protocol: open the stream on the connection
            Multiaddr bAddr = Multiaddr.fromString(b.listenAddresses().get(0).toString());
            Connection sb = sHost.getNetwork().connect(HubRelayTransport.peerOf(bAddr), bAddr)
                    .get(left(), TimeUnit.MILLISECONDS);
            toB = sb.muxerSession().createStream(new SinkBinding(new Sink())).getController()
                    .get(left(), TimeUnit.MILLISECONDS);
            toB.writeAndFlush(Unpooled.wrappedBuffer(new byte[]{0}));
            assertTrue(await(() -> sink.received.get() == 1, left()), "the first byte through the S-to-B circuit");
            assertEquals(3, relayHub.reservations(), "P, B and S reserved on the hub");
            setupMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - entered);
        }

        /** What is left of the setup budget, in ms; fails once it is spent. */
        long left() {
            long left = SETUP_BUDGET_MS - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - entered);
            assertTrue(left > 0, "the setup took more than " + SETUP_BUDGET_MS + " ms");
            return left;
        }

        Thread feeder(AtomicBoolean feeding) {
            Thread t = new Thread(() -> {
                int i = 10;
                while (feeding.get()) {
                    handle.insert("urn:obs:" + i, 1_000L + i, obs("urn:obs:" + i, i));
                    i++;
                    try {
                        Thread.sleep(FEED_EVERY_MS);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            }, "lv-paused-feeder");
            t.setDaemon(true);
            return t;
        }
    }

    /**
     * {@code ACK} frames S writes on its subscriber session's stream and P reads on its exporter session's stream, so
     * the k-th {@code ACK} read is the k-th written: their difference is that {@code ACK}'s delay. Only for one
     * session on each side.
     */
    static final class AckWatch {
        final long start = System.nanoTime();
        final List<Long> sent = Collections.synchronizedList(new ArrayList<>());
        final List<Long> read = Collections.synchronizedList(new ArrayList<>());

        AckWatch(Object subscriberSession, Object exporterSession) throws Exception {
            ((ChannelHandlerContext) field(subscriberSession, "ctx")).channel().pipeline()
                    .addFirst("lv-test-ack-out", new ChannelOutboundHandlerAdapter() {
                        @Override
                        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
                                throws Exception {
                            for (int i = occurrences(msg, "ACK n="); i > 0; i--) {
                                sent.add(now());
                            }
                            super.write(ctx, msg, promise);
                        }
                    });
            ((ChannelHandlerContext) field(exporterSession, "ctx")).channel().pipeline()
                    .addFirst("lv-test-ack-in", new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelRead(ChannelHandlerContext ctx, Object msg) {
                            for (int i = occurrences(msg, "ACK n="); i > 0; i--) {
                                read.add(now());
                            }
                            ctx.fireChannelRead(msg);
                        }
                    });
        }

        private long now() {
            return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        }

        /**
         * "ACKs sent …, read …, delay max … ms, median … ms": the delays over the {@code ACK}s both written and read
         * ("n/a" if none).
         */
        String summary() {
            List<Long> s;
            List<Long> r;
            synchronized (sent) {
                s = new ArrayList<>(sent);
            }
            synchronized (read) {
                r = new ArrayList<>(read);
            }
            List<Long> delays = new ArrayList<>();
            for (int i = 0; i < Math.min(s.size(), r.size()); i++) {
                delays.add(r.get(i) - s.get(i));
            }
            Collections.sort(delays);
            return String.format("ACKs sent %d, read %d, delay max %s ms, median %s ms", s.size(), r.size(),
                    delays.isEmpty() ? "n/a" : delays.get(delays.size() - 1),
                    delays.isEmpty() ? "n/a" : delays.get(delays.size() / 2));
        }
    }

    // ------------------------------------------------------------------------------------------------ the tests

    @Test
    @EnabledOnOs(value = OS.LINUX, disabledReason = "macOS grows a socket buffer again after it was set, so the requested size does not hold")
    @Timeout(200)   // the setup at most SETUP_BUDGET_MS (60 s, asserted), then OBSERVE_MS (120 s)
    void aSubscriberTheHubPausesKeepsItsLiveView() throws Exception {
        keepsItsLiveView(LV, OBSERVE_MS);
    }

    /** Set to {@code true} to run {@link #aSubscriberTheHubPausesKeepsItsLiveViewFor310s}. */
    static final String ACCEPTANCE_PROPERTY = "cqels.p2p.pausedhub.acceptance";
    /** The acceptance run: 310 s observed, run locally, not in CI. */
    private static final long ACCEPTANCE_OBSERVE_MS = 310_000;

    /**
     * The acceptance run, made locally: the same scenario and assertions at production defaults
     * throughout, P's send queue included (10,000 frames), observed for 310 s. Off unless {@value #ACCEPTANCE_PROPERTY}
     * is {@code true}, as in
     * {@code mvn test
     * -Dtest='LiveViewThroughPausedHubTest#aSubscriberTheHubPausesKeepsItsLiveViewFor310s'
     * -Dcqels.p2p.pausedhub.acceptance=true} (surefire passes the property on to
     * its fork).
     */
    @Test
    @EnabledOnOs(value = OS.LINUX, disabledReason = "macOS grows a socket buffer again after it was set, so the requested size does not hold")
    @EnabledIfSystemProperty(named = ACCEPTANCE_PROPERTY, matches = "true")
    @Timeout(420)   // the setup at most SETUP_BUDGET_MS (60 s, asserted), then ACCEPTANCE_OBSERVE_MS (310 s);
    // the three runs took 321.0-321.4 s in all (setup 2.6-2.9 s); with B's side bounded, 320.8 s (setup 2.3 s)
    void aSubscriberTheHubPausesKeepsItsLiveViewFor310s() throws Exception {
        keepsItsLiveView(Map.of(), ACCEPTANCE_OBSERVE_MS);
    }

    /**
     * Least share of the 20 ms samples in which the hub must hold S's socket paused for the run to count as the
     * scenario: 0.981-0.986 in every logged run of the 120 s test at the default buffers, 0.984-0.987 in the three
     * 310 s runs, and 0.985-0.989 without the hub's or the node's buffer (2026-12-12); with B's side bounded
     * ({@link #boundTheReceiversPath}, 2026-12-13), 0.985-0.990 in three runs of 120 s, 0.988 in one of 310 s, and
     * 0.988-0.989 without either buffer. Below it the hub did not keep S paused, and the run proves nothing about a
     * paused subscriber.
     */
    private static final double MIN_PAUSED_SHARE = 0.9;
    /**
     * Least share of the throttle's rate (350 KB/s) that B's hub socket must be read at over the run, by the throttle's
     * own count ({@link Throttle#released}), so S's bulk data kept B's throttle busy throughout: 349,947-350,261 B/s
     * (0.9998-1.0008 of the rate) in every logged run of this test, 120 s and 310 s (2026-12-12), with the fix
     * and without it; 349,756-350,310 B/s (0.9993-1.0009) in the six runs with B's side bounded (2026-12-13).
     */
    private static final double MIN_READ_SHARE = 0.9;

    /**
     * The scenario of both tests above: P with the live-view settings {@code lv}, the default socket buffer on every
     * node, B's side of its hub connection bounded ({@link #boundTheReceiversPath}), observed for {@code observeMs}.
     */
    private void keepsItsLiveView(Map<String, String> lv, long observeMs) throws Exception {
        Rig r = new Rig(null, lv);   // the default socket buffer on every node
        Channel sToHub = connection(r.sHost, r.hubHost.getPeerId());
        Channel pToHub = connection(r.pHost, r.hubHost.getPeerId());
        Channel bToHub = connection(r.b, r.hubHost.getPeerId());
        Channel hubToS = connection(r.hubHost, r.sHost.getPeerId());
        Channel hubToB = connection(r.hubHost, r.b.getPeerId());
        List<Channel> hubConnections = List.of(sToHub, pToHub, bToHub, hubToS,
                connection(r.hubHost, r.pHost.getPeerId()), hubToB);
        assertEquals(1, subscriberSessions(r.s), "S holds one subscriber session");
        List<Object> exp = exporterSessions(r.exporter);
        assertEquals(1, exp.size(), "P holds one exporter session");
        Object subscriberSession = ((Map<?, ?>) field(r.s.service().subscriber(), "active")).values().iterator()
                .next();
        AckWatch acks = new AckWatch(subscriberSession, exp.get(0));
        AtomicInteger pQueued = (AtomicInteger) field(exp.get(0), "queued");   // P's live frames queued for S
        int hubRcvBuf = hubToS.config().getOption(ChannelOption.SO_RCVBUF);
        int sSndBuf = sToHub.config().getOption(ChannelOption.SO_SNDBUF);

        AtomicInteger minReservations = new AtomicInteger(Integer.MAX_VALUE);
        AtomicInteger maxQueued = new AtomicInteger();
        AtomicReference<String> notLive = new AtomicReference<>();
        AtomicReference<String> sessions = new AtomicReference<>();
        AtomicReference<String> closedConnection = new AtomicReference<>();
        AtomicLong pausedSamples = new AtomicLong();
        AtomicInteger staleFlips = new AtomicInteger();
        AtomicReference<LiveView.Coverage> lastCoverage = new AtomicReference<>();
        AtomicLong longestPauseMs = new AtomicLong();
        AtomicLong closedAtMs = new AtomicLong(-1);
        AtomicBoolean feeding = new AtomicBoolean(true);
        Thread feeder = r.feeder(feeding);
        boundTheReceiversPath(hubToB, bToHub);
        long start = System.nanoTime();
        LongSupplier ms = () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        Throttle throttle = new Throttle(bToHub, B_BYTES_PER_TICK, 10);
        Pump pump = new Pump(r.toB);
        long looks;
        Throwable lookFailure;
        boolean toBActive;
        try (Every20Ms look = new Every20Ms(() -> {
            try {
                if (!hubToS.config().isAutoRead()) {
                    pausedSamples.incrementAndGet();
                    pausedFor(root(hubToS)).ifPresent(p -> longestPauseMs.accumulateAndGet(p, Math::max));
                }
                if (r.relayHub.circuitsClosedForBuffer() > 0) {
                    closedAtMs.compareAndSet(-1, ms.getAsLong());
                }
                minReservations.accumulateAndGet(r.relayHub.reservations(), Math::min);
                maxQueued.accumulateAndGet(pQueued.get(), Math::max);
                LiveView.SourceState st = sourceState(r.view);
                if (st == null || st.connection() != LiveView.Connection.LIVE) {
                    notLive.compareAndSet(null, (st == null ? "none" : st.connection()) + " at " + ms.getAsLong()
                            + " ms");
                }
                if (st != null && st.coverage() != lastCoverage.getAndSet(st.coverage())
                        && st.coverage() == LiveView.Coverage.STALE) {
                    staleFlips.incrementAndGet();
                }
                int subs = subscriberSessions(r.s);
                int exps = exporterSessions(r.exporter).size();
                if (subs != 1 || exps != 1) {
                    sessions.compareAndSet(null, subs + " subscriber / " + exps + " exporter sessions at "
                            + ms.getAsLong() + " ms");
                }
                for (Channel c : hubConnections) {
                    if (!c.isActive()) {
                        closedConnection.compareAndSet(null, c + " closed at " + ms.getAsLong() + " ms");
                    }
                }
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        })) {
            feeder.start();
            pump.start();
            Thread.sleep(observeMs);
            toBActive = pump.stream.isActive();
            look.close();
            looks = look.looks.get();
            lookFailure = look.failure.get();
        } finally {
            feeding.set(false);
            pump.stop = true;
            throttle.stop();
            feeder.join(2_000);
        }
        long el = ms.getAsLong();
        double pausedShare = (double) pausedSamples.get() / Math.max(1, looks);
        double bRate = throttle.released.get() / sec(el);
        LiveView.SourceState st = sourceState(r.view);
        System.out.printf("lv-paused-hub keeps its live view: send queue %s frames, setup %.1f s, observed %.1f s, S's"
                        + " socket buffers read back: hub SO_RCVBUF %d, S SO_SNDBUF %d; hub held S paused in %.1f%%"
                        + " of %d samples (sampler failure: %s); %s; P queued at most %d; S gaps %d, P overflows %d"
                        + " (%s); S %s/%s, first not LIVE: %s; STALE %d times; sessions changed: %s; reservations at"
                        + " least %d; connection closed: %s; P rev %d; S wrote %d, B read %d (%.0f B/s), received"
                        + " %d, in order %b, S-to-B stream active %b; longest pause seen %d ms; peak held %d,"
                        + " circuitsClosed=%d (first seen at %d ms) connectionsClosed=%d%n",
                lv.getOrDefault("CQELS_P2P_LV_SEND_QUEUE_FRAMES", "default"), sec(r.setupMs), sec(el), hubRcvBuf,
                sSndBuf, 100.0 * pausedShare, looks, lookFailure, acks.summary(), maxQueued.get(), gaps(r.view),
                overflows(r.exporter), r.exporter.counters(), st == null ? "none" : st.connection(),
                st == null ? "none" : st.coverage(), notLive.get(), staleFlips.get(), sessions.get(),
                minReservations.get(), closedConnection.get(), r.handle.rev(), pump.written.get(),
                throttle.released.get(), bRate, r.sink.received.get(), r.sink.inOrder.get(), toBActive,
                longestPauseMs.get(), r.relayHub.bufferedPeakBytes(), r.relayHub.circuitsClosedForBuffer(),
                closedAtMs.get(), r.relayHub.connectionsClosedForBuffer());
        // the measurement: the sampler ran throughout, at least one look per 40 ms
        assertNull(lookFailure, "the sampler failed");
        assertTrue(looks >= observeMs / 40, "the sampler looked " + looks + " times in " + observeMs + " ms");
        // the scenario held: the hub never closed S's circuit for buffering (first: a close ends S's bulk data and
        // with it every pause, so the paused share below would fail without saying why), kept S paused, and S's bulk
        // data to B flowed at B's rate to the end
        assertEquals(0, r.relayHub.circuitsClosedForBuffer(),
                stallCloseMessage(closedAtMs.get(), longestPauseMs.get()));
        assertTrue(pausedShare >= MIN_PAUSED_SHARE, "the hub held S paused in " + pausedShare + " of the samples");
        assertTrue(toBActive, "the S-to-B stream was still open at the end");
        // the throttle's rate: B_BYTES_PER_TICK per 10 ms tick
        assertTrue(bRate >= MIN_READ_SHARE * B_BYTES_PER_TICK * (1000 / 10), "B read " + bRate + " B/s");
        // the outcome
        assertEquals(0, gaps(r.view), "S received no GAP");
        assertEquals(0, overflows(r.exporter), "P's overflow counters: " + r.exporter.counters());
        assertEquals(null, notLive.get(), "S stayed LIVE");
        assertEquals(null, sessions.get(), "one session on each side throughout");
        assertEquals(null, closedConnection.get(), "every hub connection stayed open");
        assertSame(sToHub, connection(r.sHost, r.hubHost.getPeerId()), "S kept its hub connection");
        assertSame(pToHub, connection(r.pHost, r.hubHost.getPeerId()), "P kept its hub connection");
        assertSame(bToHub, connection(r.b, r.hubHost.getPeerId()), "B kept its hub connection");
        assertTrue(minReservations.get() >= 3, "the hub never held fewer than 3 reservations: "
                + minReservations.get());
        assertTrue(r.relayHub.bufferedPeakBytes() <= MIB + SLACK, "held at most the mark + " + SLACK + ": "
                + r.relayHub.bufferedPeakBytes());
        assertEquals(0, r.relayHub.connectionsClosedForBuffer());
        assertTrue(r.sink.received.get() > 1, "B received S's bulk data");
        assertTrue(r.sink.inOrder.get(), "in order");
        // the setting reached both sockets. Last, so that without the fix the test fails on the GAP, not on the setting it
        // lacks. Checked through the test hooks (each end set its side, and neither failed to), not as equal to the
        // request: on Linux the JDK reports half the kernel's doubled size, so a request reads back as
        // min(request, net.core.rmem_max or wmem_max), and those maxima vary per host (212,992 in every logged run
        // here, the usual Linux default; a host with lower maxima reads back less). A read-back above the request
        // means that end kept the kernel's autotuned buffer. With either call removed (run on an
        // earlier version of this test, and once each with B's side bounded, 2026-12-13, which failed on the GAP first)
        // these checks fail too: without the hub's, its hook stays 0 (the hub's SO_RCVBUF for S read back 65,536 in
        // those runs, the kernel's own); without the node's, S's hook stays 0 and its SO_SNDBUF read back 1,969,920,
        // above the request
        assertTrue(hubHook(r.relayHub, "receiveBufferBytes", root(hubToS)) > 0,
                "the hub set its SO_RCVBUF for S (test hook)");
        assertTrue(transportHook(r.sHost, "sendBufferBytes") > 0, "S set its SO_SNDBUF to the hub (test hook)");
        assertEquals(0, hubHook(r.relayHub, "socketBufferFailures", null), "the hub's socket buffer failures");
        assertEquals(0, transportHook(r.sHost, "socketBufferFailures"), "S's socket buffer failures");
        assertTrue(hubRcvBuf > 0 && hubRcvBuf <= RelayHub.DEFAULT_SOCKET_BUFFER_BYTES,
                "the hub's SO_RCVBUF for S, read back: " + hubRcvBuf);
        assertTrue(sSndBuf > 0 && sSndBuf <= RelayHub.DEFAULT_SOCKET_BUFFER_BYTES,
                "S's SO_SNDBUF to the hub, read back: " + sSndBuf);
    }

    /**
     * Bounds both kernel buffers of B's hub connection, before the throttle starts: B's {@code SO_RCVBUF} and the hub's
     * {@code SO_SNDBUF} towards B, each {@link RelayHub#DEFAULT_SOCKET_BUFFER_BYTES}, so the hub sees B drain in
     * small steps and its pauses of S stay well under its 5 s stall rule (class comment). The kernel clamps each to
     * the host's {@code net.core.rmem_max} or {@code wmem_max}; a smaller buffer only shortens the steps.
     */
    private static void boundTheReceiversPath(Channel hubToB, Channel bToHub) {
        assertTrue(root(hubToB).config().setOption(ChannelOption.SO_SNDBUF, RelayHub.DEFAULT_SOCKET_BUFFER_BYTES),
                "the hub's SO_SNDBUF towards B");
        assertTrue(root(bToHub).config().setOption(ChannelOption.SO_RCVBUF, RelayHub.DEFAULT_SOCKET_BUFFER_BYTES),
                "B's SO_RCVBUF from the hub");
    }

    /**
     * How long, in ms, the hub has held sender socket {@code root} in its current pause (or its latest, if it resumed
     * it a moment ago), through the hub's test hook {@code RelayHub.pausedSince}; empty if the hub never paused it.
     */
    private static Optional<Long> pausedFor(Channel root) throws Exception {
        Method m = RelayHub.class.getDeclaredMethod("pausedSince", Channel.class);
        m.setAccessible(true);
        long since;
        try {
            since = (long) m.invoke(null, root);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof IllegalStateException) {
                return Optional.empty();   // never paused
            }
            throw e;
        }
        return Optional.of(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - since));
    }

    /** Why a close for buffering means the scenario did not hold, with when it was first seen and the longest pause. */
    private static String stallCloseMessage(long closedAtMs, long longestPauseMs) {
        return "the hub closed S's circuit to B for buffering, first seen " + closedAtMs + " ms into the run (longest"
                + " pause of S seen " + longestPauseMs + " ms): its stall rule closes a circuit whose sender it"
                + " held paused 5 s with the receiver still behind, which ends S's bulk data and the scenario";
    }

    /**
     * The hub's package-private test hook {@code name}: {@code RelayHub.receiveBufferBytes(root)} (static) when
     * {@code root} is given, else the instance hook {@code name()}.
     */
    private static int hubHook(RelayHub hub, String name, Channel root) throws Exception {
        Method m = root == null ? RelayHub.class.getDeclaredMethod(name)
                : RelayHub.class.getDeclaredMethod(name, Channel.class);
        m.setAccessible(true);
        return (int) (root == null ? m.invoke(hub) : m.invoke(null, root));
    }

    /** The package-private test hook {@code name()} of {@code host}'s {@link HubRelayTransport}. */
    private static int transportHook(Host host, String name) throws Exception {
        HubRelayTransport t = (HubRelayTransport) host.getNetwork().getTransports().stream()
                .filter(x -> x instanceof HubRelayTransport).findFirst().orElseThrow();
        Method m = HubRelayTransport.class.getDeclaredMethod(name);
        m.setAccessible(true);
        return (int) m.invoke(t);
    }

    /**
     * How long S may take, after its bulk data stops, to be LIVE again: about 1.8 times the longest
     * measured. With the setting at 0 and 2,000 frames this test measured 26.2 s before the fix (one run) and 22.1-29.7 s
     * with it (twelve runs, one of them on 2 CPUs), and 27.1-27.9 s in three runs with B's side bounded
     * (2026-12-13); an earlier measurement gave 26.3-33.2 s at 10,000 frames. Most of it is S's backlog draining at B's
     * 350 KB/s.
     */
    private static final long RESUBSCRIBE_BOUND_MS = 60_000;
    /** S must get its {@code GAP} within this (measured: 50.7 s at 2,000 frames). */
    private static final long GAP_BOUND_MS = 120_000;

    @Test
    @EnabledOnOs(value = OS.LINUX, disabledReason = "macOS grows a socket buffer again after it was set, so the requested size does not hold")
    @Timeout(270)   // the setup at most 60 s, the GAP at most GAP_BOUND_MS (120 s), then RESUBSCRIBE_BOUND_MS (60 s)
    void aSubscriberResubscribesOnceItsBulkStops() throws Exception {
        Rig r = new Rig("0", LV);   // the kernel's default buffers on every node
        Channel bToHub = connection(r.b, r.hubHost.getPeerId());
        Channel hubToS = connection(r.hubHost, r.sHost.getPeerId());
        AtomicBoolean feeding = new AtomicBoolean(true);
        Thread feeder = r.feeder(feeding);
        boundTheReceiversPath(connection(r.hubHost, r.b.getPeerId()), bToHub);   // B's side only (class comment)
        AtomicLong longestPauseMs = new AtomicLong();
        AtomicLong closedAtMs = new AtomicLong(-1);
        long start = System.nanoTime();
        LongSupplier ms = () -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        Throttle throttle = new Throttle(bToHub, B_BYTES_PER_TICK, 10);
        Pump pump = new Pump(r.toB);
        long gapAt;
        long stoppedAt;
        long liveAt;
        try {
            feeder.start();
            pump.start();
            // a close for buffering ends S's bulk data, and with it the backlog the GAP needs: stop waiting at once
            boolean gap = await(() -> {
                try {
                    if (!hubToS.config().isAutoRead()) {
                        pausedFor(root(hubToS)).ifPresent(p -> longestPauseMs.accumulateAndGet(p, Math::max));
                    }
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                if (r.relayHub.circuitsClosedForBuffer() > 0) {
                    closedAtMs.compareAndSet(-1, ms.getAsLong());
                    return true;
                }
                return gaps(r.view) > 0 && sourceState(r.view).connection() != LiveView.Connection.LIVE;
            }, GAP_BOUND_MS);
            assertEquals(0, r.relayHub.circuitsClosedForBuffer(),
                    stallCloseMessage(closedAtMs.get(), longestPauseMs.get()) + ", before S's GAP");
            assertTrue(gap, "S got a GAP within " + GAP_BOUND_MS + " ms");
            gapAt = ms.getAsLong();
            pump.stop = true;
            stoppedAt = ms.getAsLong();
            boolean live = await(() -> sourceState(r.view).connection() == LiveView.Connection.LIVE,
                    RESUBSCRIBE_BOUND_MS);
            liveAt = live ? ms.getAsLong() : -1;
        } finally {
            feeding.set(false);
            pump.stop = true;
            throttle.stop();
            feeder.join(2_000);
        }
        LiveView.SourceState st = sourceState(r.view);
        System.out.printf("lv-paused-hub resubscribes: GAP at %.1f s, S's bulk stopped at %.1f s (S wrote %d, B read"
                        + " %d), S LIVE again %.1f s after the stop (bound %d ms); S %s, gaps %d, %d records in its"
                        + " view; P overflows %s; reservations %d; longest pause of S seen before the GAP %d ms;"
                        + " tcp_rmem %s, tcp_wmem %s%n", sec(gapAt),
                sec(stoppedAt), pump.written.get(), throttle.released.get(),
                liveAt < 0 ? -1 : sec(liveAt - stoppedAt), RESUBSCRIBE_BOUND_MS, st.connection(), gaps(r.view),
                r.view.state().records().size(), r.exporter.counters(), r.relayHub.reservations(),
                longestPauseMs.get(), ipv4Setting("tcp_rmem"), ipv4Setting("tcp_wmem"));
        assertTrue(liveAt >= 0, "S was LIVE again within " + RESUBSCRIBE_BOUND_MS + " ms of the stop");
        assertTrue(overflows(r.exporter) >= 1, "P ended S's first session on overflow: " + r.exporter.counters());
    }
}
