package org.cqels.p2p.relay;

import io.libp2p.core.ChannelVisitor;
import io.libp2p.core.Connection;
import io.libp2p.core.ConnectionHandler;
import io.libp2p.core.Host;
import io.libp2p.core.P2PChannel;
import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.libp2p.core.StreamPromise;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multiformats.MultiaddrComponent;
import io.libp2p.core.multiformats.Protocol;
import io.libp2p.core.transport.Transport;
import io.libp2p.protocol.circuit.RelayTransport;
import io.libp2p.transport.ConnectionUpgrader;
import io.libp2p.transport.implementation.P2PChannelOverNetty;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOption;
import io.netty.channel.socket.SocketChannel;
import io.netty.util.concurrent.EventExecutor;
import kotlin.Unit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The client side of {@link RelayProtocol} as a libp2p {@link Transport} for {@code /p2p-circuit} addresses, so
 * the host's network, gossipsub and every stream protocol use relayed connections like TCP ones.
 * <ul>
 *   <li>{@code listen("<hub>/p2p/<hubId>/p2p-circuit")} reserves on the hub and keeps the reservation: a
 *       {@code PING} every {@link #PING_MS}, and a new reservation with backoff (1 s doubling to 30 s) whenever
 *       the control stream closes; when it stops answering, the node closes its connection to the hub first.
 *       The node is then reachable as {@code <hub>/p2p/<hubId>/p2p-circuit/p2p/<self>}.</li>
 *   <li>The hub counts as answering while a {@code PONG}, solicited or not, or any byte at all
 *       ({@link ReadClock}) arrived from it within the PONG limit: the control stream and every relayed
 *       stream share one connection to the hub, so a node that reads that connection slowly gets each
 *       {@code PONG} only after the bytes queued before it, and those bytes show the hub is there. A hub that
 *       stops answering {@code PING} but keeps sending other bytes is therefore not noticed. The clock stamps what
 *       the node reads from its own receive buffer, so a hub that hangs is noticed 40–70 s after the last answer or
 *       byte the node reads, which for a slow reader can come well after the hub stopped.</li>
 *   <li>{@code dial("<hub>/p2p/<hubId>/p2p-circuit/p2p/<target>")} asks the hub to connect.</li>
 *   <li>Each time it reserves, the node sets {@code SO_SNDBUF} on its hub connection's socket to
 *       {@code socketBufferBytes} ({@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES}; 0 leaves the kernel's default
 *       and its autotuning). The hub pauses the node's whole socket while a receiver of the node's data is behind
 *       ({@link RelayHub}), and a live-view {@code ACK} or a {@code PING} the node writes waits behind every byte of
 *       its data queued before it; the hub sets {@code SO_RCVBUF} on its end. The two short buffers keep that queue
 *       short only when the node writes its bulk data only while its connection is writable (as cqels-p2p's
 *       live-view exporter does in {@code ExporterSession.drain} ({@code ExporterSession.java}) and its peer-query
 *       server in {@code PeerQueryServer}'s {@code Output.body} ({@code PeerQueryServer.java}), both through
 *       {@code Writability.writable}): data written regardless waits in Netty's unbounded outbound buffer, ahead of
 *       the {@code ACK}, as before. The kernel clamps the request
 *       to {@code net.core.wmem_max} and raises a very small one to its minimum; there is no lower bound of its own,
 *       and a small size limits what the node can send to the hub. A failure to set it is logged and counted, and
 *       the reservation goes on without it. A connection to the hub that the node only dials through, without
 *       reserving on it, is not limited.</li>
 * </ul>
 * Both ends upgrade the spliced stream with the host's own security and muxer
 * ({@code RelayTransport.upgradeStream}), so Noise authenticates the remote PeerID end to end.
 *
 * <p>The builder does not hand the host to transports: call {@link #setHost} before {@code host.start()}.
 */
public final class HubRelayTransport implements Transport {

    private static final Logger logger = LoggerFactory.getLogger(HubRelayTransport.class);

    static final long STEP_TIMEOUT_MS = 10_000;
    static final long PING_MS = 30_000;
    private static final long BACKOFF_BASE_MS = 1_000;
    private static final long BACKOFF_MAX_MS = 30_000;

    private final ConnectionUpgrader upgrader;
    private final RelayProtocol binding;
    private final long pingMs;
    private final long pongTimeoutMs;
    private final int socketBufferBytes;
    private final Map<Multiaddr, Reservation> reservations = new ConcurrentHashMap<>();
    private final Set<Connection> connections = ConcurrentHashMap.newKeySet();
    /** Checks passed on bytes from the hub alone, without a timely PONG: a test hook. */
    private final AtomicInteger keptByTraffic = new AtomicInteger();
    /** Reservations after which the send buffer of the hub connection could not be set: a test hook. */
    private final AtomicInteger socketBufferFailures = new AtomicInteger();
    /**
     * The {@code SO_SNDBUF} read back after the latest reservation set it, or 0 if the latest reservation did not set
     * it: a test hook.
     */
    private volatile int sendBufferBytes;
    private volatile Host host;
    private volatile boolean closed;

    /** With the default socket buffer ({@link RelayHub#DEFAULT_SOCKET_BUFFER_BYTES}). */
    public HubRelayTransport(ConnectionUpgrader upgrader, RelayProtocol binding) {
        this(upgrader, binding, RelayHub.DEFAULT_SOCKET_BUFFER_BYTES);
    }

    /**
     * @param socketBufferBytes the {@code SO_SNDBUF} set on the hub connection's socket at each reservation
     *                          ({@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES}); 0 leaves the kernel's default
     */
    public HubRelayTransport(ConnectionUpgrader upgrader, RelayProtocol binding, int socketBufferBytes) {
        this(upgrader, binding, PING_MS, PING_MS + STEP_TIMEOUT_MS, socketBufferBytes);
    }

    /** @param pongTimeoutMs how long after the last {@code PONG} the hub counts as gone */
    HubRelayTransport(ConnectionUpgrader upgrader, RelayProtocol binding, long pingMs, long pongTimeoutMs) {
        this(upgrader, binding, pingMs, pongTimeoutMs, RelayHub.DEFAULT_SOCKET_BUFFER_BYTES);
    }

    private HubRelayTransport(ConnectionUpgrader upgrader, RelayProtocol binding, long pingMs, long pongTimeoutMs,
                              int socketBufferBytes) {
        if (socketBufferBytes < 0) {
            throw new IllegalArgumentException("relay socketBufferBytes must not be negative: " + socketBufferBytes);
        }
        this.upgrader = upgrader;
        this.binding = binding;
        this.pingMs = pingMs;
        this.pongTimeoutMs = pongTimeoutMs;
        this.socketBufferBytes = socketBufferBytes;
    }

    public void setHost(Host host) {
        this.host = host;
    }

    /** Test hook: how many of this node's checks of a hub passed on bytes from the hub alone, without a PONG. */
    int keptByTraffic() {
        return keptByTraffic.get();
    }

    /**
     * Test hook: the {@code SO_SNDBUF} read back after the latest reservation set it on the hub connection, or 0 if
     * the latest reservation did not set it (the setting is 0, or setting it failed), so it never shows a value an
     * earlier reservation read back.
     */
    int sendBufferBytes() {
        return sendBufferBytes;
    }

    /** Test hook: reservations after which the hub connection's send buffer could not be set. */
    int socketBufferFailures() {
        return socketBufferFailures.get();
    }

    /** A hub address split out of a circuit address. */
    private record Circuit(PeerId hubId, Multiaddr hubAddr, PeerId target) {
    }

    /**
     * Parses {@code <hubAddr>/p2p/<hubId>/p2p-circuit} (listen, {@code target} null) or that plus
     * {@code /p2p/<target>} (dial).
     *
     * @throws IllegalArgumentException for any other shape
     */
    private static Circuit parse(Multiaddr addr, boolean dial) {
        List<MultiaddrComponent> c = addr.getComponents();
        int split = c.indexOf(new MultiaddrComponent(Protocol.P2PCIRCUIT, null));
        boolean shaped = split >= 2 && c.get(split - 1).getProtocol() == Protocol.P2P
                && c.subList(0, split - 1).stream().noneMatch(x -> x.getProtocol() == Protocol.P2P
                || x.getProtocol() == Protocol.P2PCIRCUIT)
                && (dial ? split == c.size() - 2 && c.get(split + 1).getProtocol() == Protocol.P2P
                : split == c.size() - 1);
        if (!shaped) {
            throw new IllegalArgumentException("not a relay address <hub>/p2p/<hubId>/p2p-circuit"
                    + (dial ? "/p2p/<target>" : "") + ": " + addr);
        }
        return new Circuit(new Multiaddr(c.subList(split - 1, split)).getPeerId(), new Multiaddr(c.subList(0, split - 1)),
                dial ? new Multiaddr(c.subList(split + 1, split + 2)).getPeerId() : null);
    }

    /**
     * The peer a multiaddr reaches: its last {@code /p2p/} component, or {@code null} if it has none. Use this,
     * not {@code Multiaddr.getPeerId()}, which returns the first one — the hub, for a relay address.
     */
    public static PeerId peerOf(Multiaddr addr) {
        List<MultiaddrComponent> c = addr.filterComponents(Protocol.P2P);
        return c.isEmpty() ? null : new Multiaddr(c.subList(c.size() - 1, c.size())).getPeerId();
    }

    /**
     * The peer a dial to {@code addr} reaches, as {@link #peerOf}, or {@code null} when it names none: no
     * {@code /p2p/<PeerID>}, or a relay address without one after {@code /p2p-circuit} (that would dial the hub).
     */
    public static PeerId targetOf(Multiaddr addr) {
        String s = addr.toString();
        int circuit = s.lastIndexOf("/p2p-circuit");
        return circuit >= 0 && !s.substring(circuit).contains("/p2p/") ? null : peerOf(addr);
    }

    @Override
    public boolean handles(Multiaddr addr) {
        return addr.has(Protocol.P2PCIRCUIT);
    }

    @Override
    public void initialize() {
    }

    @Override
    public int getActiveListeners() {
        return (int) reservations.values().stream().filter(r -> r.control != null).count();
    }

    @Override
    public int getActiveConnections() {
        return connections.size();
    }

    /** The circuit addresses reserved now, each with {@code /p2p/<self>}: dialable as they are. */
    @Override
    public List<Multiaddr> listenAddresses() {
        Host h = host;
        return reservations.values().stream().filter(r -> r.control != null)
                .map(r -> r.listenAddr.withP2P(h.getPeerId())).toList();
    }

    /**
     * Starts keeping a reservation on the hub. Completes after the first attempt whether it succeeded or not: a
     * hub that is down must not fail the node's start, and the reservation keeps retrying.
     */
    @Override
    public CompletableFuture<Unit> listen(Multiaddr addr, ConnectionHandler handler, ChannelVisitor<P2PChannel> visitor) {
        Circuit c;
        try {
            c = parse(addr, false);
        } catch (IllegalArgumentException e) {
            return CompletableFuture.failedFuture(e);
        }
        Reservation r = new Reservation(addr, c, handler);
        if (reservations.putIfAbsent(addr, r) != null) {
            return CompletableFuture.failedFuture(new IllegalStateException("already listening on " + addr));
        }
        r.attempt();
        return r.first.thenApply(v -> Unit.INSTANCE);
    }

    @Override
    public CompletableFuture<Unit> unlisten(Multiaddr addr) {
        Reservation r = reservations.remove(addr);
        if (r != null) {
            r.stop();
        }
        return CompletableFuture.completedFuture(Unit.INSTANCE);
    }

    @Override
    public CompletableFuture<Connection> dial(Multiaddr addr, ConnectionHandler handler, ChannelVisitor<P2PChannel> visitor) {
        Circuit c;
        try {
            c = parse(addr, true);
        } catch (IllegalArgumentException e) {
            return CompletableFuture.failedFuture(e);
        }
        return open(c.hubId(), c.hubAddr(), "CONNECT " + c.target().toBase58(), true, c.target(), handler);
    }

    /** One relay stream to the hub: send {@code line}, then on OK upgrade the stream to a connection. */
    private CompletableFuture<Connection> open(PeerId hubId, Multiaddr hubAddr, String line, boolean initiator,
                                               PeerId remote, ConnectionHandler handler) {
        StreamPromise<? extends RelayProtocol.Control> promise;
        try {
            promise = binding.dial(host, hubId, hubAddr);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
        CompletableFuture<Connection> conn = promise.getController()
                .orTimeout(STEP_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .thenCompose(ctl -> ctl.request(line, () -> upgrade(ctl.stream(), initiator, remote, handler),
                        STEP_TIMEOUT_MS));
        conn.whenComplete((v, e) -> {
            if (e != null) {
                promise.getStream().thenAccept(Stream::close);
            }
        });
        return conn;
    }

    private CompletableFuture<Connection> upgrade(Stream stream, boolean initiator, PeerId remote,
                                                  ConnectionHandler handler) {
        return RelayTransport.upgradeStream(stream, initiator, upgrader, this, remote, conn -> {
            connections.add(conn);
            conn.closeFuture().thenRun(() -> connections.remove(conn));
            handler.handleConnection(conn);
        });
    }

    @Override
    public CompletableFuture<Unit> close() {
        closed = true;
        reservations.values().forEach(Reservation::stop);
        reservations.clear();
        return CompletableFuture.completedFuture(Unit.INSTANCE);
    }

    private static void later(long delayMs, Runnable task) {
        CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS).execute(task);
    }

    /** Runs {@code task} after {@code delayMs} on {@code loop}, or as {@link #later(long, Runnable)} if it is null. */
    private static void later(EventExecutor loop, long delayMs, Runnable task) {
        if (loop == null) {
            later(delayMs, task);
            return;
        }
        try {
            loop.schedule(task, delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            logger.debug("cqels-p2p relay: event loop shut down", e);   // the host is stopping
        }
    }

    /**
     * Stamps the time of every read on a connection channel, at the head of its pipeline, so before Noise and the
     * muxer: any byte from the other end shows that it is alive. The node puts one on its connection to the
     * hub, the hub one on each reserved node's connection. One per channel, installed on first use ({@link #on})
     * and left in place until the channel closes: all it does is write a timestamp.
     */
    static final class ReadClock extends ChannelInboundHandlerAdapter {
        static final String NAME = "cqels-relay-read-clock";
        private volatile long lastReadNanos = System.nanoTime();

        /** {@code ch}'s clock, added at the head of its pipeline if it has none yet. */
        static ReadClock on(Channel ch) {
            ChannelHandler h = ch.pipeline().get(NAME);
            if (h == null) {
                try {
                    h = new ReadClock();
                    ch.pipeline().addFirst(NAME, h);
                } catch (IllegalArgumentException e) {   // another thread added one first
                    h = ch.pipeline().get(NAME);
                }
            }
            return (ReadClock) h;
        }

        /** The {@link System#nanoTime} of the last read, or of the clock's creation if none came since. */
        long lastReadNanos() {
            return lastReadNanos;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            lastReadNanos = System.nanoTime();
            ctx.fireChannelRead(msg);
        }
    }

    /** The read clock of the connection {@code ctl} runs on, or {@code null} if it is not a Netty channel. */
    private static ReadClock readClock(RelayProtocol.Control ctl) {
        return ctl.stream().getConnection() instanceof P2PChannelOverNetty c ? ReadClock.on(c.getNettyChannel()) : null;
    }

    /**
     * Sets {@code SO_SNDBUF} to {@code socketBufferBytes} on the connection {@code ctl} runs on, found as
     * {@link #readClock} finds it. Setting it again on a connection that already has it changes nothing. A connection
     * that is not a socket channel (the node reaches the hub over a relayed connection), or an option the channel
     * refuses or fails to set, is logged and counted, and the reservation goes on without it.
     */
    private void limitSendBuffer(RelayProtocol.Control ctl, PeerId hubId) {
        if (socketBufferBytes == 0) {
            return;
        }
        Channel ch = ctl.stream().getConnection() instanceof P2PChannelOverNetty c ? c.getNettyChannel() : null;
        int got = -1;
        try {
            if (ch instanceof SocketChannel && ch.config().setOption(ChannelOption.SO_SNDBUF, socketBufferBytes)) {
                got = ch.config().getOption(ChannelOption.SO_SNDBUF);
            }
        } catch (RuntimeException e) {
            logger.debug("cqels-p2p relay: setting SO_SNDBUF on the connection to hub {} failed", hubId, e);
        }
        if (got < 0) {
            sendBufferBytes = 0;
            socketBufferFailures.incrementAndGet();
            logger.warn("cqels-p2p relay: could not set the send buffer of the connection to hub {} to {} bytes ({});"
                    + " it keeps the kernel's", hubId, socketBufferBytes, ch);
            return;
        }
        sendBufferBytes = got;
        logger.debug("cqels-p2p relay: send buffer of the connection to hub {} set to {} bytes, read back {}", hubId,
                socketBufferBytes, got);
    }

    /** The event loop of the connection {@code ctl} runs on, or {@code null} if it is not a Netty channel. */
    private static EventExecutor loop(RelayProtocol.Control ctl) {
        return ctl.stream().getConnection() instanceof P2PChannelOverNetty c ? c.getNettyChannel().eventLoop() : null;
    }

    /** One kept reservation; attempts run one at a time (each schedules the next only when it ends). */
    private final class Reservation {
        final Multiaddr listenAddr;
        final Circuit hub;
        final ConnectionHandler handler;
        final CompletableFuture<Void> first = new CompletableFuture<>();
        volatile RelayProtocol.Control control;   // non-null while reserved
        volatile long lastPongNanos;
        volatile boolean stopped;
        private int failures;

        Reservation(Multiaddr listenAddr, Circuit hub, ConnectionHandler handler) {
            this.listenAddr = listenAddr;
            this.hub = hub;
            this.handler = handler;
        }

        private boolean done() {
            return stopped || closed;
        }

        void attempt() {
            if (done()) {
                first.complete(null);
                return;
            }
            StreamPromise<? extends RelayProtocol.Control> promise;
            try {
                promise = binding.dial(host, hub.hubId(), hub.hubAddr());
            } catch (RuntimeException e) {
                failed(e);
                return;
            }
            promise.getController().orTimeout(STEP_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                    .thenCompose(ctl -> ctl.control("RESERVE", line -> onEvent(ctl, line), STEP_TIMEOUT_MS)
                            .thenApply(v -> ctl))
                    .whenComplete((ctl, e) -> {
                        if (e != null) {
                            promise.getStream().thenAccept(Stream::close);
                            failed(e);
                            return;
                        }
                        failures = 0;
                        lastPongNanos = System.nanoTime();
                        ReadClock clock = readClock(ctl);
                        limitSendBuffer(ctl, hub.hubId());
                        control = ctl;
                        first.complete(null);
                        logger.info("cqels-p2p relay: reserved on hub {} as {}", hub.hubId(), listenAddr);
                        ctl.stream().closeFuture().thenRun(() -> {
                            control = null;
                            if (!done()) {
                                logger.warn("cqels-p2p relay: reservation on hub {} closed — reserving again",
                                        hub.hubId());
                                retry();
                            }
                        });
                        if (done()) {   // stopped while reserving
                            ctl.stream().close();
                            return;
                        }
                        ping(ctl, clock, loop(ctl));
                    });
        }

        private void failed(Throwable e) {
            if (!first.isDone()) {
                logger.warn("cqels-p2p relay: reservation on hub {} failed — retrying in the background",
                        hub.hubId(), e);
            } else {
                logger.debug("cqels-p2p relay: reservation on hub {} failed — retrying", hub.hubId(), e);
            }
            first.complete(null);
            retry();
        }

        private void retry() {
            if (done()) {
                return;
            }
            long delay = Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS << Math.min(failures++, 5));
            later(delay, this::attempt);
        }

        /**
         * Every {@code pingMs}: reconnects when neither a {@code PONG} nor any byte from the hub ({@code clock})
         * arrived within {@code pongTimeoutMs}, else sends {@code PING}. A {@code PONG} waits behind every byte the
         * hub queued before it on the one connection, so a node that reads slowly sees it late while bytes keep
         * arriving. Runs on {@code loop}, the event loop of the connection to the hub (the common pool if
         * there is none), not on a shared pool where blocking work elsewhere could delay it. A check that
         * runs late counts its own delay as the hub's silence, and its {@code PING} goes out late too. Against a hub
         * without the unasked {@code PONG} (an older build) it drops a hub that answers once the delay passes
         * {@code pongTimeoutMs - pingMs} (10 s). Against an upgraded hub, whose unasked {@code PONG} comes 30–35 s
         * after the last {@code PING} it read, a check up to about 30 s late still passes, and a later one is
         * moot: the hub drops a node it has read nothing from for 60 s.
         */
        private void ping(RelayProtocol.Control ctl, ReadClock clock, EventExecutor loop) {
            later(loop, pingMs, () -> {
                if (done() || control != ctl) {
                    return;
                }
                long now = System.nanoTime();
                long limit = TimeUnit.MILLISECONDS.toNanos(pongTimeoutMs);
                if (now - lastPongNanos > limit) {
                    if (clock == null || now - clock.lastReadNanos() > limit) {
                        logger.warn("cqels-p2p relay: hub {} stopped answering — reconnecting", hub.hubId());
                        // the whole connection, not just the stream: the network hands a re-dial the connection it
                        // holds for the hub, and a dead one would keep it until the kernel gives up (~15 min)
                        ctl.stream().getConnection().close();   // the control stream's close listener retries
                        return;
                    }
                    keptByTraffic.incrementAndGet();
                }
                ctl.send("PING");
                ping(ctl, clock, loop);
            });
        }

        private void onEvent(RelayProtocol.Control ctl, String line) {
            String[] p = line.split(" ", -1);
            if (p[0].equals("PONG") && p.length == 1) {
                lastPongNanos = System.nanoTime();
            } else if (p[0].equals("INCOMING") && p.length == 3) {
                PeerId from;
                try {
                    from = PeerId.fromBase58(p[2]);
                } catch (RuntimeException e) {
                    logger.debug("cqels-p2p relay: hub {} sent a bad INCOMING line", hub.hubId());
                    return;
                }
                open(hub.hubId(), hub.hubAddr(), "ACCEPT " + p[1], false, from, handler)
                        .whenComplete((conn, e) -> {
                            if (e != null) {
                                logger.debug("cqels-p2p relay: accepting {} via hub {} failed", from, hub.hubId(), e);
                            }
                        });
            } else {
                logger.debug("cqels-p2p relay: hub {} sent an unknown control line", hub.hubId());
            }
        }

        void stop() {
            stopped = true;
            RelayProtocol.Control ctl = control;
            if (ctl != null) {
                ctl.stream().close();
            }
        }
    }
}
