package org.cqels.p2p.relay;

import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.libp2p.transport.implementation.P2PChannelOverNetty;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.channel.socket.SocketChannel;
import io.netty.util.AttributeKey;
import io.netty.util.concurrent.EventExecutor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The hub role of {@link RelayProtocol}: holds one control stream per reserved peer and splices a
 * {@code CONNECT} stream to the target's {@code ACCEPT} stream. It copies bytes without a byte or time limit
 * (the point of not using circuit relay v2), so its bounds are the peer allowlist, {@code maxReservations},
 * {@code maxCircuits} (pending and spliced; one source peer holds at most an eighth of them), the accept timeout
 * (which also bounds a stream's first line) and a control stream's liveness.
 *
 * <p><b>Liveness.</b> A reservation is kept while, within {@code controlIdleMs} (60 s), a PING arrived on its
 * control stream or any byte was read from the node's connection, or while the hub holds that connection's socket
 * paused now ({@code watch}). A node's PING shares one connection with every relayed stream it sends on, so it waits
 * behind the node's own data, and behind the hub's pauses of that socket; the node's data and those pauses show it is
 * there. While its PING is overdue but it counts as alive, the hub writes PONG unasked, at most one per
 * {@code PING_MS / 2} (15 s), looking every {@link #WATCH_MS} (5 s): the first 30–35 s after the last PING, later
 * ones 15–20 s apart. So the node sees at most 35 s between answers, 5 s under its 40 s PONG limit, and that 5 s is
 * the margin for a late timer (the watch runs on the event loop of the node's connection, not on a shared pool where
 * blocking work elsewhere could hold it back, and re-arms after each look, also after a look that threw). Without a
 * read clock on that connection (no connection channel found under the stream) the hub keeps the reservation on PING
 * alone, as older hubs did, and still drops it after {@code controlIdleMs} without one. A node that hangs is
 * dropped {@code controlIdleMs} to {@code controlIdleMs} plus {@link #WATCH_MS}, plus any delay of the hub's timer,
 * after the last byte the hub read from it; the hub goes on reading the bytes the node's kernel had queued, at the
 * receiver's rate. A node whose connection closes is dropped when the hub reads the close, after those bytes and
 * after any pause the hub holds on that socket then (at most {@code stallMs}). A node whose control logic is dead but
 * which still sends data keeps its reservation.
 *
 * <p><b>Buffer bounds.</b> Bytes a receiver has not yet taken wait on the hub, first as writes handed to the
 * receiver connection's event loop (in flight) and then in that connection's outbound buffer. A circuit's stream is a
 * mux child channel that cannot stop reading on its own and whose write completes at hand-off, so the bound is per
 * receiver connection and the brake is the sender's connection socket. What the hub holds for a receiver connection
 * ({@code held}) is its outbound buffer plus its in-flight count: {@code Splice.forward} adds a frame's bytes before
 * the write and subtracts them when the write's promise completes, which libp2p's mux channel does right after its
 * mux handler has written the frame into the connection's outbound buffer ({@code MuxChannel.doWrite}), so a frame is
 * in both figures only for that step on the receiver's loop. After each forward ({@code afterForward}): above the
 * high-water mark the hub stops reading the sender's socket ({@code block}) and resumes once every blocked circuit's
 * receiver holds less than half the mark, rechecked every {@value #RECHECK_MS} ms without waiting for a writability
 * event; a sender socket paused for more than {@code stallMs} has every circuit on it whose receiver still holds half
 * the mark closed in that one window, whether or not one of its own forwards found its receiver over the mark, and is
 * resumed ({@code recheck}). There is no per-receiver cap (decision E5): no circuit is closed because its receiver
 * connection's outbound buffer is large. Many senders feeding one receiver that reads normally fill that buffer well
 * past the mark, and a cap at 4 times the mark closed their circuits. What bounds a stopped receiver fed by many
 * senders is the pause (which counts the bytes in flight) and then the stall rule; what the hub holds for it until
 * then is about the mark plus what each sender forwards from the socket read in progress when it is paused. Outside
 * these bounds, in both directions, is a node whose own connection to the hub is relayed: its connection channel here
 * is a mux child of this hub's socket to another hub, not a socket. That happens when this hub also has
 * {@code CQELS_P2P_RELAY_VIA} set and the node reaches it through the other hub. Both directions were measured on a
 * hub with {@code CQELS_P2P_RELAY_VIA} and are declared outside the bound; no bound at the carrying socket is
 * planned. Not covered by that declaration: a hub without {@code CQELS_P2P_RELAY_VIA} that reached the node through
 * another hub, where the node's relay streams reuse that connection; the same code path applies (read from the code,
 * not run, not measured). As a sender: {@code block} pauses only a socket channel, so such a sender is never paused
 * and the stall rule never runs for it, and for a stopped receiver it feeds, only the hub-wide cap bounds what the hub
 * holds (up to 67,172,924 bytes in nine probe runs, against at most 1,066,592 with both nodes direct). As a
 * receiver: {@code Splice.root()} is that mux child, whose write completes at hand-off, so {@code held} counts only
 * the frames in flight while the bytes queue in the outbound buffer of the socket to the other hub, which no rule
 * here reads: not the pause, not the stall rule, not the hub-wide cap ({@code bufferedBytes} sums {@code held}). A
 * count of frames in flight above the mark can still pause the sender. What ends that queue is the other hub's own
 * stall rule, if it closes the circuit carrying the connection (93-186 MB queued in the nine runs while this hub
 * counted at most 1,115,094 bytes, until the other hub closed that circuit at 5.22-5.42 s). That queue grows with the
 * sender's rate: its peak was 5.2-6.2 times the sender's rate in MB/s. At the hub-wide cap over all receiver
 * connections (in-flight bytes included) the hub closes the receiver connection holding the most, then the next,
 * until the others hold less than the cap together ({@code closeLargestReceivers}); the circuit that happened to
 * forward is not closed for it. The connection holding the most can be a healthy receiver at its plateau, and closing
 * a connection also ends the circuits that connection sends on. Pausing a socket stalls every stream on it, so
 * circuits that share a sender connection are not isolated from each other. A receiver connection whose circuit was
 * closed for buffering is watched ({@code watchDrain}, {@link DrainWatch#tick}): if its pending bytes reach no new
 * minimum for {@code drainStallMs} while above zero, the hub closes that connection. The watch ends the first time the
 * buffer reaches zero (or the connection closes); a later rise starts a new watch only when another circuit to that
 * connection is closed for buffering. The hub sees its own buffer, not the kernel's: a receiver draining so slowly
 * that the hub's figure does not move for {@code drainStallMs} is closed although it drains. When the hub closes a
 * circuit while the sender's frames for it are still arriving, libp2p's mux handler logs each such frame at DEBUG and
 * drops it; the connection survives.
 *
 * <p><b>Receive buffer.</b> When a node reserves, the hub sets {@code SO_RCVBUF} on that node's connection
 * socket to {@code socketBufferBytes} ({@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES}; 0 leaves the kernel's default
 * and its autotuning), once per connection ({@code limitReceiveBuffer}): {@code accept} runs for every relay stream,
 * and a node reserves again on the same connection. A node's control stream and every relayed stream it sends on
 * share that socket, and the hub pauses the whole socket ({@code block}), so a live-view {@code ACK} or a {@code PING}
 * from a paused node waits behind every byte of the node's data queued before it; the node sets {@code SO_SNDBUF} on
 * its end ({@link HubRelayTransport}). The two short buffers keep that queue short only when the node writes its bulk
 * data only while its connection is writable (as cqels-p2p's live-view exporter does in {@code ExporterSession.drain}
 * ({@code ExporterSession.java}) and its peer-query server in {@code PeerQueryServer}'s {@code Output.body}
 * ({@code PeerQueryServer.java})): data a node writes regardless waits in its Netty outbound buffer, which has no
 * bound, ahead of the {@code ACK}, as before. The kernel clamps the request to {@code net.core.rmem_max} and raises a very small one to its minimum (no
 * lower bound of its own; a small size limits what the node can send to the hub). The size is set after the
 * connection's handshake, so the window scale chosen then stays; in a measurement a hub that set it before the
 * handshake (on its listener) measured the same {@code ACK} delays (longest 4.2-4.7 s, against 4.1-4.8 s set after
 * {@code RESERVE}). A failure to set it is logged and counted ({@link #socketBufferFailures}), and the reservation
 * goes on without it. A node that dials through the hub without reserving gets no such limit on its connection.
 *
 * <p>Confinement: a {@code Splice} and the circuits and pause state of its sender socket ({@link Ingress}) live on
 * that socket's event loop (a mux stream shares its parent's loop), and so does the control watch of the node on that
 * socket, which reads {@code Ingress.paused}; the drain watch of a receiver connection
 * ({@link DrainWatch}) lives on that connection's loop. Shared across loops: the counters and the peak (atomics), the
 * set of receiver connections (a concurrent set, read by {@code afterForward} on every sender loop), a receiver
 * connection's in-flight count (an {@code AtomicLong} channel attribute, created with {@code setIfAbsent}, added to
 * on sender loops and subtracted from on its own loop), and the closing mark of a receiver connection (the
 * {@code CLOSING} channel attribute). The mark is set with {@code setIfAbsent}, a compare-and-set: of the sender
 * loops at the hub-wide cap and the receiver's own drain watch, exactly one sets it, and only that one counts and
 * closes the connection; the others, and every later forward to it ({@code afterForward}), skip it as zero. Both
 * set it under one lock ({@code capLock}), which also covers the cap's check of the total and its choice of a
 * connection ({@code closeLargestReceivers}), so each eviction decides on the total the earlier marks left.
 */
public final class RelayHub {

    private static final Logger logger = LoggerFactory.getLogger(RelayHub.class);

    public static final int DEFAULT_MAX_RESERVATIONS = 64;
    public static final int DEFAULT_MAX_CIRCUITS = 256;
    public static final long DEFAULT_ACCEPT_TIMEOUT_MS = 10_000;
    /** Bytes a CONNECT stream may send before the target accepted; more closes it. */
    static final int MAX_EARLY_BYTES = 64 * 1024;
    /** The default high-water mark of bytes held per receiver connection ({@code CQELS_P2P_RELAY_BUFFER_BYTES}). */
    public static final long DEFAULT_HIGH_WATER = 1024 * 1024;
    /**
     * The smallest high-water mark {@code CQELS_P2P_RELAY_BUFFER_BYTES} accepts ({@code P2pConfig}): one 64 KiB
     * frame. Below it, the frames senders write pause their sockets at once.
     */
    public static final long MIN_HIGH_WATER = 64 * 1024;
    /**
     * The least hub-wide cap a hub built without an explicit one uses: {@link #DEFAULT_MAX_CIRCUITS} relayed
     * connections times the minimum mark ({@link #MIN_HIGH_WATER}), 16 MiB. The default cap is 64 times the mark but at
     * least this, so it is 16 MiB up to a 256 KiB mark and unchanged above it (64 MiB at the default mark). Where the
     * figure comes from (Linux loopback, one machine, receivers that read, each fed by 24 senders at the 64 KiB
     * mark): one such receiver held up to 1.64 MB, and 64 times that mark (4 MiB) closed reading receivers
     * in some runs with four of them unpinned, five or six on 2 CPUs, or ten on 4 CPUs; the worst case at
     * the full relayed-connection limit was estimated, not measured, at about 15 MB; with the floor in place ten of
     * them (240 relayed connections) held at most 6.23 MB together, and the cap closed none. It is fixed: it does not
     * follow a hub built with another circuit limit.
     */
    public static final long HUB_CAP_FLOOR = DEFAULT_MAX_CIRCUITS * MIN_HIGH_WATER;
    /**
     * The default socket buffer a hub sets on each reserved node's connection ({@code SO_RCVBUF}) and a node on its
     * hub connection ({@code SO_SNDBUF}), {@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES}: the effective size read
     * back on the host measured, where the requests of 262,144 and 1,048,576 bytes were both read back as it (the
     * kernel's clamp, {@code net.core.{r,w}mem_max}; inferred, not read).
     */
    public static final int DEFAULT_SOCKET_BUFFER_BYTES = 212_992;
    public static final long DEFAULT_STALL_MS = 5_000;
    public static final long DEFAULT_DRAIN_STALL_MS = 30_000;
    /** How often a paused sender socket and a watched receiver connection are re-checked. */
    static final long RECHECK_MS = 20;
    /**
     * How often a control stream's liveness is checked (or every {@code controlIdleMs}, if that is shorter): the
     * first unasked PONG goes out at most this long after a PING is overdue, so a node sees at most
     * {@code PING_MS} plus this between answers, under its 40 s PONG limit.
     */
    static final long WATCH_MS = HubRelayTransport.PING_MS / 6;
    private static final AttributeKey<Ingress> INGRESS = AttributeKey.valueOf(RelayHub.class, "ingress");
    private static final AttributeKey<DrainWatch> DRAIN_WATCH = AttributeKey.valueOf(RelayHub.class, "drainWatch");
    /**
     * Bytes forwarded to a receiver connection's stream and not yet handed to that connection: they wait for its event
     * loop. Added on the sender's loop, subtracted when the write's promise completes (on the receiver's loop).
     */
    private static final AttributeKey<AtomicLong> IN_FLIGHT = AttributeKey.valueOf(RelayHub.class, "inFlight");
    /** Set, once, on a receiver connection the hub is closing for buffering. */
    private static final AttributeKey<Boolean> CLOSING = AttributeKey.valueOf(RelayHub.class, "closingForBuffer");
    /**
     * Set once on a reserved node's connection when the hub has tried to limit its receive buffer: the size read back,
     * or -1 if setting it failed.
     */
    private static final AttributeKey<Integer> RECEIVE_BUFFER = AttributeKey.valueOf(RelayHub.class, "receiveBuffer");

    private final Set<PeerId> allow;
    private final int maxReservations;
    private final int maxCircuits;
    private final long acceptTimeoutMs;
    private final long highWater;
    private final long lowWater;
    private final long hubCap;
    private final long stallMs;
    private final long drainStallMs;
    private final int socketBufferBytes;
    /** Reserved node connections whose receive buffer the hub could not set ({@link #limitReceiveBuffer}). */
    private final AtomicInteger socketBufferFailures = new AtomicInteger();
    /** Every connection that receives a circuit's bytes, until it closes: what {@link #bufferedBytes} sums. */
    private final Set<Channel> receivers = ConcurrentHashMap.newKeySet();
    /** Serializes the hub-wide cap's check, choice and mark and the drain watch's mark ({@code drainTick}). */
    private final Object capLock = new Object();
    private final AtomicLong bufferedPeak = new AtomicLong();
    private final AtomicInteger circuitsClosedForBuffer = new AtomicInteger();
    private final AtomicInteger connectionsClosedForBuffer = new AtomicInteger();
    /** Control-stream checks with no PING within {@code controlIdleMs} that kept the reservation: a test hook. */
    private final AtomicInteger creditedChecks = new AtomicInteger();
    /** Set once the hub has logged a control stream it watches without a read clock ({@code watch}). */
    private final AtomicBoolean noClockLogged = new AtomicBoolean();
    private final Map<PeerId, Stream> reservations = new ConcurrentHashMap<>();
    private final Map<String, Pending> pending = new ConcurrentHashMap<>();
    private final AtomicInteger circuits = new AtomicInteger();
    private final Map<PeerId, Integer> circuitsBySource = new ConcurrentHashMap<>();
    private final SecureRandom random = new SecureRandom();
    private volatile boolean ignorePings;   // test hook: a hub whose connection is up but no longer answers
    /** A control stream with no PING for this long is closed (its node is gone): two missed PINGs. */
    private volatile long controlIdleMs = 2 * HubRelayTransport.PING_MS;

    private record Pending(Stream source, Splice splice, PeerId target) {
    }

    /** The circuits and the pause of one sender socket. Confined to that socket's event loop. */
    private static final class Ingress {
        /** Every linked {@code Splice} reading from this socket, until its stream goes inactive. */
        final Set<Splice> splices = new LinkedHashSet<>();
        final Set<Splice> blocked = new LinkedHashSet<>();
        /** Also read by the control watch of this socket's node ({@code watchTick}), which runs on the same loop. */
        boolean paused;
        long pausedSince;
    }

    /** What a drain watch does after one look at its connection's pending bytes. */
    enum Drain { CONTINUE, END, CLOSE }

    /** The drain watch of one receiver connection. Confined to that connection's event loop. */
    static final class DrainWatch {
        private final long stallNanos;
        private long min;
        private long progressAt;

        DrainWatch(long pending, long now, long stallNanos) {
            this.min = pending;
            this.progressAt = now;
            this.stallNanos = stallNanos;
        }

        /**
         * One look at the connection's pending bytes at {@code now} (nanoseconds). Progress is a new minimum, which
         * restarts the limit; an equal or higher figure is none (a PONG queued for the receiver raises it). Zero
         * ends the watch, the first time it is seen; no progress for {@code stallNanos} closes the connection.
         */
        Drain tick(long pending, long now) {
            if (pending == 0) {
                return Drain.END;
            }
            if (pending < min) {
                min = pending;
                progressAt = now;
                return Drain.CONTINUE;
            }
            return now - progressAt >= stallNanos ? Drain.CLOSE : Drain.CONTINUE;
        }
    }

    /** @param allow the PeerIDs this hub serves (to reserve and to connect); empty serves any peer */
    public RelayHub(Set<PeerId> allow) {
        this(allow, DEFAULT_HIGH_WATER);
    }

    /**
     * @param allow     the PeerIDs this hub serves (to reserve and to connect); empty serves any peer
     * @param highWater the high-water mark per receiver connection ({@code CQELS_P2P_RELAY_BUFFER_BYTES}, checked
     *                  by {@code P2pConfig}); the hub-wide cap is 64 times it, at least {@link #HUB_CAP_FLOOR}
     */
    public RelayHub(Set<PeerId> allow, long highWater) {
        this(allow, highWater, DEFAULT_SOCKET_BUFFER_BYTES);
    }

    /**
     * @param allow             the PeerIDs this hub serves (to reserve and to connect); empty serves any peer
     * @param highWater         the high-water mark per receiver connection ({@code CQELS_P2P_RELAY_BUFFER_BYTES},
     *                          checked by {@code P2pConfig}); the hub-wide cap is 64 times it, at least
     *                          {@link #HUB_CAP_FLOOR}
     * @param socketBufferBytes the {@code SO_RCVBUF} set on each reserved node's connection
     *                          ({@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES}); 0 leaves the kernel's default
     */
    public RelayHub(Set<PeerId> allow, long highWater, int socketBufferBytes) {
        this(allow, DEFAULT_MAX_RESERVATIONS, DEFAULT_MAX_CIRCUITS, DEFAULT_ACCEPT_TIMEOUT_MS, highWater,
                socketBufferBytes);
    }

    public RelayHub(Set<PeerId> allow, int maxReservations, int maxCircuits, long acceptTimeoutMs) {
        this(allow, maxReservations, maxCircuits, acceptTimeoutMs, DEFAULT_HIGH_WATER, DEFAULT_SOCKET_BUFFER_BYTES);
    }

    private RelayHub(Set<PeerId> allow, int maxReservations, int maxCircuits, long acceptTimeoutMs,
                     long highWater, int socketBufferBytes) {
        this(allow, maxReservations, maxCircuits, acceptTimeoutMs, highWater, defaultHubCap(highWater),
                DEFAULT_STALL_MS, DEFAULT_DRAIN_STALL_MS, socketBufferBytes);
    }

    /** The hub-wide cap of a hub built without an explicit one: 64 times the mark, at least {@link #HUB_CAP_FLOOR}. */
    static long defaultHubCap(long highWater) {
        return Math.max(64 * highWater, HUB_CAP_FLOOR);
    }

    /** As the constructor below, with the default socket buffer ({@link #DEFAULT_SOCKET_BUFFER_BYTES}). */
    public RelayHub(Set<PeerId> allow, int maxReservations, int maxCircuits, long acceptTimeoutMs, long highWater,
                    long hubCap, long stallMs, long drainStallMs) {
        this(allow, maxReservations, maxCircuits, acceptTimeoutMs, highWater, hubCap, stallMs, drainStallMs,
                DEFAULT_SOCKET_BUFFER_BYTES);
    }

    /**
     * @param highWater    bytes held for a receiver connection (outbound buffer plus in flight) above which the hub
     *                     pauses the sender's connection; it resumes below half of it
     * @param hubCap       bytes held for all receiver connections together (in flight included) at which the hub
     *                     closes the receiver connections holding the most
     * @param stallMs      how long a sender connection may stay paused before its circuits whose receivers still
     *                     hold half the high-water mark are closed
     * @param drainStallMs how long a receiver connection whose circuit was closed for buffering may go without
     *                     draining before the hub closes it
     * @param socketBufferBytes the {@code SO_RCVBUF} set on each reserved node's connection; 0 leaves the kernel's
     *                     default
     * @throws IllegalArgumentException unless {@code 2 <= highWater <= hubCap} (so the low-water mark,
     *                                  half the high-water mark, is positive), both times are positive and
     *                                  {@code socketBufferBytes} is not negative
     */
    public RelayHub(Set<PeerId> allow, int maxReservations, int maxCircuits, long acceptTimeoutMs, long highWater,
                    long hubCap, long stallMs, long drainStallMs, int socketBufferBytes) {
        if (highWater < 2 || hubCap < highWater) {
            throw new IllegalArgumentException("relay hub buffer limits need 2 <= highWater <= hubCap: "
                    + highWater + ", " + hubCap);
        }
        if (stallMs <= 0 || drainStallMs <= 0) {
            throw new IllegalArgumentException("relay hub stallMs and drainStallMs must be positive: " + stallMs
                    + ", " + drainStallMs);
        }
        if (socketBufferBytes < 0) {
            throw new IllegalArgumentException("relay hub socketBufferBytes must not be negative: "
                    + socketBufferBytes);
        }
        this.allow = Set.copyOf(allow);
        this.maxReservations = maxReservations;
        this.maxCircuits = maxCircuits;
        this.acceptTimeoutMs = acceptTimeoutMs;
        this.highWater = highWater;
        this.lowWater = highWater / 2;
        this.hubCap = hubCap;
        this.stallMs = stallMs;
        this.drainStallMs = drainStallMs;
        this.socketBufferBytes = socketBufferBytes;
    }

    /** Peers holding a reservation now. */
    public int reservations() {
        return reservations.size();
    }

    /** Circuits pending or spliced now. */
    public int circuits() {
        return circuits.get();
    }

    /**
     * Bytes the hub holds now for the connections that receive circuits ({@link #held}: outbound buffer plus bytes in
     * flight to it). A connection the hub is closing for buffering counts as zero from the moment it is chosen.
     */
    public long bufferedBytes() {
        long total = 0;
        for (Channel root : receivers) {
            if (!closing(root)) {
                total += held(root);
            }
        }
        bufferedPeak.accumulateAndGet(total, Math::max);
        return total;
    }

    /** The largest {@link #bufferedBytes} the hub has seen (sampled after each forward and on each read of it). */
    public long bufferedPeakBytes() {
        return bufferedPeak.get();
    }

    /**
     * Circuits the hub closed because their receiver did not drain, at the stall limit. A circuit that ends because
     * its receiver's connection was closed at the hub-wide cap is not counted here.
     */
    public int circuitsClosedForBuffer() {
        return circuitsClosedForBuffer.get();
    }

    /**
     * Receiver connections the hub closed for buffering, each counted once: at the hub-wide cap (the connection
     * holding the most), or when it made no drain progress for {@code drainStallMs} after one of its circuits was
     * closed for buffering. The circuits that end with such a connection are not counted in
     * {@link #circuitsClosedForBuffer}.
     */
    public int connectionsClosedForBuffer() {
        return connectionsClosedForBuffer.get();
    }

    /**
     * Bytes the hub holds for receiver connection {@code root}: its outbound buffer plus the bytes forwarded to its
     * streams and still on their way to its event loop ({@link #inFlight}); 0 once it is closed, so its in-flight
     * count drops out of every total with it.
     */
    static long held(Channel root) {
        return root == null || !root.isOpen() ? 0 : pending(root) + inFlight(root);
    }

    /** Bytes forwarded to {@code root}'s streams whose write has not completed yet. */
    static long inFlight(Channel root) {
        AtomicLong n = root.attr(IN_FLIGHT).get();
        return n == null ? 0 : n.get();
    }

    private static AtomicLong inFlightCounter(Channel root) {
        AtomicLong n = root.attr(IN_FLIGHT).get();
        if (n == null) {
            AtomicLong created = new AtomicLong();
            n = root.attr(IN_FLIGHT).setIfAbsent(created);
            if (n == null) {
                n = created;
            }
        }
        return n;
    }

    /** Bytes pending in {@code ch}'s outbound buffer; 0 once it is closed (the buffer is then null). */
    static long pending(Channel ch) {
        ChannelOutboundBuffer b = ch == null ? null : ch.unsafe().outboundBuffer();
        return b == null ? 0 : b.totalPendingWriteBytes();
    }

    /**
     * After {@code s} forwarded bytes, on its sender socket's event loop: pause the sender when what the hub holds
     * for that receiver ({@link #held}, in-flight bytes included) is above the high-water mark, and at the hub-wide
     * cap ({@link #bufferedBytes}, in-flight bytes included) close the receiver connections holding the most. A
     * receiver connection the hub is already closing for buffering counts as zero ({@link #markClosing}), so a
     * forward to it does not pause the sender. Reading the total is one pass over the receiver connections per
     * forwarded frame, on the sender's loop (not measured as a cost of its own).
     */
    private void afterForward(Splice s) {
        Channel receiver = s.peer.root();
        if (!closing(receiver) && held(receiver) > highWater) {
            block(s);
        }
        if (bufferedBytes() >= hubCap) {
            closeLargestReceivers();
        }
    }

    /**
     * At the hub-wide cap, on any sender loop: closes the receiver connection holding the most, then the next, while
     * the connections not being closed hold at least {@code hubCap} together. Choosing a connection marks it
     * ({@link #markClosing}), so it counts as zero from then on. The check of the total, the choice and the mark are
     * one critical section on {@code capLock}, shared with the drain watch's mark ({@code drainTick}): a loop that
     * reaches the cap at the same moment as another waits for it and then decides on the total that one left, so it
     * closes no further connection once that total is below the cap. The section reads the counters and sets marks
     * only; the log line and the close run after it.
     */
    void closeLargestReceivers() {
        record Eviction(Channel receiver, long most, long total) {
        }
        List<Eviction> chosen = new ArrayList<>();
        synchronized (capLock) {
            long total;
            while ((total = bufferedBytes()) >= hubCap) {
                Channel largest = null;
                long most = 0;
                for (Channel r : receivers) {
                    long p = closing(r) ? 0 : held(r);
                    if (p > most) {
                        most = p;
                        largest = r;
                    }
                }
                if (largest == null) {
                    break;
                }
                if (markClosing(largest)) {
                    connectionsClosedForBuffer.incrementAndGet();
                    chosen.add(new Eviction(largest, most, total));
                }
            }
        }
        for (Eviction e : chosen) {
            logger.info("cqels-p2p relay hub: closing the receiver connection holding the most, {} of {} bytes"
                    + " pending at the hub-wide cap of {}", e.most(), e.total(), hubCap);
            e.receiver().close();
        }
    }

    /** Marks {@code receiver} as being closed for buffering: {@code true} for exactly one caller per connection. */
    private static boolean markClosing(Channel receiver) {
        return receiver.attr(CLOSING).setIfAbsent(Boolean.TRUE) == null;
    }

    private static boolean closing(Channel receiver) {
        return receiver.attr(CLOSING).get() != null;
    }

    /** Closes {@code s}'s circuit for buffering (counted once per circuit) and watches its receiver's drain. */
    private void closeForBuffer(Splice s, String why) {
        if (!s.circuitClosed.compareAndSet(false, true)) {
            return;
        }
        circuitsClosedForBuffer.incrementAndGet();
        Channel receiver = s.peer.root();
        logger.info("cqels-p2p relay hub: closing a circuit to {} ({}), {} bytes pending for it",
                s.peer.stream.remotePeerId(), why, held(receiver));
        s.stream.close();
        s.peer.stream.close();
        watchDrain(receiver);
    }

    /** Marks {@code s} blocked and stops reading its sender's socket. Only a socket channel is paused. */
    private void block(Splice s) {
        Channel sender = s.root();
        if (!(sender instanceof SocketChannel)) {
            return;
        }
        if (!sender.eventLoop().inEventLoop()) {
            execute(sender, () -> block(s));
            return;
        }
        Ingress in = ingress(sender);
        in.blocked.add(s);
        if (!in.paused) {
            in.paused = true;
            in.pausedSince = System.nanoTime();
            sender.config().setAutoRead(false);   // on the socket's own loop: no further read
            Ingress i = in;
            schedule(sender, () -> recheck(sender, i));
        }
    }

    /** {@code sender}'s ingress state, created on first use. On {@code sender}'s loop. */
    private static Ingress ingress(Channel sender) {
        Ingress in = sender.attr(INGRESS).get();
        if (in == null) {
            in = new Ingress();
            sender.attr(INGRESS).set(in);
        }
        return in;
    }

    /**
     * On the paused sender socket's loop: unblocks circuits whose receiver fell below the low-water mark, resumes
     * the socket when none is blocked, and once it has been paused for {@code stallMs} closes every circuit on it
     * whose receiver still holds at least the low-water mark: the blocked ones and every other circuit on it whose
     * receiver holds that much, whether or not one of its own forwards found its receiver over the mark (the limit
     * is per sender connection, so none is left for a second window). If the body throws, the socket is resumed
     * anyway: no further recheck would run to do it.
     */
    private void recheck(Channel sender, Ingress in) {
        boolean again = false;
        try {
            if (sender.isActive()) {
                in.blocked.removeIf(s -> s.circuitClosed.get() || !s.channel.isActive()
                        || held(s.peer.root()) < lowWater);
                if (!in.blocked.isEmpty()
                        && System.nanoTime() - in.pausedSince >= TimeUnit.MILLISECONDS.toNanos(stallMs)) {
                    for (Splice s : in.splices) {
                        if (!s.circuitClosed.get() && s.channel.isActive() && held(s.peer.root()) >= lowWater) {
                            in.blocked.add(s);
                        }
                    }
                    for (Splice s : List.copyOf(in.blocked)) {
                        closeForBuffer(s, "paused " + stallMs + " ms");
                    }
                    in.blocked.clear();
                }
                again = !in.blocked.isEmpty();
            }
        } finally {
            if (again) {
                schedule(sender, () -> recheck(sender, in));
            } else {
                in.blocked.clear();
                in.paused = false;
                if (sender.isActive()) {
                    sender.config().setAutoRead(true);   // issues the read itself
                }
            }
        }
    }

    /** Starts watching {@code receiver}'s drain on its own loop, unless a watch already runs. */
    private void watchDrain(Channel receiver) {
        execute(receiver, () -> {
            if (!receiver.isActive() || receiver.attr(DRAIN_WATCH).get() != null) {
                return;
            }
            DrainWatch w = new DrainWatch(pending(receiver), System.nanoTime(),
                    TimeUnit.MILLISECONDS.toNanos(drainStallMs));
            receiver.attr(DRAIN_WATCH).set(w);
            schedule(receiver, () -> drainTick(receiver, w));
        });
    }

    /**
     * One look of the drain watch ({@link DrainWatch#tick}); the watch also ends when the connection closes. A
     * connection the hub-wide cap already chose is not counted again ({@link #markClosing}).
     */
    void drainTick(Channel receiver, DrainWatch w) {
        long p = pending(receiver);
        Drain d = receiver.isActive() ? w.tick(p, System.nanoTime()) : Drain.END;
        if (d == Drain.CONTINUE) {
            schedule(receiver, () -> drainTick(receiver, w));
            return;
        }
        receiver.attr(DRAIN_WATCH).set(null);
        boolean marked;
        synchronized (capLock) {   // not while closeLargestReceivers decides on the total
            marked = d == Drain.CLOSE && markClosing(receiver);
        }
        if (marked) {
            connectionsClosedForBuffer.incrementAndGet();
            logger.info("cqels-p2p relay hub: closing a receiver connection that did not drain for {} ms,"
                    + " {} bytes pending", drainStallMs, p);
            receiver.close();
        }
    }

    private static void execute(Channel ch, Runnable task) {
        try {
            ch.eventLoop().execute(task);
        } catch (RejectedExecutionException e) {
            logger.debug("cqels-p2p relay hub: event loop shut down", e);   // the host is stopping
        }
    }

    private static void schedule(Channel ch, Runnable task) {
        try {
            ch.eventLoop().schedule(task, RECHECK_MS, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            logger.debug("cqels-p2p relay hub: event loop shut down", e);   // the host is stopping
        }
    }

    void track(Channel root) {
        if (root != null && receivers.add(root)) {
            root.closeFuture().addListener(f -> receivers.remove(root));
        }
    }

    /** Test hook: {@code true} reads {@code PING} on control streams without answering it. */
    void ignorePings(boolean ignore) {
        ignorePings = ignore;
    }

    /**
     * Test hook: the {@link System#nanoTime} at which the hub last paused sender socket {@code sender}, read on that
     * socket's loop.
     */
    static long pausedSince(Channel sender) throws Exception {
        return sender.eventLoop().submit(() -> {
            Ingress in = sender.attr(INGRESS).get();
            if (in == null || in.pausedSince == 0) {
                throw new IllegalStateException("the hub never paused " + sender);
            }
            return in.pausedSince;
        }).get(5, TimeUnit.SECONDS);
    }

    /** Test hook: how long a control stream may go without a PING before the hub closes it. */
    void controlIdleMs(long ms) {
        controlIdleMs = ms;
    }

    /** Test hook: the control-idle limit now in force. */
    long controlIdleMs() {
        return controlIdleMs;
    }

    /** Test hook: {@code peer}'s control stream, or {@code null} while it holds no reservation. */
    Stream controlStream(PeerId peer) {
        return reservations.get(peer);
    }

    /**
     * Test hook: control-stream checks that found no PING within {@code controlIdleMs} and kept the reservation all
     * the same, on the node's traffic or a pause the hub held on its connection.
     */
    int creditedChecks() {
        return creditedChecks.get();
    }

    void accept(Stream stream) {
        boolean[] control = {false};
        AtomicBoolean firstLine = new AtomicBoolean();
        AtomicLong lastPing = new AtomicLong(System.nanoTime());
        AtomicLong lastPong = new AtomicLong(System.nanoTime());
        // a stream that never completes its first line holds no bound: closed like an unaccepted CONNECT
        CompletableFuture.delayedExecutor(acceptTimeoutMs, TimeUnit.MILLISECONDS).execute(() -> {
            if (!firstLine.get()) {
                stream.close();
            }
        });
        stream.pushHandler(new RelayProtocol.Lines(line -> {
            firstLine.set(true);
            if (control[0]) {
                if (!"PING".equals(line)) {
                    stream.close();
                    return false;
                }
                lastPing.set(System.nanoTime());
                if (!ignorePings) {
                    RelayProtocol.write(stream, "PONG");
                    lastPong.set(System.nanoTime());
                }
                return true;
            }
            String[] p = line.split(" ", -1);
            if (p[0].equals("RESERVE") && p.length == 1) {
                control[0] = reserve(stream);
                if (control[0]) {
                    limitReceiveBuffer(stream);
                    watch(stream, lastPing, lastPong);
                }
                return control[0];
            }
            if (p[0].equals("CONNECT") && p.length == 2) {
                connect(stream, p[1]);
            } else if (p[0].equals("ACCEPT") && p.length == 2) {
                accepted(stream, p[1]);
            } else {
                refuse(stream, "bad-request");
            }
            return false;
        }));
    }

    private boolean allowed(PeerId peer) {
        return allow.isEmpty() || allow.contains(peer);
    }

    private static void refuse(Stream stream, String reason) {
        RelayProtocol.write(stream, "ERR " + reason);
        stream.close();
    }

    private boolean reserve(Stream stream) {
        PeerId peer = stream.remotePeerId();
        if (!allowed(peer)) {
            refuse(stream, "denied");
            return false;
        }
        Stream old;
        synchronized (reservations) {
            old = reservations.get(peer);
            if (old == null && reservations.size() >= maxReservations) {
                refuse(stream, "full");
                return false;
            }
            reservations.put(peer, stream);
        }
        if (old != null) {
            old.close();   // the peer reconnected; its previous control stream is stale
        }
        stream.closeFuture().thenRun(() -> reservations.remove(peer, stream));
        RelayProtocol.write(stream, "OK");
        logger.debug("cqels-p2p relay hub: reservation for {}", peer);
        return true;
    }

    /**
     * Sets {@code SO_RCVBUF} to {@code socketBufferBytes} on the connection socket control stream {@code control}
     * runs on, once per connection: a node that reserves again on the same connection finds it set. On the
     * connection's event loop (a stream shares its parent's loop), so two RESERVEs on one connection do not race. A
     * connection that is not a socket channel (the node reaches the hub over a relayed connection), or an option the
     * channel refuses or fails to set, is logged and counted, and the reservation goes on without it. A control
     * stream that is not a Netty channel with a parent connection is skipped here without a log line or a count;
     * {@code watch}, called right after this, logs such a stream as one whose reservation it keeps on PING alone.
     */
    private void limitReceiveBuffer(Stream control) {
        if (socketBufferBytes == 0) {
            return;
        }
        Channel root = control instanceof P2PChannelOverNetty c ? c.getNettyChannel().parent() : null;
        if (root == null || root.attr(RECEIVE_BUFFER).get() != null) {
            return;
        }
        int got = -1;
        try {
            if (root instanceof SocketChannel
                    && root.config().setOption(ChannelOption.SO_RCVBUF, socketBufferBytes)) {
                got = root.config().getOption(ChannelOption.SO_RCVBUF);
            }
        } catch (RuntimeException e) {
            logger.debug("cqels-p2p relay hub: setting SO_RCVBUF on {}'s connection failed", control.remotePeerId(),
                    e);
        }
        root.attr(RECEIVE_BUFFER).set(got);
        if (got < 0) {
            socketBufferFailures.incrementAndGet();
            logger.warn("cqels-p2p relay hub: could not set the receive buffer of {}'s connection to {} bytes"
                    + " ({}); it keeps the kernel's", control.remotePeerId(), socketBufferBytes, root);
        } else {
            logger.debug("cqels-p2p relay hub: receive buffer of {}'s connection set to {} bytes, read back {}",
                    control.remotePeerId(), socketBufferBytes, got);
        }
    }

    /**
     * Test hook: the {@code SO_RCVBUF} the hub read back after setting it on reserved node connection {@code root}
     * ({@link #limitReceiveBuffer}), -1 if setting it failed, or 0 if the hub has not set it.
     */
    static int receiveBufferBytes(Channel root) {
        Integer got = root.attr(RECEIVE_BUFFER).get();
        return got == null ? 0 : got;
    }

    /** Test hook: reserved node connections whose receive buffer the hub could not set. */
    int socketBufferFailures() {
        return socketBufferFailures.get();
    }

    /**
     * Watches control stream {@code control} until it closes. Its node counts as alive while, within
     * {@code controlIdleMs}, a PING arrived or any byte was read from the node's connection (a
     * {@link HubRelayTransport.ReadClock} at the head of that connection's pipeline), or while the hub holds that
     * connection's socket paused now ({@link #block}): the hub's own pause, and the node's data ahead of it in the
     * kernel buffers, hold the node's PING back. Otherwise the stream is closed. While the node's PING is overdue
     * (none for more than {@code PING_MS}) but it counts as alive, the hub writes {@code PONG} unasked whenever it has
     * written none for {@code PING_MS / 2}, so the node's own check sees an answer: the hub's direction to a sender it
     * pauses is not held up. {@code block}, {@code recheck}, the stall rule and both caps are unchanged.
     *
     * <p>The watch runs on the event loop of the node's connection, which is also where that connection's pause state
     * lives, not on a shared pool where blocking work elsewhere could hold back the unasked {@code PONG}. If
     * the hub finds no connection channel under the stream, or cannot put a read clock on it, the node counts as
     * alive on PING alone (the older rule; a pause counts only when the connection is known) and the
     * reservation still expires after {@code controlIdleMs} without one; the watch then runs on the stream's own
     * event loop, or on the common pool for a stream that is not a Netty channel. It runs inside the {@code RESERVE}
     * line's callback, after {@code OK} went out, so it must not throw: no watch would be armed and the reservation
     * would never expire. For the same reason each look re-arms the watch even if it throws.
     */
    private void watch(Stream control, AtomicLong lastPing, AtomicLong lastPong) {
        Channel stream = control instanceof P2PChannelOverNetty n ? n.getNettyChannel() : null;
        Channel root = stream == null ? null : stream.parent();
        HubRelayTransport.ReadClock clock = null;
        RuntimeException failure = null;
        if (root != null) {
            try {
                clock = HubRelayTransport.ReadClock.on(root);
            } catch (RuntimeException e) {
                failure = e;
                logger.debug("cqels-p2p relay hub: no read clock on {}", root, e);
            }
        }
        if (clock == null) {
            String why = stream == null ? "is not a Netty channel" : root == null ? "has no connection channel"
                    : "has a connection channel that takes no read clock (" + failure + ")";
            if (noClockLogged.compareAndSet(false, true)) {
                logger.warn("cqels-p2p relay hub: the control stream of {} {}; its reservation is kept on PING alone"
                        + " (logged once)", control.remotePeerId(), why);
            } else {
                logger.debug("cqels-p2p relay hub: the control stream of {} {}; its reservation is kept on PING"
                        + " alone", control.remotePeerId(), why);
            }
        }
        EventExecutor loop = root != null ? root.eventLoop() : stream != null ? stream.eventLoop() : null;
        watchTick(control, lastPing, lastPong, root, clock, loop, controlIdleMs);
    }

    /**
     * One look of {@link #watch}, every {@link #WATCH_MS} or every {@code idleMs} if that is shorter, on {@code loop}
     * ({@code root}'s event loop when {@code root} is known), or on the common pool when {@code loop} is null.
     */
    private void watchTick(Stream control, AtomicLong lastPing, AtomicLong lastPong, Channel root,
                           HubRelayTransport.ReadClock clock, EventExecutor loop, long idleMs) {
        Runnable look = () -> {
            boolean ended = false;   // the stream is closed, or this look closed it: no further look
            try {
                if (control.closeFuture().isDone()) {
                    ended = true;
                    return;
                }
                long now = System.nanoTime();
                long idle = TimeUnit.MILLISECONDS.toNanos(idleMs);
                boolean alive = clock != null && now - clock.lastReadNanos() < idle || root != null && paused(root);
                if (now - lastPing.get() >= idle) {
                    if (!alive) {
                        logger.debug("cqels-p2p relay hub: no PING from {} for {} ms, and no byte or pause in that"
                                + " time, dropping its reservation", control.remotePeerId(), idleMs);
                        control.close();
                        ended = true;
                        return;
                    }
                    creditedChecks.incrementAndGet();
                }
                long ping = TimeUnit.MILLISECONDS.toNanos(HubRelayTransport.PING_MS);
                if (alive && !ignorePings && now - lastPing.get() > ping && now - lastPong.get() >= ping / 2) {
                    lastPong.set(now);
                    RelayProtocol.write(control, "PONG");
                }
            } finally {
                if (!ended) {   // also after a throw: a watch that stopped would keep the reservation for good
                    watchTick(control, lastPing, lastPong, root, clock, loop, idleMs);
                }
            }
        };
        long delayMs = Math.min(WATCH_MS, idleMs);
        if (loop == null) {
            CompletableFuture.delayedExecutor(delayMs, TimeUnit.MILLISECONDS).execute(look);
            return;
        }
        try {
            loop.schedule(look, delayMs, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            logger.debug("cqels-p2p relay hub: event loop shut down", e);   // the host is stopping
        }
    }

    /** Whether the hub holds socket {@code root} paused now ({@link #block}); on {@code root}'s event loop. */
    private static boolean paused(Channel root) {
        Ingress in = root.attr(INGRESS).get();
        return in != null && in.paused;
    }

    private void connect(Stream source, String targetId) {
        PeerId from = source.remotePeerId();
        if (!allowed(from)) {
            refuse(source, "denied");
            return;
        }
        PeerId target;
        try {
            target = PeerId.fromBase58(targetId);
        } catch (RuntimeException e) {
            refuse(source, "bad-request");
            return;
        }
        if (target.equals(from)) {
            refuse(source, "bad-request");
            return;
        }
        Stream control = reservations.get(target);
        if (control == null) {
            refuse(source, "no-reservation");
            return;
        }
        if (circuits.incrementAndGet() > maxCircuits) {
            circuits.decrementAndGet();
            refuse(source, "busy");
            return;
        }
        if (circuitsBySource.merge(from, 1, Integer::sum) > Math.max(1, maxCircuits / 8)) {
            release(from);
            refuse(source, "busy");
            return;
        }
        String token = HexFormat.of().formatHex(token());
        Splice splice = new Splice(this, source, new AtomicBoolean());
        source.pushHandler(splice);   // holds early bytes until the target accepts
        Pending p = new Pending(source, splice, target);
        pending.put(token, p);
        // the source stream closes exactly once on every path (timeout, refusal, either end of a splice)
        source.closeFuture().thenRun(() -> {
            pending.remove(token, p);
            release(from);
        });
        CompletableFuture.delayedExecutor(acceptTimeoutMs, TimeUnit.MILLISECONDS).execute(() -> {
            if (pending.remove(token, p)) {
                refuse(source, "timeout");
            }
        });
        RelayProtocol.write(control, "INCOMING " + token + " " + from.toBase58());
    }

    private void release(PeerId source) {
        circuitsBySource.computeIfPresent(source, (k, n) -> n == 1 ? null : n - 1);
        circuits.decrementAndGet();
    }

    private byte[] token() {
        byte[] t = new byte[16];
        random.nextBytes(t);
        return t;
    }

    private void accepted(Stream target, String token) {
        Pending p = pending.remove(token);
        if (p == null || !p.target().equals(target.remotePeerId())) {
            if (p != null) {
                refuse(p.source(), "accept-mismatch");
            }
            refuse(target, "unknown-token");
            return;
        }
        Splice back = new Splice(this, target, p.splice().circuitClosed);
        target.pushHandler(back);
        track(back.root());
        track(p.splice().root());
        // OK first on both, then link: bytes each end sends after its OK reach the other after the other's OK
        RelayProtocol.write(p.source(), "OK");
        RelayProtocol.write(target, "OK");
        p.splice().link(back);
        back.link(p.splice());
        target.closeFuture().thenRun(p.source()::close);
        p.source().closeFuture().thenRun(target::close);
    }

    /**
     * Copies every byte read on its stream to the linked {@code Splice}'s stream; buffers up to
     * {@link #MAX_EARLY_BYTES} read before {@link #link}. Confined to its stream's event loop, which is its sender
     * socket's loop.
     */
    static final class Splice extends ChannelInboundHandlerAdapter {
        private final RelayHub hub;
        private final Stream stream;
        private final Channel channel;
        /** Shared by the two {@code Splice}s of one circuit: the circuit is counted closed for buffering once. */
        final AtomicBoolean circuitClosed;
        private ChannelHandlerContext ctx;
        /** The other direction's {@code Splice}: written once on this loop by {@link #link}, read by the hub. */
        private volatile Splice peer;
        private ByteBuf early;

        Splice(RelayHub hub, Stream stream, AtomicBoolean circuitClosed) {
            this.hub = hub;
            this.stream = stream;
            this.channel = ((P2PChannelOverNetty) stream).getNettyChannel();
            this.circuitClosed = circuitClosed;
        }

        /** This stream's connection channel on the hub: the socket its sender's bytes arrive on. */
        Channel root() {
            return channel.parent();
        }

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            this.ctx = ctx;
        }

        void link(Splice other) {
            ctx.executor().execute(() -> {
                peer = other;
                if (channel.isActive()) {
                    ingress(root()).splices.add(this);   // on the socket's loop: a mux stream shares it
                }
                if (early != null) {
                    ByteBuf e = early;
                    early = null;
                    forward(e);
                    hub.afterForward(this);   // the same accounting as a frame read after the link
                }
            });
        }

        /**
         * Writes {@code bytes} to the linked stream, counting them in flight for its connection until the write's
         * promise completes, whichever way it completes: the write is handed to the receiver's event loop, where the
         * mux handler moves the frame into the connection's outbound buffer just before the promise completes.
         */
        private void forward(ByteBuf bytes) {
            AtomicLong inFlight = inFlightCounter(peer.root());
            long n = bytes.readableBytes();
            inFlight.addAndGet(n);
            peer.channel.writeAndFlush(bytes).addListener(f -> inFlight.addAndGet(-n));
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf in = (ByteBuf) msg;
            if (peer != null) {
                forward(in);
                hub.afterForward(this);
                return;
            }
            if (early == null) {
                early = ctx.alloc().buffer();
            }
            if (early.readableBytes() + in.readableBytes() > MAX_EARLY_BYTES) {
                in.release();
                ctx.close();
                return;
            }
            early.writeBytes(in);
            in.release();
        }

        @Override
        public void handlerRemoved(ChannelHandlerContext ctx) {
            if (early != null) {
                early.release();
                early = null;
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            handlerRemoved(ctx);
            Ingress in = root().attr(INGRESS).get();
            if (in != null) {
                in.splices.remove(this);
            }
            ctx.fireChannelInactive();
        }
    }
}
