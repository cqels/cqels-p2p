package org.cqels.p2p.liveview;

import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.cqels.p2p.Writability;
import org.cqels.p2p.liveview.LvFrame.LvProtocolException;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * One provider-side {@code /cqels/lv/1.0} stream. Event-loop confined: every field is touched only on
 * {@code ctx.executor()}; other threads reach it through {@link #enqueue}, which hops onto the loop. After
 * ACCEPT it interleaves SNAP frames with live frames (rev &gt; snapshotUpperRev) and then sends SNAP-END;
 * FRONTIER heartbeats follow the snapshot.
 *
 * <p><b>Bounds.</b> Record frames (SNAP/INS/REP/WDR) consume ACK credit (frames, not revisions);
 * at zero credit nothing more is sent but non-record frames already at the head of the live queue. Zero credit
 * for {@code slowConsumerMs}, or more than {@code sendQueueFrames} live frames (or {@code sendQueueBytes} of their
 * bodies) queued, ends the session with {@code GAP overflow} — counted, never a silent drop (mplex has no flow
 * control of its own, R3). Nothing is drained while the stream or the connection carrying it is not writable
 * (outbound buffer above the high-water mark), so credit alone never piles frames into the transport — they stay
 * in the bounded live queue. A libp2p mux stream hands every write straight to the connection's mux handler
 * ({@code MuxChannel.doWrite} → {@code onChildWrite}), so its own {@code isWritable()} stays true; the
 * connection's socket carries the real backpressure: {@code channel().parent()}, or further up through each mux
 * level when the connection is itself relayed ({@link #writable(Channel)}). Its writability events do not
 * reach this pipeline, so a blocked drain re-checks every {@value #WRITABILITY_RECHECK_MS} ms. Frames pending
 * while blocked — at zero credit or not writable — for {@code slowConsumerMs} end the session with
 * {@code GAP overflow}.
 */
final class ExporterSession extends ChannelInboundHandlerAdapter {

    private static final Logger logger = LoggerFactory.getLogger(ExporterSession.class);
    static final long WRITABILITY_RECHECK_MS = 20;

    private final Stream stream;
    private final LiveViewExporter exporter;
    private final LiveViewLimits limits;
    private final ArrayDeque<LvFrame> snapshot = new ArrayDeque<>();
    private final ArrayDeque<LvFrame> live = new ArrayDeque<>();
    private final CompletableFuture<Void> closed = new CompletableFuture<>();
    private final ByteBuf cumulation = Unpooled.buffer();

    private ChannelHandlerContext ctx;
    private LiveViewExporter.Scope scope;
    private boolean subscribed;
    private boolean snapshotting;
    private long snapshotUpperRev;
    private long snapshotTmax;
    private int snapshotCount;
    private boolean takeSnapNext = true;
    private ScheduledFuture<?> handshakeTimer;
    private ScheduledFuture<?> heartbeat;
    private ScheduledFuture<?> slowTimer;
    private ScheduledFuture<?> writableRecheck;
    private long credit;
    private long window;
    /** The newest revision the consumer has whole: the ACCEPT's upper revision, then each live record sent. */
    private long lastLiveRev;
    /** The newest revision handed to this session: the ACCEPT's upper revision, then each live record queued. */
    private long newestRev;
    private final AtomicInteger queued = new AtomicInteger();
    private final AtomicLong queuedBytes = new AtomicLong();
    /** Body bytes of each frame in {@link #live}, in the same order. */
    private final ArrayDeque<Integer> liveBytes = new ArrayDeque<>();
    private volatile boolean overflowed;

    /** @param exporter {@code null} on a node that exports nothing: every SUBSCRIBE is refused */
    ExporterSession(Stream stream, LiveViewExporter exporter, LiveViewLimits limits) {
        this.stream = stream;
        this.exporter = exporter;
        this.limits = limits;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        this.ctx = ctx;
        handshakeTimer = ctx.executor().schedule(() -> close("handshake-timeout"),
                limits.handshakeTimeoutMs(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf in = (ByteBuf) msg;
        try {
            if (closed.isDone()) {
                return;
            }
            cumulation.writeBytes(in);
        } finally {
            in.release();
        }
        try {
            byte[] frame;
            while (!closed.isDone() && (frame = LvFrame.nextFrame(cumulation, limits)) != null) {
                onFrame(LvFrame.decode(frame, limits));
            }
        } catch (LvProtocolException e) {
            protocolError(e.reason, e);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        protocolError("malformed", cause);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        ended();
        ctx.fireChannelInactive();
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        if (ctx.channel().isWritable()) {
            drain();
        }
        ctx.fireChannelWritabilityChanged();
    }

    private void onFrame(LvFrame f) throws LvProtocolException {
        switch (f.type) {
            case SUBSCRIBE -> {
                if (subscribed) {
                    throw new LvProtocolException("malformed", "second SUBSCRIBE on one stream");
                }
                subscribed = true;   // the setup deadline runs on until the admission verdict (reply)
                window = Math.min(limits.creditWindow(), f.getLong("credit"));
                credit = window;
                if (window <= 0) {
                    throw new LvProtocolException("malformed", "SUBSCRIBE credit must be positive");
                }
                if (exporter == null) {
                    reply(f, LiveViewExporter.Admission.DENIED);
                } else {
                    LvFrame full = exporter.admit(this, f, admitted -> ctx.executor().execute(() -> {
                        try {
                            reply(f, admitted);
                        } catch (LvProtocolException e) {
                            protocolError(e.reason, e);
                        }
                    }));
                    if (full != null) {
                        refuse(full);   // no admission slot: refused before any check is queued
                    }
                }
            }
            case ACK -> {
                long n = f.getLong("n");
                if (!subscribed || n <= 0 || n > window - credit) {   // credit stays in [0, window]
                    throw new LvProtocolException("malformed", "ACK beyond the credit window");
                }
                credit += n;
                if (slowTimer != null) {
                    slowTimer.cancel(false);
                    slowTimer = null;
                }
                drain();
            }
            case CLOSE -> close(null);
            default -> throw new LvProtocolException("malformed", f.type.wire() + " from a subscriber");
        }
    }

    /** The credit window granted (min of the provider's and the SUBSCRIBE's), echoed in ACCEPT. */
    long window() {
        return window;
    }

    PeerId peer() {
        return stream.remotePeerId();
    }

    /** Back on this loop with the policy verdict: ACCEPT (snapshot or resume) or REJECT, then start streaming. */
    private void reply(LvFrame sub, LiveViewExporter.Admission admitted) throws LvProtocolException {
        if (closed.isDone()) {
            return;
        }
        handshakeTimer.cancel(false);
        LvFrame reply = exporter == null ? LvFrame.of(Type.REJECT, "reason", "unknown-stream")
                : exporter.subscribe(this, sub, stream.remotePeerId(), admitted);
        if (reply.type == Type.REJECT) {
            refuse(reply);
            return;
        }
        lastLiveRev = Math.max(lastLiveRev, reply.getLong("snapshotUpperRev"));   // resumeRev on a resume
        newestRev = Math.max(newestRev, lastLiveRev);
        write(reply);
        if (!snapshotting && !closed.isDone()) {   // a failed write may already have closed it
            startHeartbeat();
        }
        drain();
    }

    private void refuse(LvFrame reject) {
        handshakeTimer.cancel(false);
        ctx.writeAndFlush(Unpooled.wrappedBuffer(reject.encode())).addListener(ChannelFutureListener.CLOSE);
        ended();
    }

    /** Called by the exporter (under its lock, on this loop) when it accepts a SUBSCRIBE into {@code s}. */
    void accepted(LiveViewExporter.Scope s) {
        scope = s;
    }

    /** Called by the exporter (under its lock, on this loop) when it accepts a fresh SUBSCRIBE. */
    void beginSnapshot(List<LvFrame> frames, long upperRev, long tmax) {
        snapshot.addAll(frames);
        snapshotting = true;
        snapshotUpperRev = upperRev;
        snapshotTmax = tmax;
    }

    /**
     * Thread-safe: queue a live frame for this subscriber, preserving the caller's (revision) order.
     *
     * @param bytes the frame's body bytes as framed (0 for a bodiless frame)
     */
    void enqueue(LvFrame frame, int bytes) {
        if (overflowed) {
            return;
        }
        if (queued.incrementAndGet() > limits.sendQueueFrames()
                || queuedBytes.addAndGet(bytes) > limits.sendQueueBytes()) {
            overflowed = true;
            long lost = frame.type.isRecord() ? Long.parseLong(frame.fields.get("rev")) : 0;
            onLoop(() -> overflow("send-queue", lost));
            return;
        }
        onLoop(() -> {
            if (!closed.isDone()) {
                if (frame.type.isRecord()) {
                    newestRev = Math.max(newestRev, Long.parseLong(frame.fields.get("rev")));
                }
                live.addLast(frame);
                liveBytes.addLast(bytes);
                drain();
            }
        });
    }

    /**
     * Hand {@code task} to this session's loop. The caller holds the exporter lock after its write committed, so a
     * loop that is shutting down must not throw into it: the stream closes with the loop, and nothing more is
     * queued for this session.
     */
    private void onLoop(Runnable task) {
        try {
            ctx.executor().execute(task);
        } catch (RejectedExecutionException e) {
            overflowed = true;
            logger.debug("cqels-p2p live-view frame after the event loop stopped", e);
        }
    }

    /**
     * Thread-safe: the policy no longer matches this session's scope. {@code GAP revoked} (the role lost sight
     * of a record it holds: the consumer purges and marks REVOKED) or {@code GAP scope} (it gained sight of a
     * withheld one: the consumer resyncs into a fresh scope) or {@code GAP unavailable} (the policy could not be
     * re-checked: the consumer backs off and retries), then close. Frames queued behind it are not sent.
     */
    void revoke(String reason, long toRev) {
        try {
            ctx.executor().execute(() -> revokeOnLoop(reason, toRev));
        } catch (RejectedExecutionException e) {
            // the loop is shutting down: the stream closes with it, and remove() follows from channelInactive
            logger.debug("cqels-p2p live-view revoke after the event loop stopped", e);
        }
    }

    private void revokeOnLoop(String reason, long toRev) {
        if (closed.isDone()) {
            return;
        }
        exporter.count("scope".equals(reason) ? "rescoped" : reason);
        long fromRev = snapshotting ? 1 : lastLiveRev + 1;   // as overflow(): the first revision the consumer lacks
        write(LvFrame.of(Type.GAP, "fromRev", fromRev, "toRev", Math.max(fromRev, toRev), "reason", reason));
        close(null);
    }

    /**
     * End the session with an explicit hole: the consumer marks DEGRADED and resyncs. The GAP names the revisions
     * this session will not deliver, {@code fromRev <= toRev}: from the first one the consumer lacks (1 while the
     * snapshot, which stands for every revision up to its upper one, is unfinished) to the newest handed to the
     * session, or {@code lostRev}; when none was lost, the next revision, which this closed session cannot send.
     *
     * @param lostRev a record's revision refused by the send queue, 0 if none
     */
    private void overflow(String cause, long lostRev) {
        if (closed.isDone()) {
            return;
        }
        exporter.count("overflow:" + cause);
        long fromRev = snapshotting ? 1 : lastLiveRev + 1;
        long toRev = Math.max(fromRev, Math.max(newestRev, lostRev));
        write(LvFrame.of(Type.GAP, "fromRev", fromRev, "toRev", toRev, "reason", "overflow"));
        close(null);
    }

    private void drain() {
        while (!closed.isDone() && (!snapshot.isEmpty() || !live.isEmpty() || snapshotting)) {
            if (!writable()) {
                stalled();
                if (writableRecheck == null) {
                    writableRecheck = ctx.executor().schedule(() -> {
                        writableRecheck = null;
                        drain();
                    }, WRITABILITY_RECHECK_MS, TimeUnit.MILLISECONDS);
                }
                return;
            }
            if (snapshotting && snapshot.isEmpty()) {
                write(LvFrame.of(Type.SNAP_END, "count", snapshotCount, "snapshotUpperRev", snapshotUpperRev,
                        "tmax", snapshotTmax));
                snapshotting = false;
                if (!closed.isDone()) {   // a failed write may already have closed it
                    startHeartbeat();
                }
                continue;
            }
            if (credit == 0) {
                if (!live.isEmpty() && !live.peekFirst().type.isRecord()) {
                    writeLive();
                    continue;
                }
                stalled();
                return;
            }
            boolean snap = !snapshot.isEmpty() && (live.isEmpty() || takeSnapNext);
            takeSnapNext = !snap;
            if (snap) {
                snapshotCount++;
                credit--;
                write(snapshot.pollFirst());
            } else {
                writeLive();
            }
        }
        if (slowTimer != null) {   // nothing left pending: not stalled
            slowTimer.cancel(false);
            slowTimer = null;
        }
    }

    /** Stream and connection both writable (a mux stream's own flag never drops; see the class comment). */
    private boolean writable() {
        return writable(ctx.channel());
    }

    /** {@link Writability#writable(Channel)}, which the peer-query responder shares. */
    static boolean writable(Channel ch) {
        return Writability.writable(ch);
    }

    /** Frames are pending but cannot go (zero credit or not writable): end with GAP overflow if it lasts. */
    private void stalled() {
        if (slowTimer == null) {
            slowTimer = ctx.executor().schedule(() -> overflow("slow-consumer", 0),
                    limits.slowConsumerMs(), TimeUnit.MILLISECONDS);
        }
    }

    private void writeLive() {
        LvFrame f = live.pollFirst();
        queued.decrementAndGet();
        queuedBytes.addAndGet(-liveBytes.pollFirst());
        if (f.type.isRecord()) {
            credit--;
            lastLiveRev = Long.parseLong(f.fields.get("rev"));
        }
        write(f);
    }

    private void write(LvFrame f) {
        byte[] bytes;
        try {
            bytes = f.encode();
        } catch (IllegalArgumentException e) {
            // a locally built header that is not framable: end this stream rather than leave it half set up
            logger.warn("cqels-p2p live-view {} cannot be framed — closing the subscriber stream", f.type.wire(), e);
            if (exporter != null) {
                exporter.count("unencodable");
            }
            close(null);
            return;
        }
        ctx.write(Unpooled.wrappedBuffer(bytes));
        ctx.flush();
    }

    private void startHeartbeat() {
        heartbeat = ctx.executor().scheduleAtFixedRate(() -> exporter.heartbeat(this, scope),
                limits.heartbeatMs(), limits.heartbeatMs(), TimeUnit.MILLISECONDS);
    }

    private void protocolError(String reason, Throwable cause) {
        logger.debug("cqels-p2p live-view subscriber stream refused: {}", reason, cause);
        if (exporter != null) {
            exporter.count("closed:" + reason);
        }
        close(reason);
    }

    /** Send {@code CLOSE reason} (unless {@code null}) and close the stream. */
    private void close(String reason) {
        if (closed.isDone()) {
            return;
        }
        if (reason != null) {
            ctx.writeAndFlush(Unpooled.wrappedBuffer(LvFrame.of(Type.CLOSE, "reason", reason).encode()))
                    .addListener(ChannelFutureListener.CLOSE);
        } else {
            ctx.close();
        }
        ended();
    }

    private void ended() {
        if (closed.isDone()) {
            return;
        }
        if (handshakeTimer != null) {
            handshakeTimer.cancel(false);
        }
        if (heartbeat != null) {
            heartbeat.cancel(false);
        }
        if (slowTimer != null) {
            slowTimer.cancel(false);
        }
        if (writableRecheck != null) {
            writableRecheck.cancel(false);
        }
        snapshot.clear();
        live.clear();
        liveBytes.clear();
        cumulation.release();
        if (exporter != null) {
            exporter.remove(this);
        }
        closed.complete(null);
    }

    /** Thread-safe: {@code CLOSE shutdown}; completes once this session has ended. */
    CompletableFuture<Void> shutdown() {
        try {
            ctx.executor().execute(() -> close("shutdown"));
        } catch (RejectedExecutionException e) {
            return CompletableFuture.completedFuture(null);   // the loop is gone: the stream closed with it
        }
        return closed;
    }
}
