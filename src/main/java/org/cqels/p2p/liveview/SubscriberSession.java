package org.cqels.p2p.liveview;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.concurrent.EventExecutor;
import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.Cursor;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LvFrame.LvProtocolException;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * One consumer-side subscription attempt: handshake → snapshot built ASIDE while live frames
 * are buffered (bounded) → atomic {@link LiveView#install} swap → buffered frames applied in order → LIVE,
 * enforcing {@code expectedRev} so a hole is a GAP (DEGRADED → RESYNC), never a silent skip. A cancelled
 * attempt discards its side build; the view keeps its previous state. The handshake and every snapshot frame
 * re-arm a {@code handshakeTimeoutMs} timer, so a provider that stalls mid-setup is dropped and retried.
 * Event-loop confined.
 */
final class SubscriberSession extends ChannelInboundHandlerAdapter {

    private static final Logger logger = LoggerFactory.getLogger(SubscriberSession.class);

    /** What the subscriber does once this stream ends. */
    enum Next { BACKOFF, NOW, STOP }

    private enum Phase { UNBOUND, HANDSHAKE, SNAPSHOT, LIVE, ENDED }

    private final LiveViewLimits limits;
    private final CompletableFuture<Void> ended = new CompletableFuture<>();
    private final Map<String, LiveView.Record> aside = new LinkedHashMap<>();
    private final List<LvFrame> buffer = new ArrayList<>();
    private final ByteBuf cumulation = Unpooled.buffer();

    private ChannelHandlerContext ctx;
    private LiveViewSubscriber owner;
    private LiveViewSubscriber.Target target;
    private LiveView view;
    private SourceRef src;
    private String skolemNs;
    private Phase phase = Phase.UNBOUND;
    private Next next = Next.BACKOFF;
    private String gen;
    private String scope;
    private long upperRev;
    private long expectedRev;
    private long snapFrames;
    private long asideBytes;
    private long bufferBytes;
    private long unacked;
    private long window;
    private ScheduledFuture<?> handshakeTimer;

    SubscriberSession(LiveViewLimits limits) {
        this.limits = limits;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        this.ctx = ctx;
    }

    /** Thread-safe: attach this stream to its subscription and send SUBSCRIBE (resuming from the cursor). */
    void bind(LiveViewSubscriber owner, LiveViewSubscriber.Target target, LiveView view) {
        ctx.executor().execute(() -> {
            this.owner = owner;
            this.target = target;
            this.view = view;
            this.src = target.src();
            this.skolemNs = LvFrame.skolemNamespace(src);
            if (ended.isDone()) {
                owner.ended(target, this, Next.BACKOFF);   // the stream died before it was bound
                return;
            }
            phase = Phase.HANDSHAKE;
            view.connection(src, Connection.AUTHORISING);
            if (!write(subscribe(src, view.cursor(src), limits))) {
                return;   // ended for good: never left AUTHORISING without a deadline
            }
            armTimer("handshake-timeout");
        });
    }

    private static LvFrame subscribe(SourceRef src, Cursor c, LiveViewLimits limits) {
        List<Object> kv = new ArrayList<>(List.of("source", src.source(), "stream", src.stream(), "filter", "ALL",
                "maxRecords", Math.min(limits.maxSnapshotRecords(), limits.maxViewRecords()),
                "maxBytes", limits.maxSnapshotBytes(), "credit", limits.creditWindow()));
        if (c != null) {
            kv.addAll(List.of("resumeGen", c.gen(), "resumeRev", c.rev(), "resumeScope", c.scopeHash()));
        }
        return LvFrame.of(Type.SUBSCRIBE, kv.toArray());
    }

    /**
     * Whether a SUBSCRIBE for {@code src} encodes — printable-ASCII tokens within the header cap — even resuming
     * from the longest cursor an honest provider issues (an advert's 128-character generation, a 16-hex scope).
     */
    static boolean subscribable(SourceRef src, LiveViewLimits limits) {
        try {
            LvFrame.requireFramable(src);   // what LiveViewSubscriber.subscribe refuses, so discovery never throws
            subscribe(src, new Cursor("g".repeat(128), Long.MIN_VALUE, "0".repeat(16)), limits).encode();
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /** (Re-)arm the setup deadline: handshake, then each snapshot frame; it ends with DISCONNECTED + retry. */
    private void armTimer(String reason) {
        if (handshakeTimer != null) {
            handshakeTimer.cancel(false);
        }
        handshakeTimer = ctx.executor().schedule(() -> close(reason), limits.handshakeTimeoutMs(),
                TimeUnit.MILLISECONDS);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ByteBuf in = (ByteBuf) msg;
        try {
            if (ended.isDone()) {
                return;
            }
            cumulation.writeBytes(in);
        } finally {
            in.release();
        }
        try {
            byte[] frame;
            while (!ended.isDone() && phase != Phase.UNBOUND
                    && (frame = LvFrame.nextFrame(cumulation, limits)) != null) {
                onFrame(LvFrame.decode(frame, limits), bodyBytes(frame));
            }
        } catch (LvProtocolException e) {
            protocolError(e.reason, e);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        if (phase == Phase.UNBOUND) {
            ctx.close();
            return;
        }
        protocolError("malformed", cause);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        end();
        ctx.fireChannelInactive();
    }

    /** For tests: the event loop this session's frames and shutdown run on. */
    EventExecutor executor() {
        return ctx.executor();
    }

    /** Body bytes of a frame (after its header line): what the provider counts against maxSnapshotBytes. */
    private static int bodyBytes(byte[] frame) {
        for (int i = 0; i < frame.length; i++) {
            if (frame[i] == '\n') {
                return frame.length - i - 1;
            }
        }
        return 0;
    }

    private void onFrame(LvFrame f, int bodyBytes) throws LvProtocolException {
        if (f.type.isRecord() && ++unacked >= Math.max(1, window / 2)) {
            write(LvFrame.of(Type.ACK, "n", unacked));   // credit counts record frames on receipt
            unacked = 0;
        }
        if (f.type == Type.CLOSE) {
            ctx.close();   // provider shutdown/refusal: reconnect with backoff, resuming from the cursor
            return;
        }
        if (f.type == Type.GAP && "unavailable".equals(f.fields.get("reason"))) {
            next = Next.BACKOFF;   // the provider could not re-check: an error, not a verdict; keep view and cursor
            close("unavailable");
            return;
        }
        if (f.type == Type.GAP && "revoked".equals(f.fields.get("reason"))) {
            view.revoke(src, target.peer());   // REVOKED and purged; reconnecting asks again
            next = Next.BACKOFF;
            close("revoked");
            return;
        }
        if (f.type == Type.GAP) {
            gap(f.fields.getOrDefault("reason", "gap"));
            return;
        }
        switch (phase) {
            case HANDSHAKE -> handshake(f);
            case SNAPSHOT -> snapshot(f, bodyBytes);
            case LIVE -> live(f);
            default -> throw new IllegalStateException(phase.name());
        }
    }

    private void handshake(LvFrame f) throws LvProtocolException {
        handshakeTimer.cancel(false);
        if (f.type == Type.REJECT) {
            String reason = f.get("reason");
            view.count(src, LiveView.REJECTS);
            switch (reason) {
                case "history-unavailable" -> {
                    view.clearCursor(src);
                    view.count(src, LiveView.RESYNCS);
                    view.connection(src, Connection.RESYNC);
                    next = Next.NOW;
                }
                case "unauthorised" -> {
                    view.revoke(src, target.peer());
                    view.connection(src, Connection.CLOSED);
                    next = Next.STOP;
                }
                case "limit", "unavailable" -> next = Next.BACKOFF;   // retryable: no REVOKED, records kept
                default -> {
                    view.connection(src, Connection.CLOSED);
                    next = Next.STOP;
                }
            }
            ctx.close();
            return;
        }
        if (f.type != Type.ACCEPT || !src.source().equals(f.get("source"))) {
            throw new LvProtocolException("malformed", "expected ACCEPT/REJECT for " + src.source());
        }
        gen = f.get("gen");
        scope = f.get("scopeHash");
        window = f.getLong("credit");
        if (window <= 0 || window > limits.creditWindow()) {
            throw new LvProtocolException("malformed", "ACCEPT credit outside the requested window");
        }
        view.creditWindow(src, window);
        upperRev = f.getLong("snapshotUpperRev");
        Cursor old = view.cursor(src);
        String oldGen = view.gen(src);
        if ("resume".equals(f.get("mode"))) {
            if (old == null || !old.gen().equals(gen) || old.rev() != upperRev) {
                throw new LvProtocolException("malformed", "resume ACCEPT does not match the cursor");
            }
            view.count(src, LiveView.RESUMES);
            goLive();
            return;
        }
        if (oldGen != null && !oldGen.equals(gen)) {
            view.coverage(src, Coverage.GEN_CHANGED);
        }
        phase = Phase.SNAPSHOT;
        view.connection(src, Connection.SNAPSHOTTING);
        armTimer("snapshot-timeout");
    }

    private void snapshot(LvFrame f, int bodyBytes) throws LvProtocolException {
        armTimer("snapshot-timeout");
        switch (f.type) {
            case SNAP -> {
                long rev = f.getLong("rev");
                if (rev > upperRev) {
                    throw new LvProtocolException("malformed", "SNAP rev above snapshotUpperRev");
                }
                LvFrame.checkSkolems(f.body, skolemNs, gen, scope, rev);
                String obs = f.get("obs");
                snapFrames++;
                asideBytes += bodyBytes;
                if (aside.put(obs, new LiveView.Record(new LiveView.RecordKey(src, gen, obs), rev, f.getLong("t"),
                        f.body, false)) != null) {
                    throw new LvProtocolException("malformed", "SNAP repeats an obs");
                }
                if (aside.size() > Math.min(limits.maxSnapshotRecords(), limits.maxViewRecords())
                        || asideBytes > limits.maxSnapshotBytes()) {
                    throw new LvProtocolException("oversized", "snapshot exceeds the requested bounds");
                }
            }
            case SNAP_END -> {
                handshakeTimer.cancel(false);
                if (f.getLong("count") != snapFrames || f.getLong("snapshotUpperRev") != upperRev) {
                    throw new LvProtocolException("malformed", "SNAP-END does not match the snapshot received");
                }
                if (!view.install(src, gen, scope, upperRev, aside.values(), f.getLong("tmax"))) {
                    close("limit");   // view full: DEGRADED and counted by the view; retry later
                    return;
                }
                aside.clear();
                goLive();
                List<LvFrame> buffered = new ArrayList<>(buffer);
                buffer.clear();
                bufferBytes = 0;
                for (LvFrame b : buffered) {
                    live(b);
                }
            }
            case INS, REP, WDR, FRONTIER -> {
                if (buffer.size() >= limits.liveBufferFrames() || bufferBytes + bodyBytes > limits.liveBufferBytes()) {
                    view.count(src, LiveView.LIVE_BUFFER_OVERFLOWS);
                    view.count(src, LiveView.RESYNCS);
                    view.connection(src, Connection.RESYNC);
                    next = Next.NOW;
                    close("overflow");
                    return;
                }
                buffer.add(f);
                bufferBytes += bodyBytes;
                view.count(src, LiveView.BUFFERED_DURING_SNAPSHOT);
            }
            default -> throw new LvProtocolException("malformed", f.type.wire() + " during a snapshot");
        }
    }

    private void goLive() {
        expectedRev = upperRev + 1;
        phase = Phase.LIVE;
        view.connection(src, Connection.LIVE);
        owner.live(target);
    }

    private void live(LvFrame f) throws LvProtocolException {
        if (phase != Phase.LIVE) {
            return;   // a buffered frame after this attempt was aborted
        }
        switch (f.type) {
            case INS, REP, WDR -> {
                long rev = f.getLong("rev");
                if (rev <= upperRev || rev < expectedRev) {
                    throw new LvProtocolException("malformed", "live rev " + rev + " already covered");
                }
                if (rev > expectedRev) {
                    gap("hole");
                    return;
                }
                LvFrame.checkSkolems(f.body, skolemNs, gen, scope, rev);
                if (view.apply(src, gen, f.type, f.get("obs"), rev, f.getLong("t"), f.body)
                        == LiveView.Outcome.OVERFLOW) {
                    gap("overflow");   // view full: never skip the revision — DEGRADED + RESYNC
                    return;
                }
                expectedRev++;
            }
            case FRONTIER -> {
                if (f.getLong("rev") >= expectedRev) {
                    gap("hole");   // the provider had sent revisions this stream never delivered
                    return;
                }
                view.frontier(src, f.getLong("t"));
            }
            default -> throw new LvProtocolException("malformed", f.type.wire() + " while live");
        }
    }

    /** An explicit or detected hole: DEGRADED, counted, and a fresh snapshot (never a silent skip). */
    private void gap(String reason) {
        view.count(src, LiveView.GAPS);
        view.count(src, LiveView.RESYNCS);
        view.degrade(src);
        view.clearCursor(src);
        next = Next.NOW;
        close("resync-" + reason);
    }

    private void protocolError(String reason, Throwable cause) {
        logger.debug("cqels-p2p live-view provider stream refused: {}", reason, cause);
        view.count(src, LiveView.PROTOCOL_ERRORS);
        next = Next.BACKOFF;
        close(reason);
    }

    /**
     * @return false if {@code f} could not be encoded (a locally built header that is not framable, e.g. a
     *         resume generation echoed from the provider): counted, logged, and the session ends with STOP
     */
    private boolean write(LvFrame f) {
        byte[] bytes;
        try {
            bytes = f.encode();
        } catch (IllegalArgumentException e) {
            logger.warn("cqels-p2p live-view {} for {} cannot be framed — stopping this subscription", f.type.wire(),
                    src, e);
            view.count(src, LiveView.UNENCODABLE);
            view.connection(src, Connection.CLOSED);
            next = Next.STOP;
            ctx.close();
            end();
            return false;
        }
        ctx.writeAndFlush(Unpooled.wrappedBuffer(bytes));
        return true;
    }

    private void close(String reason) {
        if (ended.isDone()) {
            return;
        }
        ctx.writeAndFlush(Unpooled.wrappedBuffer(LvFrame.of(Type.CLOSE, "reason", reason).encode()))
                .addListener(ChannelFutureListener.CLOSE);
        end();
    }

    private void end() {
        if (ended.isDone()) {
            return;
        }
        if (handshakeTimer != null) {
            handshakeTimer.cancel(false);
        }
        phase = Phase.ENDED;
        cumulation.release();
        aside.clear();
        buffer.clear();
        ended.complete(null);
        if (owner != null) {
            if (next == Next.BACKOFF) {
                view.connection(src, Connection.DISCONNECTED);
            }
            owner.ended(target, this, next);
        }
    }

    /** Thread-safe: unsubscribe ({@code CLOSE reason}) for good; completes once the stream has ended. */
    CompletableFuture<Void> shutdown(String reason) {
        return shutdown(reason, null);
    }

    /**
     * As {@link #shutdown(String)}, then {@code coverage} (if not null, and unless the source is REVOKED by then) —
     * set on the event loop after the last frame this session handles, so a FRONTIER or snapshot read between the
     * caller's decision and this task cannot leave the source FRESH, nor can a revocation read meanwhile be lost.
     */
    CompletableFuture<Void> shutdown(String reason, Coverage coverage) {
        ctx.executor().execute(() -> {
            next = Next.STOP;
            if (view != null) {
                view.connection(src, Connection.CLOSED);
                if (coverage != null) {
                    view.coverageUnlessRevoked(src, coverage);
                }
            }
            if (owner == null) {
                ctx.close();
                end();
            } else {
                close(reason);
            }
        });
        return ended;
    }
}
