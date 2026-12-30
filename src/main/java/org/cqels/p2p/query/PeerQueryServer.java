package org.cqels.p2p.query;

import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.cqels.p2p.Writability;
import org.cqels.plugin.spi.StatementVisibility;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.repository.Repository;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * The responder of {@code /cqels/query/1.0}. The principal is the stream's Noise-authenticated remote PeerID, never
 * anything in the request. In order: a peer not on the allow-list is answered {@code X unauthorised} when its stream
 * opens, before any request byte is read (later bytes are dropped unread); a request not complete within the request
 * timeout closes the stream; a peer over its rate or concurrency, or every worker busy, is answered {@code busy};
 * then, on the worker, an active policy is {@code policy-active} (a policy that cannot be read, {@code unavailable}),
 * and the {@link PeerQueryEvaluator} answers the rest.
 *
 * <p>Evaluation runs on {@code maxConcurrent} worker threads with no queue, never on an event loop. A slot (the
 * worker, the peer's count) is released only when its evaluation returns, never at the deadline: at the deadline the
 * timer sends {@code X timeout}, the event loop drops every later write, and on a {@code MemoryStore} the timer
 * closes the query result (elsewhere the worker stops at the next row: {@link PeerQueryEvaluator}); the asker's reset
 * does the same without the frame. Body chunks go one at a time: the worker waits until the stream and
 * the connections carrying it are writable ({@link Writability}), then on that chunk's write, before the next.
 */
public final class PeerQueryServer implements AutoCloseable {

    /** How long a stream stays open after its last frame for the asker to read it and close. */
    static final long RESPONDER_LINGER_MS = 10_000;
    private static final long MINUTE_NANOS = TimeUnit.MINUTES.toNanos(1);

    private final Set<PeerId> allow;
    private final PeerQueryEvaluator evaluator;
    private final QueryLimits limits;
    private final BooleanSupplier policyActive;
    private final StatementVisibility visibility;
    private final long requestTimeoutMs;
    private final ThreadPoolExecutor workers;
    private final ScheduledExecutorService timer;
    private final Map<PeerId, Integer> perPeer = new HashMap<>();
    private final Map<PeerId, long[]> rate = new HashMap<>();   // peer -> {window start nanos, count}
    private final AtomicInteger active = new AtomicInteger();
    private final AtomicLong served = new AtomicLong();
    private final AtomicLong requestTimeouts = new AtomicLong();
    private final Map<String, AtomicLong> refused = new ConcurrentHashMap<>();

    /**
     * @param allow            the PeerIDs that may ask
     * @param graphs           the graphs they may read
     * @param policyActive     whether a policy is in force; ORed with {@code visibility}'s enforcement, as the
     *                         live-view exporter does. A throw from either is {@code unavailable}
     * @param visibility       the host's governance seam, or {@code null}
     * @param requestTimeoutMs how long a stream may take to deliver its whole request
     */
    public PeerQueryServer(Set<PeerId> allow, Repository repository, List<IRI> graphs, QueryLimits limits,
                           BooleanSupplier policyActive, StatementVisibility visibility, long requestTimeoutMs) {
        this.allow = Set.copyOf(allow);
        this.limits = limits;
        this.policyActive = policyActive;
        this.visibility = visibility;
        this.requestTimeoutMs = requestTimeoutMs;
        AtomicInteger n = new AtomicInteger();
        this.workers = new ThreadPoolExecutor(limits.maxConcurrent(), limits.maxConcurrent(), 60, TimeUnit.SECONDS,
                new SynchronousQueue<>(), r -> {
                    Thread t = new Thread(r, "cqels-p2p-query-" + n.incrementAndGet());
                    t.setDaemon(true);
                    return t;
                }, new ThreadPoolExecutor.AbortPolicy());
        this.timer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "cqels-p2p-query-timer");
            t.setDaemon(true);
            return t;
        });
        this.evaluator = new PeerQueryEvaluator(repository, graphs, timer);
    }

    /** The handler for one inbound stream. */
    ChannelHandler handler(Stream stream) {
        return new Responder(stream);
    }

    /** Queries being evaluated now. */
    public int active() {
        return active.get();
    }

    /** Responses that ended with {@code END}. */
    public long served() {
        return served.get();
    }

    /** Streams closed because their request was not complete within the request timeout. */
    public long requestTimeouts() {
        return requestTimeouts.get();
    }

    /** Responses that ended with {@code X}, by code. */
    public Map<String, Long> refused() {
        Map<String, Long> m = new TreeMap<>();
        refused.forEach((k, v) -> m.put(k, v.get()));
        return m;
    }

    /** Stops the workers and the timer; a running evaluation is interrupted and answered {@code unavailable}. */
    @Override
    public void close() throws InterruptedException {
        // stopping() must stay before both shutdownNow() calls: its volatile write happens-before the
        // interrupt, so a worker this close interrupts always sees it and answers "the node is stopping"
        evaluator.stopping();
        timer.shutdownNow();
        workers.shutdownNow();
        if (!workers.awaitTermination(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("cqels-p2p query workers did not stop within 10 s");
        }
    }

    /** A slot for {@code peer}, or {@code false} when it is over its rate or its concurrency. */
    private synchronized boolean admit(PeerId peer) {
        long now = System.nanoTime();
        long[] w = rate.computeIfAbsent(peer, p -> new long[] {now, 0});
        if (now - w[0] >= MINUTE_NANOS) {
            w[0] = now;
            w[1] = 0;
        }
        int running = perPeer.getOrDefault(peer, 0);
        if (w[1] >= limits.perPeerPerMinute() || running >= limits.maxConcurrentPerPeer()) {
            return false;
        }
        w[1]++;
        perPeer.put(peer, running + 1);
        return true;
    }

    private synchronized void refund(PeerId peer) {
        long[] w = rate.get(peer);
        if (w != null && w[1] > 0) {
            w[1]--;
        }
    }

    private synchronized void release(PeerId peer) {
        perPeer.merge(peer, -1, Integer::sum);
        perPeer.remove(peer, 0);
    }

    private final class Responder extends ChannelInboundHandlerAdapter {
        private final PeerId peer;
        private final ByteBuf cumulation = Unpooled.buffer();
        private ChannelHandlerContext ctx;
        private ScheduledFuture<?> requestTimer;
        private boolean reading = true;     // event loop only: still reading the request
        /** Set on the event loop with the last frame or at close; every write after it is dropped. */
        private volatile boolean ended;
        private volatile CompletableFuture<Void> pending;
        private volatile PeerQueryEvaluator.Evaluation evaluation;
        private long deadlineNanos;

        Responder(Stream stream) {
            this.peer = stream.remotePeerId();
        }

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            this.ctx = ctx;
            if (!allow.contains(peer)) {
                reading = false;
                cumulation.release();
                // deferred: while the negotiation handler is still in the pipeline it would length-prefix the write
                ctx.executor().execute(() -> terminal(QueryFrame.ERROR, "ERR unauthorised peer not allowed", "unauthorised"));
                return;
            }
            requestTimer = ctx.executor().schedule(() -> {
                if (reading) {
                    requestTimeouts.incrementAndGet();
                    reading = false;
                    cumulation.release();
                    ctx.close();
                }
            }, requestTimeoutMs, TimeUnit.MILLISECONDS);
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf in = (ByteBuf) msg;
            try {
                if (!reading) {
                    return;   // after the request, or refused: dropped unread
                }
                cumulation.writeBytes(in);
            } finally {
                in.release();
            }
            PeerQueryRequest request;
            try {
                QueryFrame f = QueryFrame.next(cumulation, 1 + PeerQueryRequest.MAX_HEADER_BYTES + limits.maxTextBytes());
                if (f == null) {
                    return;
                }
                stopReading();
                if (f.type() != QueryFrame.REQUEST) {
                    throw new PeerQueryException("invalid", "the first frame is not a request");
                }
                request = PeerQueryRequest.decode(f.payload(), limits.maxTextBytes());
            } catch (PeerQueryException e) {
                stopReading();
                refuse(e.code(), e.reason());
                return;
            }
            if (!admit(peer)) {
                refuse("busy", "over this peer's rate or concurrency");
                return;
            }
            long deadlineMs = Math.min(request.deadlineMs(), limits.maxDeadlineMs());
            deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(deadlineMs);
            PeerQueryEvaluator.Evaluation e = evaluator.evaluation(request, deadlineMs,
                    Math.min(request.maxBytes(), limits.maxResponseBytes()), new Output());
            evaluation = e;
            try {
                workers.execute(() -> {
                    active.incrementAndGet();
                    try {
                        evaluate(e);
                    } finally {
                        active.decrementAndGet();
                        release(peer);
                    }
                });
            } catch (RejectedExecutionException rejected) {
                release(peer);
                refund(peer);   // refused for want of a worker, not served: it does not count against the peer's rate
                if (workers.isShutdown()) {   // closed before the host: a retry here would find the same
                    refuse("unavailable", "the node is stopping");
                } else {
                    refuse("busy", "every query worker is busy");
                }
            }
        }

        private void evaluate(PeerQueryEvaluator.Evaluation e) {
            boolean policy;
            try {
                StatementVisibility view = visibility == null ? null : visibility.snapshot();
                policy = policyActive.getAsBoolean() || (view != null && view.enforcementActive());
            } catch (RuntimeException failure) {
                onLoop(() -> terminal(QueryFrame.ERROR, "ERR unavailable the access policy could not be read",
                        "unavailable"));
                return;
            }
            if (policy) {
                onLoop(() -> terminal(QueryFrame.ERROR, "ERR policy-active an access policy is in force",
                        "policy-active"));
                return;
            }
            e.run();
        }

        /** A stopped event loop refuses the hop; the stream has gone with it, so there is nothing left to send. */
        private void onLoop(Runnable r) {
            try {
                ctx.executor().execute(r);
            } catch (RejectedExecutionException stopped) {
                // the host is stopping
            }
        }

        private void stopReading() {
            if (reading) {
                reading = false;
                cumulation.release();
                if (requestTimer != null) {
                    requestTimer.cancel(false);
                }
            }
        }

        private void refuse(String code, String reason) {
            terminal(QueryFrame.ERROR, "ERR " + code + " " + reason, code);
        }

        /** On the event loop: the last frame ({@code E}, or {@code X} counted under {@code code}), then linger. */
        private void terminal(byte type, String payload, String code) {
            if (ended) {
                return;
            }
            ended = true;
            CompletableFuture<Void> p = pending;
            if (p != null) {
                p.completeExceptionally(new IOException("response ended"));
            }
            if (code == null) {
                served.incrementAndGet();
            } else {
                refused.computeIfAbsent(code, k -> new AtomicLong()).incrementAndGet();
            }
            // closed once the write has completed, not before (a close issued at once can reset the stream ahead of the
            // data; a half-close is not seen by the asker, so the stream would stay open); the timer is the bound if the
            // write never completes. This relies on mplex, the host's only muxer (P2pService): its write completes at
            // hand-off and its close is a RESET queued behind the frame on the same connection. Under yamux, whose
            // close discards the unsent send buffer, a close here could drop the last frames; revisit if yamux is added
            ctx.writeAndFlush(QueryFrame.encode(type, payload)).addListener(f -> ctx.close());
            ScheduledFuture<?> linger = ctx.executor().schedule(() -> {
                ctx.close();
            }, RESPONDER_LINGER_MS, TimeUnit.MILLISECONDS);
            ctx.channel().closeFuture().addListener(f -> linger.cancel(false));   // no task left behind a closed stream
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            ctx.close();
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            stopReading();
            ended = true;
            CompletableFuture<Void> p = pending;
            if (p != null) {
                p.completeExceptionally(new IOException("stream closed"));
            }
            PeerQueryEvaluator.Evaluation e = evaluation;
            if (e != null) {
                e.cancel();   // the asker reset or closed: stop, close the result; the slot frees when it returns
            }
            ctx.fireChannelInactive();
        }

        /** The worker's side of the stream. */
        private final class Output implements PeerQueryEvaluator.Output {
            @Override
            public void header(String kind) throws IOException {
                send(QueryFrame.encode(QueryFrame.HEADER, "OK " + kind));
            }

            @Override
            public void body(byte[] bytes, int offset, int length) throws IOException {
                ByteBuf frame = QueryFrame.encode(QueryFrame.BODY, bytes, offset, length);
                long bound = deadlineNanos + TimeUnit.SECONDS.toNanos(1);
                try {
                    while (!Writability.writable(ctx.channel())) {
                        if (ended || System.nanoTime() > bound) {
                            throw new IOException("response ended while the stream was not writable");
                        }
                        Thread.sleep(2);
                    }
                    ByteBuf owned = frame;
                    frame = null;   // send() owns it now, and releases it if it is not written
                    CompletableFuture<Void> written = send(owned);
                    written.get(Math.max(1, bound - System.nanoTime()), TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("interrupted", e);
                } catch (ExecutionException | TimeoutException e) {
                    throw new IOException("chunk not written", e);
                } finally {
                    if (frame != null) {
                        frame.release();
                    }
                }
            }

            private CompletableFuture<Void> send(ByteBuf frame) throws IOException {
                if (ended) {
                    frame.release();
                    throw new IOException("response ended");
                }
                CompletableFuture<Void> written = new CompletableFuture<>();
                pending = written;
                try {
                    ctx.executor().execute(() -> {
                        if (ended) {
                            frame.release();
                            written.completeExceptionally(new IOException("response ended"));
                            return;
                        }
                        ctx.writeAndFlush(frame).addListener(f -> {
                            if (f.isSuccess()) {
                                written.complete(null);
                            } else {
                                written.completeExceptionally(f.cause());
                            }
                        });
                    });
                } catch (RejectedExecutionException stopped) {   // the loop has stopped: the frame is ours to free
                    frame.release();
                    throw new IOException("the node is stopping", stopped);
                }
                return written;
            }

            @Override
            public void end(long rows, long bytes) {
                onLoop(() -> terminal(QueryFrame.END, "END " + rows + " " + bytes, null));
            }

            @Override
            public void error(String code, String reason) {
                onLoop(() -> terminal(QueryFrame.ERROR, "ERR " + code + " " + reason, code));
            }

        }
    }
}
