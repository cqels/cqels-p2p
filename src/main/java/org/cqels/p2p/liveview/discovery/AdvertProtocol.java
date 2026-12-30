package org.cqels.p2p.liveview.discovery;

import io.libp2p.core.Stream;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

/**
 * {@code /cqels/lv/adverts/1.0}: "send me your current adverts", to repair gossip a peer missed. The
 * dialer writes its community as one length-prefixed (4-byte big-endian) UTF-8 frame; the listener answers with
 * one frame holding its current advert for that community — empty if it exports nothing there; the dialer closes. The
 * answer is not gossip-signed: its signer is the stream's Noise-authenticated remote PeerID. Both frames are
 * bounded before anything is buffered, and the listener closes a request not complete within {@code requestTimeoutMs}
 * (counted, {@link #requestTimeouts}). The controller is the answer (dialer) or {@code null} (listener).
 */
public final class AdvertProtocol extends StrictProtocolBinding<CompletableFuture<byte[]>> {

    public static final String PROTOCOL_ID = "/cqels/lv/adverts/1.0";
    /** The {@code p2p_status.liveView.discovery.counters} entry for {@link #requestTimeouts}. */
    public static final String REQUEST_TIMEOUTS = "advertRequestTimeouts";
    static final int MAX_COMMUNITY_BYTES = 64;
    private static final long RESPONDER_LINGER_MS = 10_000;

    private final AtomicLong requestTimeouts;

    /**
     * @param community        the community this node asks for when it dials
     * @param current          this node's current advert bytes for a requested community, or {@code null} for none,
     *                         computed off the event loop: the listener answers once the future completes (closing
     *                         the stream if it fails or takes longer than {@code requestTimeoutMs})
     * @param maxBytes         the advert size cap (an answer above it is refused)
     * @param requestTimeoutMs how long the listener waits for a complete request before closing the stream
     */
    public AdvertProtocol(String community, Function<String, CompletableFuture<byte[]>> current, int maxBytes,
                         long requestTimeoutMs) {
        this(new Handler(community, current, maxBytes, requestTimeoutMs));
    }

    private AdvertProtocol(Handler handler) {
        super(PROTOCOL_ID, handler);
        this.requestTimeouts = handler.timeouts;
    }

    /** Inbound requests closed because they were not complete within the request timeout. */
    public long requestTimeouts() {
        return requestTimeouts.get();
    }

    private static final class Handler extends ProtocolHandler<CompletableFuture<byte[]>> {
        private final String community;
        private final Function<String, CompletableFuture<byte[]>> current;
        private final int maxBytes;
        private final long requestTimeoutMs;
        private final AtomicLong timeouts = new AtomicLong();

        Handler(String community, Function<String, CompletableFuture<byte[]>> current, int maxBytes,
                long requestTimeoutMs) {
            super(Long.MAX_VALUE, Long.MAX_VALUE);
            this.community = community;
            this.current = current;
            this.maxBytes = maxBytes;
            this.requestTimeoutMs = requestTimeoutMs;
        }

        @Override
        protected CompletableFuture<CompletableFuture<byte[]>> onStartInitiator(Stream stream) {
            Reader r = new Reader(maxBytes, null, 0, null);
            r.request = community.getBytes(StandardCharsets.UTF_8);
            stream.pushHandler(r);
            return CompletableFuture.completedFuture(r.frame);
        }

        @Override
        protected CompletableFuture<CompletableFuture<byte[]>> onStartResponder(Stream stream) {
            stream.pushHandler(new Reader(MAX_COMMUNITY_BYTES, current, requestTimeoutMs, timeouts));
            return CompletableFuture.completedFuture(null);
        }
    }

    /** Reads one bounded frame; as the listener, answers it. */
    private static final class Reader extends ChannelInboundHandlerAdapter {
        final CompletableFuture<byte[]> frame = new CompletableFuture<>();
        private final ByteBuf cumulation = Unpooled.buffer();
        private final int max;
        private final Function<String, CompletableFuture<byte[]>> answer;
        private final long timeoutMs;
        private final AtomicLong timeouts;
        private byte[] request;
        private ScheduledFuture<?> timer;

        Reader(int max, Function<String, CompletableFuture<byte[]>> answer, long timeoutMs, AtomicLong timeouts) {
            this.max = max;
            this.answer = answer;
            this.timeoutMs = timeoutMs;
            this.timeouts = timeouts;
        }

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            if (answer != null) {
                // the listener's only deadline before the answer: a peer that sends no or half a request is closed
                timer = ctx.executor().schedule(() -> {
                    if (!frame.isDone()) {
                        timeouts.incrementAndGet();
                        fail(ctx, new TimeoutException("advert request incomplete after " + timeoutMs + " ms"));
                    }
                }, timeoutMs, TimeUnit.MILLISECONDS);
            }
            if (request != null) {
                // deferred: while the negotiation handler is still in the pipeline it would length-prefix the write
                ctx.executor().execute(() -> ctx.writeAndFlush(
                        Unpooled.buffer(4 + request.length).writeInt(request.length).writeBytes(request)));
            }
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf in = (ByteBuf) msg;
            try {
                if (frame.isDone()) {
                    return;
                }
                cumulation.writeBytes(in);
            } finally {
                in.release();
            }
            if (cumulation.readableBytes() < 4) {
                return;
            }
            long length = cumulation.getUnsignedInt(cumulation.readerIndex());
            if (length > max) {
                fail(ctx, new IllegalStateException("advert frame of " + length + " bytes exceeds " + max));
                return;
            }
            if (cumulation.readableBytes() < 4 + length) {
                return;
            }
            cumulation.skipBytes(4);
            byte[] bytes = new byte[(int) length];
            cumulation.readBytes(bytes);
            cumulation.release();
            frame.complete(bytes);
            cancelTimer();
            if (answer == null) {
                ctx.close();
                return;
            }
            answer.apply(new String(bytes, StandardCharsets.UTF_8)).orTimeout(timeoutMs, TimeUnit.MILLISECONDS)
                    .whenComplete((advert, err) -> ctx.executor().execute(() -> {
                        if (err != null) {
                            ctx.close();
                            return;
                        }
                        byte[] out = advert == null ? new byte[0] : advert;
                        // the dialer closes once it has read the answer (closing here can reset the stream ahead
                        // of the data); a dialer that never does is closed after a bound
                        ctx.writeAndFlush(Unpooled.buffer(4 + out.length).writeInt(out.length).writeBytes(out));
                        ctx.executor().schedule(() -> {
                            ctx.close();
                        }, RESPONDER_LINGER_MS, TimeUnit.MILLISECONDS);
                    }));
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            fail(ctx, cause);
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            cancelTimer();
            if (!frame.isDone()) {
                cumulation.release();
                frame.completeExceptionally(new IllegalStateException("advert stream closed before its frame"));
            }
            ctx.fireChannelInactive();
        }

        private void fail(ChannelHandlerContext ctx, Throwable cause) {
            if (!frame.isDone()) {
                cumulation.release();
                frame.completeExceptionally(cause);
            }
            ctx.close();
        }

        private void cancelTimer() {
            if (timer != null) {
                timer.cancel(false);
            }
        }
    }
}
