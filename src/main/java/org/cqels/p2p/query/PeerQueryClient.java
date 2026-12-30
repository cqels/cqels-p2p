package org.cqels.p2p.query;

import io.libp2p.core.Host;
import io.libp2p.core.NoSuchRemoteProtocolException;
import io.libp2p.core.Stream;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.multistream.ProtocolNegotiationException;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.cqels.p2p.relay.HubRelayTransport;

import java.io.ByteArrayOutputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

/**
 * The asking side of {@code /cqels/query/1.0}. It dials the peer itself ({@code Network.connect}, which reaches a
 * {@code /p2p-circuit} address through its hub) and opens the stream on the connection's muxer, so the protocol is
 * never registered on this host for asking. A response is whole only with its {@code END} frame and a byte count that
 * matches what arrived: a stream that ends first, a frame longer than a chunk, or a body past the request's
 * {@code maxBytes} (at most {@link QueryLimits#RESPONSE_CEILING_BYTES}) completes exceptionally, never as a short
 * answer.
 */
public final class PeerQueryClient {

    /** What the asking side waits beyond the request's deadline: connection set-up and the last frames. */
    static final long GRACE_MS = 10_000;

    /** What an {@code ERR} code may be: lower-case words joined by hyphens, digits allowed for later codes. */
    private static final Pattern ERR_CODE = Pattern.compile("[a-z][a-z0-9-]{0,31}");

    /** The most characters of an {@code ERR} reason kept; a longer one is cut and ends in an ellipsis. */
    static final int MAX_REASON_CHARS = 200;

    /** A peer's {@code ERR} reason as shown to the caller: control characters become {@code ?}, and it is cut short. */
    private static String shown(String reason) {
        StringBuilder b = new StringBuilder(Math.min(reason.length(), MAX_REASON_CHARS + 1));
        for (int i = 0; i < reason.length() && b.length() < MAX_REASON_CHARS; i++) {
            char c = reason.charAt(i);
            b.append(Character.isISOControl(c) ? '?' : c);
        }
        return b.length() < reason.length() ? b.append('\u2026').toString() : b.toString();
    }

    private final Host host;

    public PeerQueryClient(Host host) {
        this.host = host;
    }

    /**
     * Asks {@code addr} (a multiaddr ending in {@code /p2p/<PeerID>}, possibly through {@code /p2p-circuit}) one query
     * in SPARQL. The answer fails with a {@link PeerQueryException}. The wait is the deadline asked of the peer plus
     * {@link #GRACE_MS}, for connection set-up and the last frames.
     */
    public CompletableFuture<PeerQueryResult> query(Multiaddr addr, String text, long deadlineMs, long maxBytes) {
        // a deadline no server grants is capped here, so the additions below cannot overflow
        deadlineMs = Math.min(deadlineMs, QueryLimits.DEADLINE_CEILING_MS);
        return query(addr, text, deadlineMs, maxBytes, TimeUnit.MILLISECONDS.toNanos(deadlineMs + GRACE_MS));
    }

    /**
     * Asks {@code addr} one query in SPARQL that must end by {@code deadline}, an absolute instant: the peer is
     * asked for the time left until it, and when no whole answer has arrived by then the answer fails with
     * {@code timeout} and the stream is closed, with no grace beyond it. A deadline already passed fails the same way
     * with nothing dialled. Cancelling the returned future also closes the stream.
     */
    public CompletableFuture<PeerQueryResult> query(Multiaddr addr, String text, Instant deadline, long maxBytes) {
        long waitNanos;
        try {
            waitNanos = Duration.between(Instant.now(), deadline).toNanos();
        } catch (ArithmeticException e) {   // more than ~292 years either way
            waitNanos = deadline.isBefore(Instant.now()) ? 0 : Long.MAX_VALUE;
        }
        if (waitNanos <= 0) {
            return CompletableFuture.failedFuture(new PeerQueryException("timeout",
                    "the deadline had passed; nothing was sent"));
        }
        waitNanos = Math.min(waitNanos, TimeUnit.MILLISECONDS.toNanos(QueryLimits.DEADLINE_CEILING_MS));
        long deadlineMs = Math.max(1, TimeUnit.NANOSECONDS.toMillis(waitNanos + 999_999));   // rounded up
        return query(addr, text, deadlineMs, maxBytes, waitNanos);
    }

    private CompletableFuture<PeerQueryResult> query(Multiaddr addr, String text, long deadlineMs, long maxBytes,
            long waitNanos) {
        maxBytes = Math.min(maxBytes, QueryLimits.RESPONSE_CEILING_BYTES);   // the body is held in memory
        PeerQueryRequest request = new PeerQueryRequest("sparql", deadlineMs, maxBytes,
                List.of(PeerQueryRequest.SRJ, PeerQueryRequest.NT), text);
        Reader reader = new Reader(request.encode(), maxBytes, request.accept());
        CompletableFuture<PeerQueryResult> answer = reader.answer;
        CompletableFuture<Stream> opened;
        try {
            opened = host.getNetwork().connect(HubRelayTransport.peerOf(addr), addr)
                    .thenCompose(c -> answer.isDone()
                            // the deadline or a cancel fired while connecting: the peer never sees the request
                            ? CompletableFuture.<Stream>failedFuture(new PeerQueryException("timeout",
                                    "the asker gave up before the stream opened"))
                            : c.muxerSession().createStream(PeerQueryProtocol.initiator(reader::on)).getController());
        } catch (RuntimeException e) {
            answer.completeExceptionally(new PeerQueryException("unreachable", String.valueOf(e.getMessage()), e));
            return answer;
        }
        opened.whenComplete((stream, err) -> {
            if (err != null) {
                answer.completeExceptionally(opening(err));
            } else if (answer.isDone()) {
                stream.close();
            }
        });
        answer.orTimeout(waitNanos, TimeUnit.NANOSECONDS).whenComplete((r, err) -> {
            if (err != null) {
                opened.thenAccept(Stream::close);
            }
        });
        CompletableFuture<PeerQueryResult> out = answer.handle((r, err) -> {
            if (err == null) {
                return r;
            }
            Throwable c = err instanceof CompletionException && err.getCause() != null ? err.getCause() : err;
            if (c instanceof TimeoutException) {
                throw new CompletionException(new PeerQueryException("timeout",
                        "no whole answer within " + TimeUnit.NANOSECONDS.toMillis(waitNanos) + " ms"));
            }
            throw c instanceof CompletionException ce ? ce : new CompletionException(c);
        });
        // a caller that gives up (an interrupt, its own bound) cancels: the answer fails, which closes the stream
        out.whenComplete((r, err) -> {
            if (err instanceof CancellationException && !answer.isDone()) {
                answer.completeExceptionally(new PeerQueryException("timeout", "the asker cancelled the query"));
            }
        });
        return out;
    }

    private static PeerQueryException opening(Throwable err) {
        Throwable c = err;
        while ((c instanceof CompletionException || c instanceof ExecutionException) && c.getCause() != null) {
            c = c.getCause();
        }
        if (c instanceof NoSuchRemoteProtocolException || c instanceof ProtocolNegotiationException) {
            return new PeerQueryException("unsupported", "the peer does not serve " + PeerQueryProtocol.PROTOCOL_ID, c);
        }
        return new PeerQueryException("unreachable", c.getClass().getSimpleName() + ": " + c.getMessage(), c);
    }

    /** Writes the request, then reads one bounded response. */
    static final class Reader extends ChannelInboundHandlerAdapter {
        final CompletableFuture<PeerQueryResult> answer = new CompletableFuture<>();
        private final byte[] request;
        private final long maxBytes;
        private final List<String> accept;
        private final ByteBuf cumulation = Unpooled.buffer();
        private final ByteArrayOutputStream body = new ByteArrayOutputStream();
        private String peer;
        private String kind;

        Reader(byte[] request, long maxBytes, List<String> accept) {
            this.request = request;
            this.accept = accept;
            this.maxBytes = maxBytes;
        }

        Reader on(Stream stream) {
            peer = stream.remotePeerId().toBase58();
            return this;
        }

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            // deferred: while the negotiation handler is still in the pipeline it would length-prefix the write
            ctx.executor().execute(() -> {
                if (!answer.isDone()) {   // a deadline or cancel during the negotiation: the peer gets no request
                    ctx.writeAndFlush(QueryFrame.encode(QueryFrame.REQUEST, request, 0, request.length));
                }
            });
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf in = (ByteBuf) msg;
            try {
                if (answer.isDone()) {
                    return;
                }
                cumulation.writeBytes(in);
            } finally {
                in.release();
            }
            try {
                QueryFrame f;
                while (!answer.isDone() && (f = QueryFrame.next(cumulation, 1 + QueryLimits.CHUNK_BYTES)) != null) {
                    onFrame(ctx, f);
                }
            } catch (PeerQueryException e) {
                fail(ctx, e);
            }
        }

        private void onFrame(ChannelHandlerContext ctx, QueryFrame f) throws PeerQueryException {
            if (f.type() == QueryFrame.ERROR) {
                String[] x = f.text().split(" ", 3);
                if (x.length < 2 || !"ERR".equals(x[0])) {
                    throw new PeerQueryException("invalid", "malformed ERR frame");
                }
                if (!ERR_CODE.matcher(x[1]).matches()) {   // the code is shown to the asker's caller as sent
                    throw new PeerQueryException("invalid", "malformed ERR code");
                }
                throw new PeerQueryException(x[1], x.length == 3 ? shown(x[2]) : "", null, true);
            }
            if (kind == null) {
                String[] h = f.text().split(" ", -1);   // -1: a trailing space leaves an empty field, refused
                if (f.type() != QueryFrame.HEADER || h.length != 2 || !"OK".equals(h[0])
                        || !accept.contains(h[1])) {
                    throw new PeerQueryException("invalid", "the response does not start with OK <kind>, a kind asked for");
                }
                kind = h[1];
                return;
            }
            if (f.type() == QueryFrame.BODY) {
                if (f.payload().length == 0) {   // endless empty frames would never trip the byte bound
                    throw new PeerQueryException("invalid", "empty body frame");
                }
                if (body.size() + (long) f.payload().length > maxBytes) {
                    throw new PeerQueryException("too-large", "response over " + maxBytes + " bytes");
                }
                body.writeBytes(f.payload());
                return;
            }
            if (f.type() != QueryFrame.END) {
                throw new PeerQueryException("invalid", "unexpected frame type " + (char) f.type());
            }
            String[] e = f.text().split(" ", -1);
            long rows;
            long bytes;
            try {
                if (e.length != 3 || !"END".equals(e[0])) {
                    throw new NumberFormatException();
                }
                rows = Long.parseLong(e[1]);
                bytes = Long.parseLong(e[2]);
                if (rows < 0) {
                    throw new NumberFormatException();
                }
            } catch (NumberFormatException nfe) {
                throw new PeerQueryException("invalid", "malformed END frame");
            }
            if (bytes != body.size()) {
                throw new PeerQueryException("truncated", "END counts " + bytes + " bytes, " + body.size() + " arrived");
            }
            release();
            answer.complete(new PeerQueryResult(peer, kind, body.toByteArray(), rows, bytes));
            ctx.close();
        }

        private void fail(ChannelHandlerContext ctx, PeerQueryException e) {
            if (!answer.isDone()) {
                answer.completeExceptionally(e);
            }
            release();
            ctx.close();
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
            fail(ctx, new PeerQueryException("unreachable", cause.getClass().getSimpleName() + ": " + cause.getMessage(),
                    cause));
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            if (!answer.isDone()) {
                answer.completeExceptionally(new PeerQueryException("truncated", "the stream ended before END"));
            }
            release();   // also after the asker's own deadline completed the answer and closed the stream
            ctx.fireChannelInactive();
        }

        /** On the event loop, at most once whichever way the answer ended. */
        private void release() {
            if (cumulation.refCnt() > 0) {
                cumulation.release();
            }
        }
    }
}
