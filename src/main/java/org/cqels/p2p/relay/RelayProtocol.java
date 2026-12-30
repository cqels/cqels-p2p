package org.cqels.p2p.relay;

import io.libp2p.core.Stream;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.util.concurrent.EventExecutor;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * {@code /cqels/relay/1.0.0}: the cqels-owned replacement for libp2p circuit relay v2, whose jvm-libp2p 1.3.5
 * implementation closes every relayed connection after ~2 KiB.
 *
 * <p>Wire format: each stream opens with ASCII header lines ending in {@code \n}, at most {@link #MAX_LINE} bytes.
 * <ul>
 *   <li>{@code RESERVE} — the stream becomes the caller's control stream on the hub; reply {@code OK} or
 *       {@code ERR <reason>}; then the caller sends {@code PING} (hub answers {@code PONG}) and the hub sends
 *       {@code INCOMING <token> <srcPeerId>} for each peer that wants to reach the caller. The hub may also send
 *       {@code PONG} unasked, while the caller's {@code PING} is overdue but its connection shows traffic or the hub
 *       holds it paused; the caller takes any {@code PONG} as an answer.</li>
 *   <li>{@code CONNECT <targetPeerId>} — reply {@code OK} once the target accepted, then raw bytes.</li>
 *   <li>{@code ACCEPT <token>} — the target's answer to {@code INCOMING}, on a new stream; reply {@code OK},
 *       then raw bytes.</li>
 * </ul>
 * After {@code OK} the hub copies bytes between the {@code CONNECT} and {@code ACCEPT} streams, and both ends
 * upgrade their stream to a libp2p connection (Noise + muxer), so the hub sees ciphertext only and each end
 * authenticates the other's PeerID itself.
 *
 * <p>Every node registers this binding; only a node built with a {@link RelayHub} answers inbound streams.
 */
public final class RelayProtocol extends StrictProtocolBinding<RelayProtocol.Control> {

    public static final String ID = "/cqels/relay/1.0.0";
    static final int MAX_LINE = 256;

    private final RelayHub hub;

    /** @param hub the hub role, or {@code null} on a node that only reserves and dials */
    public RelayProtocol(RelayHub hub) {
        this(new Handler(hub), hub);
    }

    private RelayProtocol(Handler handler, RelayHub hub) {
        super(ID, handler);
        this.hub = hub;
    }

    /** The hub role, or {@code null}. */
    public RelayHub hub() {
        return hub;
    }

    private static final class Handler extends ProtocolHandler<Control> {
        private final RelayHub hub;

        Handler(RelayHub hub) {
            super(Long.MAX_VALUE, Long.MAX_VALUE);   // the header is bounded by Lines; the relayed bytes are not
            this.hub = hub;
        }

        @Override
        protected CompletableFuture<Control> onStartInitiator(Stream stream) {
            Control control = new Control(stream);
            stream.pushHandler(new ChannelInboundHandlerAdapter() {
                @Override
                public void handlerAdded(ChannelHandlerContext ctx) {
                    control.loop = ctx.executor();
                }
            });
            return CompletableFuture.completedFuture(control);
        }

        @Override
        protected CompletableFuture<Control> onStartResponder(Stream stream) {
            if (hub == null) {
                stream.close();
                return CompletableFuture.failedFuture(new RelayException("not a relay hub"));
            }
            hub.accept(stream);
            return CompletableFuture.completedFuture(new Control(stream));
        }
    }

    /**
     * The dialer's side of one relay stream. Its first write is queued on the stream's event loop: this controller
     * completes inside multistream's success event, before jvm-libp2p 1.3.5 removes the negotiation's varint
     * length prepender from the pipeline, so a write made right away would go out length-prefixed.
     */
    public static final class Control {
        private final Stream stream;
        private volatile EventExecutor loop;

        Control(Stream stream) {
            this.stream = stream;
        }

        public Stream stream() {
            return stream;
        }

        void send(String line) {
            write(stream, line);
        }

        private void start(String line, Lines reader) {
            stream.pushHandler(reader);
            send(line);
        }

        /**
         * Sends {@code line}; on {@code OK} runs {@code afterOk} on the stream's event loop before any later byte
         * is read (so it can install the handlers that take over the stream). Fails on {@code ERR}, on close and
         * after {@code timeoutMs}, closing the stream.
         */
        <T> CompletableFuture<T> request(String line, Supplier<CompletableFuture<T>> afterOk, long timeoutMs) {
            CompletableFuture<T> result = new CompletableFuture<>();
            loop.execute(() -> start(line, new Lines(reply -> {
                if ("OK".equals(reply)) {
                    afterOk.get().whenComplete((v, e) -> {
                        if (e != null) {
                            result.completeExceptionally(e);
                        } else {
                            result.complete(v);
                        }
                    });
                } else {
                    result.completeExceptionally(new RelayException(reply));
                }
                return false;
            })));
            stream.closeFuture().thenRun(() -> result.completeExceptionally(new RelayException("stream closed")));
            return result.orTimeout(timeoutMs, TimeUnit.MILLISECONDS).whenComplete((v, e) -> {
                if (e != null) {
                    stream.close();
                }
            });
        }

        /**
         * Sends {@code line} and completes on {@code OK}; every later line goes to {@code onEvent} (on the event
         * loop). Fails on {@code ERR}, on close before {@code OK} and after {@code timeoutMs}, closing the stream.
         */
        CompletableFuture<Void> control(String line, Consumer<String> onEvent, long timeoutMs) {
            CompletableFuture<Void> ok = new CompletableFuture<>();
            loop.execute(() -> start(line, new Lines(l -> {
                if (ok.isDone()) {
                    onEvent.accept(l);
                } else if ("OK".equals(l)) {
                    ok.complete(null);
                } else {
                    ok.completeExceptionally(new RelayException(l));
                    stream.close();
                }
                return true;
            })));
            stream.closeFuture().thenRun(() -> ok.completeExceptionally(new RelayException("stream closed")));
            return ok.orTimeout(timeoutMs, TimeUnit.MILLISECONDS).whenComplete((v, e) -> {
                if (e != null) {
                    stream.close();
                }
            });
        }
    }

    static void write(Stream stream, String line) {
        stream.writeAndFlush(Unpooled.copiedBuffer(line + "\n", StandardCharsets.US_ASCII));
    }

    /** A refused or failed relay step; the message is the hub's {@code ERR} line or the local cause. */
    public static final class RelayException extends RuntimeException {
        RelayException(String message) {
            super(message);
        }
    }

    /**
     * Reads header lines and hands each to {@code onLine}: {@code true} keeps reading lines, {@code false}
     * removes this handler and passes the bytes after that line on to the handlers {@code onLine} installed.
     * A line over {@link #MAX_LINE} bytes closes the stream.
     */
    static final class Lines extends ChannelInboundHandlerAdapter {
        private final Predicate<String> onLine;
        private ByteBuf buf;

        Lines(Predicate<String> onLine) {
            this.onLine = onLine;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) {
            ByteBuf in = (ByteBuf) msg;
            if (buf == null) {
                buf = ctx.alloc().buffer();
            }
            buf.writeBytes(in);
            in.release();
            while (buf != null) {
                int nl = buf.indexOf(buf.readerIndex(), buf.writerIndex(), (byte) '\n');
                int len = (nl < 0 ? buf.writerIndex() : nl) - buf.readerIndex();
                if (len > MAX_LINE) {
                    ctx.close();
                    return;
                }
                if (nl < 0) {
                    buf.discardReadBytes();   // keep only the partial line: a control stream lives for days
                    return;
                }
                String line = buf.readCharSequence(len, StandardCharsets.US_ASCII).toString();
                buf.skipBytes(1);
                if (!onLine.test(line)) {
                    ByteBuf rest = buf;
                    buf = null;
                    ctx.pipeline().remove(this);
                    if (rest.isReadable()) {
                        ctx.fireChannelRead(rest);
                    } else {
                        rest.release();
                    }
                }
            }
        }

        @Override
        public void handlerRemoved(ChannelHandlerContext ctx) {
            if (buf != null) {
                buf.release();
                buf = null;
            }
        }

        /** Test hook: the capacity of the line buffer, 0 when none is held. */
        int bufferCapacity() {
            return buf == null ? 0 : buf.capacity();
        }
    }
}
