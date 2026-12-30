package org.cqels.p2p.liveview;

import io.libp2p.core.Connection;
import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.libp2p.etc.util.netty.AbstractChildChannel;
import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.DefaultEventLoopGroup;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.local.LocalAddress;
import io.netty.channel.local.LocalChannel;
import io.netty.channel.local.LocalServerChannel;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import kotlin.Unit;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.SocketAddress;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The provider stops draining while its stream, or the connection carrying it, is not writable (the transport's
 * outbound buffer is full) and resumes when it is again: credit alone does not let it pile bytes into Netty. A
 * subscriber that stays unwritable with frames pending is ended after {@code slowConsumerMs}, like one at zero
 * credit. Runs one {@link ExporterSession} over a Netty local channel, whose parent (the server channel) stands
 * in for the libp2p connection channel a mux stream's {@code parent()} returns.
 */
@Timeout(60)
class ExporterWritabilityTest {

    /** Only {@code remotePeerId} is used by the session and exporter. */
    private static Stream stream() {
        PeerId peer = PeerId.random();
        return new Stream() {
            @Override
            public Connection getConnection() {
                throw new UnsupportedOperationException();
            }

            @Override
            public PeerId remotePeerId() {
                return peer;
            }

            @Override
            public CompletableFuture<String> getProtocol() {
                return CompletableFuture.completedFuture(LiveViewProtocol.PROTOCOL_ID);
            }

            @Override
            public void writeAndFlush(Object msg) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CompletableFuture<Unit> close() {
                return CompletableFuture.completedFuture(Unit.INSTANCE);
            }

            @Override
            public CompletableFuture<Unit> closeWrite() {
                return CompletableFuture.completedFuture(Unit.INSTANCE);
            }

            @Override
            public boolean isInitiator() {
                return false;
            }

            @Override
            public void pushHandler(ChannelHandler handler) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void pushHandler(String name, ChannelHandler handler) {
                throw new UnsupportedOperationException();
            }

            @Override
            public void addHandlerBefore(String base, String name, ChannelHandler handler) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CompletableFuture<Unit> closeFuture() {
                return new CompletableFuture<>();
            }
        };
    }

    /** Bounded wait on a Netty future (never a bare sync()). */
    private static Channel bounded(ChannelFuture f) throws InterruptedException {
        assertTrue(f.await(10, TimeUnit.SECONDS) && f.isSuccess(), () -> "channel future: " + f.cause());
        return f.channel();
    }

    private static void setWritable(Channel ch, boolean writable) throws Exception {
        ch.eventLoop().submit(() -> ch.unsafe().outboundBuffer().setUserDefinedWritability(1, writable))
                .get(10, TimeUnit.SECONDS);
    }

    /** One provider session over a local channel, with the subscriber end collecting frames. */
    private static final class Pair implements AutoCloseable {
        final LiveViewExporter exporter;
        final DefaultEventLoopGroup group = new DefaultEventLoopGroup(2);
        final BlockingQueue<LvFrame> frames = new LinkedBlockingQueue<>();
        final CompletableFuture<Void> clientClosed = new CompletableFuture<>();
        final Channel server;
        final Channel client;
        final Channel providerSide;

        Pair(LiveViewLimits limits, int records) throws Exception {
            this(limits, records, null);
        }

        /** @param sessionLoop runs the provider's session handler instead of the channel's loop, if not null */
        Pair(LiveViewLimits limits, int records, EventExecutorGroup sessionLoop) throws Exception {
            exporter = new LiveViewExporter(limits, () -> false);
            LiveViewExporter.ExportHandle h = exporter.export(LiveViewIdentityTest.SRC);
            for (int i = 0; i < records; i++) {
                h.insert("urn:obs:" + i, i, LvFrameCodecTest.observation("urn:obs:" + i, i));
            }
            CompletableFuture<Channel> provider = new CompletableFuture<>();
            LocalAddress addr = new LocalAddress("lv-writability-" + System.nanoTime());
            server = bounded(new ServerBootstrap().group(group).channel(LocalServerChannel.class)
                    .childHandler(new ChannelInitializer<LocalChannel>() {
                        @Override
                        protected void initChannel(LocalChannel ch) {
                            ch.pipeline().addLast(sessionLoop, null, new ExporterSession(stream(), exporter, limits));
                            provider.complete(ch);
                        }
                    }).bind(addr));
            client = bounded(new Bootstrap().group(group).channel(LocalChannel.class)
                    .handler(new ChannelInboundHandlerAdapter() {
                        final ByteBuf cumulation = Unpooled.buffer();

                        @Override
                        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                            ByteBuf in = (ByteBuf) msg;
                            cumulation.writeBytes(in);
                            in.release();
                            byte[] f;
                            while ((f = LvFrame.nextFrame(cumulation, limits)) != null) {
                                frames.add(LvFrame.decode(f, limits));
                            }
                        }

                        @Override
                        public void channelInactive(ChannelHandlerContext ctx) {
                            clientClosed.complete(null);
                        }
                    }).connect(addr));
            providerSide = provider.get(10, TimeUnit.SECONDS);
        }

        void subscribe() {
            client.writeAndFlush(Unpooled.wrappedBuffer(LvFrame.of(Type.SUBSCRIBE,
                    "source", LiveViewIdentityTest.SRC.source(), "stream", LiveViewIdentityTest.SRC.stream(),
                    "filter", "ALL", "maxRecords", 1_000, "maxBytes", 1_000_000, "credit", 256).encode()));
        }

        LvFrame next() throws InterruptedException {
            LvFrame f = frames.poll(10, TimeUnit.SECONDS);
            assertNotNull(f, "a frame within 10 s");
            return f;
        }

        @Override
        public void close() throws Exception {
            try {
                client.close().await(10, TimeUnit.SECONDS);
                server.close().await(10, TimeUnit.SECONDS);
                exporter.close();
            } finally {
                group.shutdownGracefully(0, 1, TimeUnit.SECONDS).await(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void assertDrainWaitsFor(boolean parent) throws Exception {
        try (Pair pair = new Pair(LiveViewLimits.defaults(), 3)) {
            Channel blocked = parent ? pair.providerSide.parent() : pair.providerSide;
            setWritable(blocked, false);
            pair.subscribe();
            assertEquals(Type.ACCEPT, pair.next().type);
            assertNull(pair.frames.poll(300, TimeUnit.MILLISECONDS),
                    "credit 256 but the " + (parent ? "connection" : "stream") + " is not writable: no SNAP is sent");

            setWritable(blocked, true);
            for (int i = 0; i < 3; i++) {
                assertEquals(Type.SNAP, pair.next().type, "SNAP " + i + " once writable again");
            }
            assertEquals(Type.SNAP_END, pair.next().type);
        }
    }

    @Test
    void drainWaitsForStreamWritabilityAndResumesWhenItReturns() throws Exception {
        assertDrainWaitsFor(false);
    }

    @Test
    void drainWaitsForConnectionWritabilityAndResumesWhenItReturns() throws Exception {
        assertDrainWaitsFor(true);
    }

    @Test
    void aSubscriberThatStaysUnwritableWithFramesPendingIsEndedAfterSlowConsumerMs() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(java.util.Map.of("CQELS_P2P_LV_SLOW_CONSUMER_MS", "300"));
        try (Pair pair = new Pair(limits, 3)) {
            setWritable(pair.providerSide, false);   // stops reading: credit left, frames pending, never writable
            pair.subscribe();
            assertEquals(Type.ACCEPT, pair.next().type);
            pair.clientClosed.get(10, TimeUnit.SECONDS);
            assertEquals(1L, pair.exporter.counters().get("overflow:slow-consumer"),
                    () -> "ended as a slow consumer: " + pair.exporter.counters());
        }
    }

    @Test
    void aWriteWhileASubscribersExecutorRejectsTasksStillCompletes() throws Exception {
        DefaultEventExecutorGroup sessionLoop = new DefaultEventExecutorGroup(1);
        try (Pair pair = new Pair(LiveViewLimits.defaults(), 0, sessionLoop)) {
            pair.subscribe();
            assertEquals(Type.ACCEPT, pair.next().type);
            LiveViewExporter.ExportHandle h = pair.exporter.exports().get(0);
            // only the session's executor stops: the channel stays open, so the session stays registered
            assertTrue(sessionLoop.shutdownGracefully(0, 0, TimeUnit.SECONDS).await(10, TimeUnit.SECONDS));
            assertEquals(1, h.subscribers());
            // the write commits before it is fanned out to the session: a rejected hand-off must not escape it
            assertEquals(1L, h.insert("urn:obs:late", 1, LvFrameCodecTest.observation("urn:obs:late", 1)));
            assertEquals(2L, h.insert("urn:obs:later", 2, LvFrameCodecTest.observation("urn:obs:later", 2)));
            assertEquals(2, h.records());
        }
    }

    /** A mux child channel with nothing behind it: only its place in the parent chain and its writability matter. */
    private static final class MuxLevel extends AbstractChildChannel {
        MuxLevel(Channel parent) {
            super(parent, DefaultChannelId.newInstance());
        }

        @Override
        protected SocketAddress localAddress0() {
            return null;
        }

        @Override
        protected SocketAddress remoteAddress0() {
            return null;
        }

        @Override
        protected void doWrite(ChannelOutboundBuffer in) {
            throw new UnsupportedOperationException();
        }
    }

    private static void flip(Channel ch, boolean writable) {
        ch.unsafe().outboundBuffer().setUserDefinedWritability(1, writable);
    }

    /**
     * A live-view stream on an end node of a relayed connection: the stream's parent is the relayed connection,
     * itself a mux stream of the hub connection, whose socket carries the real backpressure. The check walks every
     * mux level up to the first channel that is not one, and never past it to the listener.
     */
    @Test
    void writabilityWalksMuxParentsUpToTheConnectionSocketAndNoFurther() {
        EmbeddedChannel listener = new EmbeddedChannel();
        EmbeddedChannel socket = new EmbeddedChannel(listener, DefaultChannelId.newInstance(), true, false);
        MuxLevel relayed = new MuxLevel(socket);
        assertTrue(socket.eventLoop().register(relayed).isSuccess());
        EmbeddedChannel stream = new EmbeddedChannel(relayed, DefaultChannelId.newInstance(), true, false);
        try {
            assertTrue(ExporterSession.writable(stream));

            flip(socket, false);
            assertFalse(ExporterSession.writable(stream), "the hub connection's socket two levels up is full");
            flip(socket, true);
            assertTrue(ExporterSession.writable(stream));

            flip(relayed, false);
            assertFalse(ExporterSession.writable(stream), "the relayed connection one level up is full");
            flip(relayed, true);

            flip(stream, false);
            assertFalse(ExporterSession.writable(stream), "the stream itself is not writable");
            flip(stream, true);

            flip(listener, false);
            assertTrue(ExporterSession.writable(stream), "the walk stops at the socket, before the listener");
        } finally {
            stream.finishAndReleaseAll();
            socket.finishAndReleaseAll();
            listener.finishAndReleaseAll();
        }
    }
}
