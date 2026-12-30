package org.cqels.p2p.liveview;

import io.libp2p.core.Host;
import io.libp2p.core.Stream;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.crypto.PrivKey;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multistream.ProtocolBinding;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.cqels.engine.CQELSEngine;
import org.cqels.plugin.spi.StatementVisibility;

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.fail;

/** Two-peer loopback fixture: real jvm-libp2p hosts (TCP+Noise+mplex), no external services. */
final class LvTestHosts {

    private LvTestHosts() {
    }

    static LiveViewLimits limits(Map<String, String> env) {
        return LiveViewLimits.fromEnv(env::get);
    }

    static Host startHost(ProtocolBinding<?> binding) throws Exception {
        Host host = new HostBuilder()
                .keyType(KeyType.ED25519)
                .protocol(binding)
                .listen("/ip4/127.0.0.1/tcp/0")
                .build();
        host.start().get(30, TimeUnit.SECONDS);
        return host;
    }

    /** A host with a fixed identity, so a restarted provider keeps its PeerID. */
    static Host startHost(ProtocolBinding<?> binding, PrivKey key) throws Exception {
        Host host = new HostBuilder()
                .protocol(binding)
                .listen("/ip4/127.0.0.1/tcp/0")
                .builderModifier(b -> b.getIdentity().setFactory(() -> key))
                .build();
        host.start().get(30, TimeUnit.SECONDS);
        return host;
    }

    static String dialable(Host host) {
        String addr = host.listenAddresses().get(0).toString();
        return addr.contains("/p2p/") ? addr : addr + "/p2p/" + host.getPeerId().toBase58();
    }

    /** Poll {@code condition} every 5 ms for at most {@code timeoutMs}; fail with {@code what} otherwise. */
    static void await(BooleanSupplier condition, long timeoutMs, Supplier<String> what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out after " + timeoutMs + " ms waiting for " + what.get());
            }
            Thread.sleep(5);
        }
    }

    /** A provider node: exporter + binding + host. */
    static final class Provider implements AutoCloseable {
        final LiveViewExporter exporter;
        final Host host;

        Provider(LiveViewLimits limits, BooleanSupplier policyActive) throws Exception {
            this(limits, policyActive, null);
        }

        Provider(LiveViewLimits limits, BooleanSupplier policyActive, StatementVisibility visibility) throws Exception {
            exporter = new LiveViewExporter(limits, policyActive, visibility);
            host = startHost(new LiveViewProtocol(exporter, limits));
        }

        /** A provider with a fixed identity (see {@link #startHost(ProtocolBinding, PrivKey)}). */
        Provider(LiveViewLimits limits, PrivKey key) throws Exception {
            exporter = new LiveViewExporter(limits, () -> false);
            host = startHost(new LiveViewProtocol(exporter, limits), key);
        }

        Provider(LiveViewLimits limits) throws Exception {
            this(limits, () -> false);
        }

        String address() {
            return dialable(host);
        }

        @Override
        public void close() throws Exception {
            try {
                exporter.close();
            } finally {
                host.stop().get(10, TimeUnit.SECONDS);
            }
        }
    }

    /** A consumer node: view + binding (exports nothing) + host + subscriber. */
    static final class Consumer implements AutoCloseable {
        final LiveView view;
        final Host host;
        final LiveViewSubscriber subscriber;

        Consumer(LiveViewLimits limits, CQELSEngine engine) throws Exception {
            view = new LiveView(limits, engine);
            LiveViewProtocol binding = new LiveViewProtocol(null, limits);
            host = startHost(binding);
            subscriber = new LiveViewSubscriber(host, binding, view, limits);
        }

        Consumer(LiveViewLimits limits) throws Exception {
            this(limits, null);
        }

        LiveView.SourceState source(LiveView.SourceRef src) {
            return view.state().sources().get(src);
        }

        @Override
        public void close() throws Exception {
            try {
                subscriber.close();
            } finally {
                host.stop().get(10, TimeUnit.SECONDS);
            }
        }
    }

    /** A hand-driven provider: every subscriber stream becomes a {@link Conn} the test reads and writes. */
    static final class FakeProvider implements AutoCloseable {
        final BlockingQueue<Conn> conns = new LinkedBlockingQueue<>();
        final Host host;

        FakeProvider() throws Exception {
            host = startHost(new StrictProtocolBinding<Object>(LiveViewProtocol.PROTOCOL_ID,
                    new ProtocolHandler<Object>(Long.MAX_VALUE, Long.MAX_VALUE) {
                        @Override
                        protected CompletableFuture<Object> onStartInitiator(Stream stream) {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        protected CompletableFuture<Object> onStartResponder(Stream stream) {
                            Conn c = new Conn(stream);
                            stream.pushHandler(c);
                            conns.add(c);
                            return CompletableFuture.completedFuture(c);
                        }
                    }) {
            });
        }

        String address() {
            return dialable(host);
        }

        /** The next subscriber stream, with its SUBSCRIBE already read. */
        Conn accept() throws InterruptedException {
            Conn c = conns.poll(30, TimeUnit.SECONDS);
            assertNotNull(c, "a subscriber stream within 30 s");
            c.subscribe = c.next();
            return c;
        }

        @Override
        public void close() throws Exception {
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }

    /** One fake-provider stream: frames the subscriber sent, and a way to send it anything. */
    static final class Conn extends ChannelInboundHandlerAdapter {
        final BlockingQueue<LvFrame> in = new LinkedBlockingQueue<>();
        final CompletableFuture<Void> closed = new CompletableFuture<>();
        final ByteBuf cumulation = Unpooled.buffer();
        final Stream stream;
        LvFrame subscribe;

        Conn(Stream stream) {
            this.stream = stream;
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            ByteBuf b = (ByteBuf) msg;
            cumulation.writeBytes(b);
            b.release();
            byte[] f;
            while ((f = LvFrame.nextFrame(cumulation, LiveViewLimits.defaults())) != null) {
                in.add(LvFrame.decode(f, LiveViewLimits.defaults()));
            }
        }

        @Override
        public void channelInactive(ChannelHandlerContext ctx) {
            closed.complete(null);
        }

        LvFrame next() throws InterruptedException {
            LvFrame f = in.poll(30, TimeUnit.SECONDS);
            assertNotNull(f, "a frame from the subscriber within 30 s");
            return f;
        }

        /** The next frame other than ACK. */
        LvFrame nextNonAck() throws InterruptedException {
            LvFrame f;
            while ((f = next()).type == LvFrame.Type.ACK) {
                // credit bookkeeping is not under test here
            }
            return f;
        }

        void send(LvFrame f) {
            sendRaw(f.encode());
        }

        void sendRaw(byte[] bytes) {
            stream.writeAndFlush(Unpooled.wrappedBuffer(bytes));
        }

        /** ACCEPT a fresh snapshot of {@code gen} at {@code upperRev}. */
        void acceptSnapshot(String source, String gen, long upperRev) {
            send(LvFrame.of(LvFrame.Type.ACCEPT, "source", source, "gen", gen, "mode", "snapshot",
                    "snapshotUpperRev", upperRev, "retainedFrom", 0, "scopeHash", "s1", "credit", 256));
        }

        void close() {
            stream.close();
        }
    }
}
