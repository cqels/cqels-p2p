package org.cqels.p2p.relay;

import io.libp2p.core.Connection;
import io.libp2p.core.PeerId;
import io.libp2p.core.Stream;
import io.libp2p.transport.implementation.StreamOverNetty;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.DefaultChannelId;
import io.netty.channel.embedded.EmbeddedChannel;
import kotlin.Unit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The hub's control-stream watch where it finds no read clock: a stream channel with no parent, a parent
 * that takes no read clock, a stream that is not a Netty channel, and a look that throws. The watch once threw
 * inside the RESERVE line's callback in the first three cases, after the hub had written OK and recorded the
 * reservation, so no watch was armed and the reservation was never dropped; a look that threw ended the watch.
 */
@Timeout(30)
class RelayHubWatchTest {

    private static final long IDLE_MS = 200;
    private static final long WAIT_NS = TimeUnit.SECONDS.toNanos(10);   // 50 idle limits

    /** A connection that is never used on these paths: any call fails. */
    private static Connection noConnection() {
        return (Connection) Proxy.newProxyInstance(RelayHubWatchTest.class.getClassLoader(),
                new Class<?>[]{Connection.class}, (proxy, method, args) -> {
                    throw new UnsupportedOperationException(method.getName());
                });
    }

    /** A Netty control stream over {@code ch}; {@code throwOnce}, when set, makes the next remotePeerId throw. */
    private static Stream nettyStream(EmbeddedChannel ch, PeerId peer, AtomicBoolean throwOnce) {
        return new StreamOverNetty(ch, noConnection(), false) {
            @Override
            public PeerId remotePeerId() {
                if (throwOnce.getAndSet(false)) {
                    throw new IllegalStateException("test: remotePeerId fails once");
                }
                return peer;
            }
        };
    }

    /** A control stream that is not a {@code P2PChannelOverNetty}, over {@code ch}. */
    static final class PlainStream implements Stream {
        private final EmbeddedChannel ch;
        private final PeerId peer;
        private final CompletableFuture<Unit> closed = new CompletableFuture<>();

        PlainStream(EmbeddedChannel ch, PeerId peer) {
            this.ch = ch;
            this.peer = peer;
            ch.closeFuture().addListener(f -> closed.complete(Unit.INSTANCE));
        }

        @Override
        public boolean isInitiator() {
            return false;
        }

        @Override
        public void pushHandler(ChannelHandler handler) {
            ch.pipeline().addLast(handler);
        }

        @Override
        public void pushHandler(String name, ChannelHandler handler) {
            ch.pipeline().addLast(name, handler);
        }

        @Override
        public void addHandlerBefore(String base, String name, ChannelHandler handler) {
            ch.pipeline().addBefore(base, name, handler);
        }

        @Override
        public CompletableFuture<Unit> close() {
            ch.close();
            return closed;
        }

        @Override
        public CompletableFuture<Unit> closeFuture() {
            return closed;
        }

        @Override
        public Connection getConnection() {
            throw new UnsupportedOperationException("getConnection");
        }

        @Override
        public PeerId remotePeerId() {
            return peer;
        }

        @Override
        public CompletableFuture<String> getProtocol() {
            throw new UnsupportedOperationException("getProtocol");
        }

        @Override
        public void writeAndFlush(Object msg) {
            ch.writeAndFlush(msg);
        }

        @Override
        public CompletableFuture<Unit> closeWrite() {
            throw new UnsupportedOperationException("closeWrite");
        }
    }

    /** Writes {@code line} to the stream; what the pipeline threw (the embedded channel rethrows it), or null. */
    private static Throwable send(EmbeddedChannel ch, String line) {
        try {
            ch.writeInbound(Unpooled.copiedBuffer(line + "\n", StandardCharsets.US_ASCII));
            return null;
        } catch (Throwable t) {
            return t;
        }
    }

    /** Reads every line the hub wrote so far and counts those equal to {@code line}. */
    private static int drain(EmbeddedChannel ch, String line) {
        int n = 0;
        for (ByteBuf b = ch.readOutbound(); b != null; b = ch.readOutbound()) {
            if (b.toString(StandardCharsets.US_ASCII).equals(line + "\n")) {
                n++;
            }
            b.release();
        }
        return n;
    }

    /** Sends RESERVE and checks that the hub accepted it; what the RESERVE line's callback threw, or null. */
    private static Throwable reserve(RelayHub hub, EmbeddedChannel ch) {
        Throwable thrown = send(ch, "RESERVE");
        ByteBuf ok = ch.readOutbound();
        assertNotNull(ok, "the hub wrote a reply to RESERVE (the RESERVE line's callback threw: " + thrown + ")");
        assertEquals("OK\n", ok.toString(StandardCharsets.US_ASCII), "the hub accepted the reservation");
        ok.release();
        assertEquals(1, hub.reservations());
        return thrown;
    }

    /** Runs the tasks of the embedded loops that the watch and the stream use, as their thread would. */
    private static void runLoops(EmbeddedChannel... loops) {
        for (EmbeddedChannel c : loops) {
            c.runPendingTasks();
            c.runScheduledPendingTasks();
        }
    }

    /** Runs {@code loops} until {@code ch} closes, for at most {@link #WAIT_NS}. */
    private static void awaitClosed(EmbeddedChannel ch, EmbeddedChannel... loops) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT_NS;
        while (ch.isOpen() && System.nanoTime() < deadline) {
            runLoops(loops);
            Thread.sleep(10);
        }
        runLoops(loops);
    }

    private static void assertDropped(RelayHub hub, EmbeddedChannel ch, Throwable thrown) {
        assertFalse(ch.isOpen(), "the hub dropped the reservation that sent no PING within 10 s (the RESERVE line's"
                + " callback threw: " + thrown + ")");
        assertEquals(0, hub.reservations(), "and released its slot");
        assertNull(thrown, "the RESERVE line's callback did not throw");
    }

    @Test
    void aReservationWithoutAReadClockStillExpiresWithoutPing() throws Exception {
        // the stream's channel has no parent, so ReadClock.on once got null
        RelayHub hub = new RelayHub(Set.of());
        hub.controlIdleMs(IDLE_MS);
        EmbeddedChannel ch = new EmbeddedChannel();
        hub.accept(nettyStream(ch, PeerId.random(), new AtomicBoolean()));
        Throwable thrown = reserve(hub, ch);
        awaitClosed(ch, ch);   // the watch runs on the stream's own loop here
        assertDropped(hub, ch, thrown);
    }

    @Test
    void aReservationWithoutAReadClockIsKeptWhileItPingsAndDroppedWhenItStops() throws Exception {
        // the PING-only rule keeps the reservation, not just drops it: PING every 50 ms for 1.5 s (7.5 idle limits)
        RelayHub hub = new RelayHub(Set.of());
        hub.controlIdleMs(IDLE_MS);
        EmbeddedChannel ch = new EmbeddedChannel();
        hub.accept(nettyStream(ch, PeerId.random(), new AtomicBoolean()));
        Throwable thrown = reserve(hub, ch);
        int pongs = 0;
        int pings = 0;
        for (long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(1_500); System.nanoTime() < until; ) {
            assertNull(send(ch, "PING"), "PING was read without a throw");
            pings++;
            runLoops(ch);
            pongs += drain(ch, "PONG");
            Thread.sleep(50);
            runLoops(ch);
        }
        assertTrue(ch.isOpen(), "the hub kept the reservation while it sent PING every 50 ms, " + pings + " of them,"
                + " for 1.5 s with a control-idle limit of " + IDLE_MS + " ms");
        assertEquals(1, hub.reservations());
        assertEquals(pings, pongs, "the hub answered every PING");
        awaitClosed(ch, ch);
        assertDropped(hub, ch, thrown);
    }

    @Test
    void aReservationWhoseConnectionTakesNoReadClockStillExpiresWithoutPing() throws Exception {
        // the connection channel exists, but a handler of another type holds the read clock's name, so ReadClock.on
        // throws (ClassCastException); the watch then runs on the connection's loop
        RelayHub hub = new RelayHub(Set.of());
        hub.controlIdleMs(IDLE_MS);
        EmbeddedChannel parent = new EmbeddedChannel();
        parent.pipeline().addLast(HubRelayTransport.ReadClock.NAME, new ChannelInboundHandlerAdapter());
        EmbeddedChannel ch = new EmbeddedChannel(parent, DefaultChannelId.newInstance(), true, false);
        hub.accept(nettyStream(ch, PeerId.random(), new AtomicBoolean()));
        Throwable thrown = reserve(hub, ch);
        awaitClosed(ch, parent, ch);
        assertDropped(hub, ch, thrown);
    }

    @Test
    void aReservationOnAStreamThatIsNotANettyChannelStillExpiresWithoutPing() throws Exception {
        // the watch runs on the common pool here (no event loop to take): the test only waits for the close
        RelayHub hub = new RelayHub(Set.of());
        hub.controlIdleMs(IDLE_MS);
        EmbeddedChannel ch = new EmbeddedChannel();
        PlainStream stream = new PlainStream(ch, PeerId.random());
        hub.accept(stream);
        Throwable thrown = reserve(hub, ch);
        long deadline = System.nanoTime() + WAIT_NS;
        while ((!stream.closeFuture().isDone() || hub.reservations() > 0) && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(stream.closeFuture().isDone(), "the hub dropped the reservation that sent no PING within 10 s"
                + " (the RESERVE line's callback threw: " + thrown + ")");
        assertEquals(0, hub.reservations(), "and released its slot");
        assertNull(thrown, "the RESERVE line's callback did not throw");
    }

    @Test
    void aWatchWhoseLookThrowsStillExpiresTheReservation() throws Exception {
        // the look that would drop the reservation throws once (remotePeerId, read for its log line): the next look
        // drops it
        RelayHub hub = new RelayHub(Set.of());
        hub.controlIdleMs(IDLE_MS);
        EmbeddedChannel ch = new EmbeddedChannel();
        AtomicBoolean throwOnce = new AtomicBoolean();
        hub.accept(nettyStream(ch, PeerId.random(), throwOnce));
        Throwable thrown = reserve(hub, ch);
        throwOnce.set(true);   // after the RESERVE line's callback: the next call is the dropping look's
        awaitClosed(ch, ch);
        assertFalse(throwOnce.get(), "a look threw");
        assertDropped(hub, ch, thrown);
    }
}
