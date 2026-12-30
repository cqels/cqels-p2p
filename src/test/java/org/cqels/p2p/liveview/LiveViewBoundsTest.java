package org.cqels.p2p.liveview;

import io.libp2p.core.Host;
import io.libp2p.core.Stream;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.cqels.engine.CQELSEngine;
import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.cqels.p2p.liveview.check.Recorded;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The bounds over the wire: a non-ACKing consumer and an overflowing send queue end with {@code GAP overflow}; an
 * oversized or malformed frame closes with its reason; a live-buffer overflow during a snapshot aborts and
 * re-subscribes; subscription caps reject with {@code limit}; a failed engine push is DEGRADED and counted.
 * No partial record is ever installed.
 */
@Timeout(120)
class LiveViewBoundsTest {

    static final SourceRef SRC = LiveViewIdentityTest.SRC;

    /** A hand-driven subscriber on its own host: writes raw bytes, collects the provider's frames. */
    static final class Raw implements AutoCloseable {
        final BlockingQueue<LvFrame> frames = new LinkedBlockingQueue<>();
        final CompletableFuture<Void> closed = new CompletableFuture<>();
        Stream stream;
        Host host;

        static Raw dial(String address) throws Exception {
            Raw raw = new Raw();
            StrictProtocolBinding<Object> binding = new StrictProtocolBinding<>(LiveViewProtocol.PROTOCOL_ID,
                    new ProtocolHandler<Object>(Long.MAX_VALUE, Long.MAX_VALUE) {
                        @Override
                        protected CompletableFuture<Object> onStartInitiator(Stream stream) {
                            raw.stream = stream;
                            stream.pushHandler(new ChannelInboundHandlerAdapter() {
                                final ByteBuf cumulation = Unpooled.buffer();

                                @Override
                                public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
                                    ByteBuf in = (ByteBuf) msg;
                                    cumulation.writeBytes(in);
                                    in.release();
                                    byte[] f;
                                    while ((f = LvFrame.nextFrame(cumulation, LiveViewLimits.defaults())) != null) {
                                        raw.frames.add(LvFrame.decode(f, LiveViewLimits.defaults()));
                                    }
                                }

                                @Override
                                public void channelInactive(ChannelHandlerContext ctx) {
                                    raw.closed.complete(null);
                                }
                            });
                            return CompletableFuture.completedFuture(raw);
                        }

                        @Override
                        protected CompletableFuture<Object> onStartResponder(Stream stream) {
                            throw new UnsupportedOperationException();
                        }
                    }) {
            };
            raw.host = LvTestHosts.startHost(binding);
            Multiaddr addr = Multiaddr.fromString(address);
            binding.dial(raw.host, addr.getPeerId(), addr).getController().get(10, TimeUnit.SECONDS);
            return raw;
        }

        @Override
        public void close() throws Exception {
            host.stop().get(10, TimeUnit.SECONDS);
        }

        void send(byte[] bytes) {
            stream.writeAndFlush(Unpooled.wrappedBuffer(bytes));
        }

        void subscribe(long credit) {
            send(LvFrame.of(Type.SUBSCRIBE, "source", SRC.source(), "stream", SRC.stream(), "filter", "ALL",
                    "maxRecords", 1_000, "maxBytes", 1_000_000, "credit", credit).encode());
        }

        LvFrame next() throws InterruptedException {
            LvFrame f = frames.poll(10, TimeUnit.SECONDS);
            assertNotNull(f, "a frame within 10 s");
            return f;
        }

        LvFrame skipTo(Type type) throws InterruptedException {
            LvFrame f;
            while ((f = next()).type != type) {
                // skip
            }
            return f;
        }
    }

    private static void fill(Recorded r, int n) {
        for (int i = 0; i < n; i++) {
            r.insert("urn:obs:" + i, i, LvFrameCodecTest.observation("urn:obs:" + i, i));
        }
    }

    @Test
    void aConsumerThatNeverAcksIsClosedWithGapOverflow() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_SLOW_CONSUMER_MS", "300"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits)) {
            fill(new Recorded(p.exporter.export(SRC), new ReferenceChecker(0, 0)), 10);
            try (Raw raw = Raw.dial(p.address())) {
                raw.subscribe(4);
                assertEquals("4", raw.next().fields.get("credit"), "ACCEPT echoes the granted window");
                for (int i = 0; i < 4; i++) {
                    assertEquals(Type.SNAP, raw.next().type, "exactly the credited record frames");
                }
                LvFrame gap = raw.next();
                assertEquals(Type.GAP, gap.type, "zero credit for slowConsumerMs ⇒ GAP overflow");
                assertEquals("overflow", gap.fields.get("reason"));
                assertGapRange(gap, 1, 10, "an unfinished snapshot of revisions 1..10");
                raw.closed.get(10, TimeUnit.SECONDS);
                assertEquals(1L, p.exporter.counters().get("overflow:slow-consumer"));
            }
        }
    }

    @Test
    void aLiveConsumerThatStopsAckingGetsTheUndeliveredRange() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_SLOW_CONSUMER_MS", "300"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), new ReferenceChecker(0, 0));
            try (Raw raw = Raw.dial(p.address())) {
                raw.subscribe(1);
                raw.skipTo(Type.SNAP_END);
                fill(r, 3);   // revision 1 uses the one credit, 2 and 3 wait
                LvFrame gap = raw.skipTo(Type.GAP);
                assertGapRange(gap, 2, 3, "the queued revisions");
                assertEquals(1L, p.exporter.counters().get("overflow:slow-consumer"));
            }
        }
    }

    private static void assertGapRange(LvFrame gap, long fromRev, long toRev, String what) {
        assertEquals(fromRev + ".." + toRev, gap.fields.get("fromRev") + ".." + gap.fields.get("toRev"), what);
    }

    @Test
    void aSendQueueBeyondItsBoundEndsWithGapOverflow() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_SEND_QUEUE_FRAMES", "5"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), new ReferenceChecker(0, 0));
            try (Raw raw = Raw.dial(p.address())) {
                raw.subscribe(1);
                raw.skipTo(Type.SNAP_END);
                fill(r, 10);   // one frame credited, the rest queue up past the bound
                LvFrame gap = raw.skipTo(Type.GAP);
                assertEquals("overflow", gap.fields.get("reason"));
                long toRev = Long.parseLong(gap.fields.get("toRev"));
                assertEquals("2", gap.fields.get("fromRev"), "revision 1 went out on the one credit");
                assertTrue(toRev >= 6, "through the refused revision: " + toRev);
                raw.closed.get(10, TimeUnit.SECONDS);
                assertEquals(1L, p.exporter.counters().get("overflow:send-queue"));
            }
        }
    }

    @Test
    void oversizedAndMalformedFramesCloseWithTheirReason() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_MAX_BODY_BYTES", "1024"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits)) {
            p.exporter.export(SRC);
            try (Raw big = Raw.dial(p.address()); Raw bad = Raw.dial(p.address())) {
                big.send(Unpooled.buffer().writeInt(LvFrame.maxFrameLength(limits) + 1).writeZero(8).array());
                LvFrame close = big.next();
                assertEquals(Type.CLOSE, close.type);
                assertEquals("oversized", close.fields.get("reason"));
                big.closed.get(10, TimeUnit.SECONDS);

                byte[] h = "SUBSCRIBE stream\n".getBytes(StandardCharsets.US_ASCII);
                bad.send(Unpooled.buffer().writeInt(h.length).writeBytes(h).array());
                assertEquals("malformed", bad.next().fields.get("reason"));
                bad.closed.get(10, TimeUnit.SECONDS);
                assertEquals(1L, p.exporter.counters().get("closed:oversized"));
                assertEquals(1L, p.exporter.counters().get("closed:malformed"));
            }
        }
    }

    @Test
    void liveBufferOverflowDuringASnapshotAbortsAndResubscribes() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of(
                "CQELS_P2P_LV_LIVE_BUFFER_FRAMES", "2", "CQELS_P2P_LV_CREDIT_WINDOW", "4"));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), checker);
            fill(r, 5_000);
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.SNAPSHOTTING,
                    30_000, () -> "SNAPSHOTTING");
            for (int i = 0; i < 20; i++) {
                r.replace("urn:obs:" + i, 10_000 + i, LvFrameCodecTest.observation("urn:obs:" + i, -i));
            }
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.LIVE
                    && c.source(SRC).cursor().rev() == r.handle().rev(), 60_000, () -> "LIVE: " + c.source(SRC));
            assertTrue(c.source(SRC).counters().getOrDefault(LiveView.LIVE_BUFFER_OVERFLOWS, 0L) >= 1,
                    () -> "overflow counted: " + c.source(SRC).counters());
            checker.assertInvariants(c.view.state());
        }
    }

    @Test
    void aFullViewIsAGapNeverACursorSkip() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_MAX_VIEW_RECORDS", "3"));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), checker);
            fill(r, 2);
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "LIVE");
            r.insert("urn:obs:2", 2, LvFrameCodecTest.observation("urn:obs:2", 2));
            long full = r.handle().rev();
            r.insert("urn:obs:3", 3, LvFrameCodecTest.observation("urn:obs:3", 3));   // a 4th record: view full
            LvTestHosts.await(() -> c.source(SRC).counters().getOrDefault(LiveView.GAPS, 0L) >= 1, 30_000,
                    () -> "overflow as a gap: " + c.source(SRC));
            assertTrue(c.source(SRC).counters().getOrDefault(LiveView.VIEW_OVERFLOWS, 0L) >= 1);
            assertTrue(c.view.state().records().size() <= 3, "the view never exceeds its bound");
            assertTrue(c.source(SRC).cursor() == null || c.source(SRC).cursor().rev() <= full,
                    "the overflowing revision was never skipped past");
            assertTrue(c.source(SRC).connection() != Connection.LIVE, "DEGRADED while it cannot fit");

            r.withdraw("urn:obs:0");                                   // back to 3: the resync now fits
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.LIVE
                    && c.source(SRC).cursor() != null && c.source(SRC).cursor().rev() == r.handle().rev(),
                    30_000, () -> "LIVE after a clean resync: " + c.source(SRC));
            checker.assertInvariants(c.view.state());
        }
    }

    @Test
    void maxSnapshotBytesCountsBodiesOnBothSides() throws Exception {
        long bodies = 0;
        for (int i = 0; i < 3; i++) {
            bodies += LvFrame.bodyBytes(LvFrameCodecTest.observation("urn:obs:" + i, i));
        }
        // exactly the bodies: the provider accepts, and frames with their headers would not fit
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_MAX_SNAPSHOT_BYTES", Long.toString(bodies)));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), checker);
            fill(r, 3);
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "LIVE: " + c.source(SRC));
            assertEquals(3, c.view.state().records().size());
            assertEquals(0L, c.source(SRC).counters().getOrDefault(LiveView.PROTOCOL_ERRORS, 0L),
                    () -> "no oversized snapshot: " + c.source(SRC).counters());
            checker.assertInvariants(c.view.state());
        }
    }

    @Test
    void thePolicyCheckRunsOffTheEventLoopAndAThrowingCheckIsRetryablyUnavailable() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        List<String> threads = new CopyOnWriteArrayList<>();
        AtomicBoolean unreadable = new AtomicBoolean(true);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits, () -> {
                threads.add(Thread.currentThread().getName());
                if (unreadable.get()) {
                    throw new IllegalStateException("policy store unreadable");
                }
                return false;
            });
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            fill(new Recorded(p.exporter.export(SRC), new ReferenceChecker(0, 0)), 1);
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> p.exporter.counters().getOrDefault("rejected:unavailable", 0L) >= 2, 30_000,
                    () -> "refused as unavailable, and retried: " + p.exporter.counters());
            assertTrue(c.view.state().records().isEmpty(), "fail closed: nothing exported");
            assertTrue(c.source(SRC).coverage() != LiveView.Coverage.REVOKED, "not a revocation: " + c.source(SRC));
            assertEquals(null, p.exporter.counters().get("rejected:unauthorised"), "no policy verdict was reached");

            unreadable.set(false);                                   // the store is readable again: no grant
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.LIVE, 30_000,
                    () -> "recovered once the check succeeds: " + c.source(SRC));
            assertEquals(1, c.view.state().records().size());
            assertTrue(threads.stream().allMatch("cqels-p2p-lv-exporter"::equals),
                    "admission thread, not a Netty event loop: " + threads);
        }
    }

    @Test
    void aReconnectWhileTheProviderClosesIsRetriedAndPurgesNothing() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            fill(new Recorded(p.exporter.export(SRC), new ReferenceChecker(0, 0)), 2);
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.LIVE
                    && c.view.state().records().size() == 2, 30_000, () -> "live: " + c.source(SRC));

            p.exporter.close();   // CLOSE shutdown; the host still answers, so the consumer reconnects
            LvTestHosts.await(() -> p.exporter.counters().getOrDefault("rejected:unavailable", 0L) >= 1, 30_000,
                    () -> "the reconnect refused as unavailable: " + p.exporter.counters());
            assertEquals(2, c.view.state().records().size(), "nothing purged");
            assertTrue(c.source(SRC).coverage() != LiveView.Coverage.REVOKED, "not revoked: " + c.source(SRC));
            assertEquals(0L, c.source(SRC).counters().getOrDefault(LiveView.REVOCATIONS, 0L));
            assertEquals(null, p.exporter.counters().get("rejected:unauthorised"));
        }
    }

    @Test
    void aCheckThatPassesWhileTheExporterClosesIsRefusedAsUnavailable() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean checkInterrupted = new AtomicBoolean();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LiveViewLimits.defaults(), () -> {
                entered.countDown();
                while (true) {   // past the closing test already; record (and survive) any interrupt
                    try {
                        if (!release.await(30, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("the test never released the policy check");
                        }
                        break;
                    } catch (InterruptedException e) {
                        checkInterrupted.set(true);
                    }
                }
                return false;   // admit
            });
             Raw raw = Raw.dial(p.address())) {
            p.exporter.export(SRC);
            raw.subscribe(1);
            assertTrue(entered.await(30, TimeUnit.SECONDS), "the policy check is running");
            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            Thread closer = new Thread(() -> {
                try {
                    p.exporter.close();
                } catch (Throwable e) {
                    closeFailure.set(e);
                }
            }, "lv-test-closer");
            closer.start();
            LvTestHosts.await(() -> closer.getState() == Thread.State.TIMED_WAITING, 30_000,
                    () -> "close() listed its sessions and waits for the admission thread");
            release.countDown();
            LvFrame verdict = raw.next();
            assertEquals(Type.REJECT, verdict.type, "never admitted after close() listed its sessions");
            assertEquals("unavailable", verdict.get("reason"));
            closer.join(30_000);
            assertFalse(closer.isAlive());
            assertNull(closeFailure.get(), () -> "close() failed: " + closeFailure.get());
            assertFalse(checkInterrupted.get(), "close() must not interrupt a running policy check (NIO stores)");
            assertEquals(0, p.exporter.exports().get(0).subscribers());
        }
    }

    @Test
    void subscriptionCapsRejectWithLimit() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_MAX_SUBSCRIPTIONS_PER_PEER", "1",
                "CQELS_P2P_LV_MAX_SUBSCRIPTIONS", "2"));
        SourceRef second = new SourceRef(SRC.source(), SRC.stream() + "-2");
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits);
             LvTestHosts.Consumer d = new LvTestHosts.Consumer(limits);
             LvTestHosts.Consumer e = new LvTestHosts.Consumer(limits)) {
            p.exporter.export(SRC);
            p.exporter.export(second);
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "first LIVE");
            c.subscriber.subscribe(p.address(), second);   // same peer, second stream: per-peer cap
            LvTestHosts.await(() -> c.source(second) != null
                    && c.source(second).counters().getOrDefault(LiveView.REJECTS, 0L) >= 1, 30_000, () -> "per-peer");
            d.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> d.source(SRC) != null && d.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "second peer LIVE");
            e.subscriber.subscribe(p.address(), SRC);      // third subscription: provider cap
            LvTestHosts.await(() -> e.source(SRC) != null
                    && e.source(SRC).counters().getOrDefault(LiveView.REJECTS, 0L) >= 1, 30_000, () -> "provider cap");
            assertTrue(p.exporter.counters().get("rejected:limit") >= 2);
            assertTrue(c.view.state().records().keySet().stream().noneMatch(k -> k.src().equals(second)));
        }
    }

    @Test
    void aFailedEnginePushOverTheWireIsDegradedAndCounted() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        CQELSEngine engine = CQELSEngine.builder().id("lv-bounds-bridge").withMemoryStore().build();
        engine.start();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits, engine)) {
            Recorded r = new Recorded(p.exporter.export(SRC), new ReferenceChecker(0, 0));
            fill(r, 1);
            c.view.createBridgeStream(SRC.stream());   // as P2pService.start does
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "LIVE");
            assertTrue(engine.removeStream(LiveView.engineStreamName(SRC.stream())));
            r.insert("urn:obs:x", 5, LvFrameCodecTest.observation("urn:obs:x", 5));
            LvTestHosts.await(() -> c.source(SRC).counters().getOrDefault(LiveView.ENGINE_BRIDGE_DROPPED, 0L) == 1,
                    10_000, () -> "counted: " + c.source(SRC));
            assertEquals(Connection.DEGRADED, c.source(SRC).connection(), "DEGRADED, no RESYNC");
            assertEquals(0, c.source(SRC).counters().getOrDefault(LiveView.RESYNCS, 0L));
            assertEquals(2, c.view.state().records().size());
        } finally {
            engine.close();
        }
    }

    @Test
    void liveBufferBytesBoundTheBufferDuringASnapshot() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of(
                "CQELS_P2P_LV_LIVE_BUFFER_BYTES", "1", "CQELS_P2P_LV_CREDIT_WINDOW", "4"));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), checker);
            fill(r, 5_000);
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.SNAPSHOTTING,
                    30_000, () -> "SNAPSHOTTING");
            r.replace("urn:obs:0", 10_000, LvFrameCodecTest.observation("urn:obs:0", -1));   // one frame: > 1 byte
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.LIVE
                    && c.source(SRC).cursor().rev() == r.handle().rev(), 60_000, () -> "LIVE: " + c.source(SRC));
            assertTrue(c.source(SRC).counters().getOrDefault(LiveView.LIVE_BUFFER_OVERFLOWS, 0L) >= 1,
                    () -> "byte overflow counted: " + c.source(SRC).counters());
            checker.assertInvariants(c.view.state());
        }
    }

    @Test
    void aSendQueueBeyondItsByteBoundEndsWithGapOverflow() throws Exception {
        long one = LvFrame.bodyBytes(LvFrameCodecTest.observation("urn:obs:0", 0));
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_SEND_QUEUE_BYTES", Long.toString(3 * one)));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), new ReferenceChecker(0, 0));
            try (Raw raw = Raw.dial(p.address())) {
                raw.subscribe(1);
                raw.skipTo(Type.SNAP_END);
                fill(r, 10);   // one frame credited, the rest queue up past three bodies' worth
                LvFrame gap = raw.skipTo(Type.GAP);
                assertEquals("overflow", gap.fields.get("reason"));
                raw.closed.get(10, TimeUnit.SECONDS);
                assertEquals(1L, p.exporter.counters().get("overflow:send-queue"));
            }
        }
    }

    /**
     * Resume from rev 0 over a full ring with credit 1 (the whole replay stays queued), then write two records:
     * true when the send queue overflowed (GAP overflow), false when every record arrived without a gap.
     */
    private static boolean resumeWithTwoWritesOverflows(LiveViewLimits limits) throws Exception {
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits)) {
            LiveViewExporter.ExportHandle h = p.exporter.export(SRC);
            String scope;
            try (Raw first = Raw.dial(p.address())) {
                first.subscribe(1);
                scope = first.skipTo(Type.ACCEPT).get("scopeHash");
            }
            for (int i = 0; i < limits.retainRevs(); i++) {   // the whole ring: rev 0 stays resumable
                h.insert("urn:obs:" + i, i, LvFrameCodecTest.observation("urn:obs:" + i, i));
            }
            assertEquals(0, h.retainedFrom());
            try (Raw raw = Raw.dial(p.address())) {
                raw.send(LvFrame.of(Type.SUBSCRIBE, "source", SRC.source(), "stream", SRC.stream(), "filter", "ALL",
                        "maxRecords", 1_000, "maxBytes", 1_000_000, "credit", 1,
                        "resumeGen", h.gen(), "resumeRev", 0, "resumeScope", scope).encode());
                assertEquals("resume", raw.skipTo(Type.ACCEPT).get("mode"));
                h.insert("urn:obs:late-1", 1, LvFrameCodecTest.observation("urn:obs:late-1", 1));
                h.insert("urn:obs:late-2", 2, LvFrameCodecTest.observation("urn:obs:late-2", 2));
                for (long rev = 1; rev <= h.rev(); ) {
                    LvFrame f = raw.next();
                    if (f.type == Type.GAP) {
                        assertEquals("overflow", f.get("reason"));
                        assertEquals(1L, p.exporter.counters().get("overflow:send-queue"));
                        return true;
                    }
                    if (f.type.isRecord()) {
                        assertEquals(rev++, f.getLong("rev"), "in order, no hole");
                        raw.send(LvFrame.of(Type.ACK, "n", 1).encode());
                    }
                }
                assertNull(p.exporter.counters().get("overflow:send-queue"));
                return false;
            }
        }
    }

    @Test
    void aResumeReplayLeavesQueueHeadroomForConcurrentWrites() throws Exception {
        LiveViewLimits derived = LvTestHosts.limits(Map.of("CQELS_P2P_LV_SEND_QUEUE_FRAMES", "10"));
        assertEquals(5, derived.retainRevs(), "the ring is half the queue");
        assertFalse(resumeWithTwoWritesOverflows(derived), "replay 5 + 2 writes fit a 10-frame queue");

        LiveViewLimits d = derived;   // the former rule: a ring as large as the queue
        LiveViewLimits ringIsQueue = new LiveViewLimits(d.maxSubscriptions(), d.maxSubscriptionsPerPeer(),
                d.maxBodyBytes(), d.maxStatements(), d.maxSnapshotRecords(), d.maxSnapshotBytes(),
                d.maxExportRecords(), d.maxExportBytes(), d.liveBufferFrames(), d.liveBufferBytes(),
                d.creditWindow(), d.handshakeTimeoutMs(), d.heartbeatMs(), d.staleMisses(), d.slowConsumerMs(),
                d.sendQueueFrames(), d.retainBytes(), d.sendQueueFrames(), d.sendQueueBytes(), d.maxViewRecords(),
                d.rangeMs(), d.latenessMs());
        assertTrue(resumeWithTwoWritesOverflows(ringIsQueue), "replay 10 + 2 writes overflow a 10-frame queue");
    }

    @Test
    void theRetentionRingIsBoundedByBytesToo() throws Exception {
        long one = LvFrame.bodyBytes(LvFrameCodecTest.observation("urn:obs:1", 1));
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_RETAIN_BYTES", Long.toString(3 * one)));
        LiveViewExporter exporter = new LiveViewExporter(limits, () -> false);
        try {
            LiveViewExporter.ExportHandle h = exporter.export(SRC);
            for (int i = 1; i <= 9; i++) {   // equal-sized bodies
                h.insert("urn:obs:" + i, i, LvFrameCodecTest.observation("urn:obs:" + i, i));
            }
            assertEquals(6, h.retainedFrom(), "three bodies retained: resume from rev 6 onwards only");
        } finally {
            exporter.close();
        }
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void pendingAdmissionsCountAgainstTheSubscriptionCaps() throws Exception {
        CountDownLatch policy = new CountDownLatch(1);
        AtomicInteger checks = new AtomicInteger();
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_MAX_SUBSCRIPTIONS", "2",
                "CQELS_P2P_LV_MAX_SUBSCRIPTIONS_PER_PEER", "1"));
        SourceRef second = new SourceRef(SRC.source(), SRC.stream() + "-2");
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits, () -> {
                checks.incrementAndGet();
                awaitQuietly(policy);
                return false;
            });
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits);
             LvTestHosts.Consumer d = new LvTestHosts.Consumer(limits);
             LvTestHosts.Consumer e = new LvTestHosts.Consumer(limits)) {
            try {
                p.exporter.export(SRC);
                p.exporter.export(second);
                c.subscriber.subscribe(p.address(), SRC);          // admission pending: the check blocks
                LvTestHosts.await(() -> checks.get() == 1, 30_000, () -> "first check running");
                c.subscriber.subscribe(p.address(), second);       // same peer: the per-peer slot is taken
                LvTestHosts.await(() -> c.source(second) != null
                        && c.source(second).counters().getOrDefault(LiveView.REJECTS, 0L) >= 1, 5_000,
                        () -> "per-peer cap refuses at once while the first admission is pending");
                d.subscriber.subscribe(p.address(), SRC);          // the second global slot, pending
                LvTestHosts.await(() -> d.source(SRC) != null
                        && d.source(SRC).connection() == Connection.AUTHORISING, 30_000, () -> "d AUTHORISING");
                LvTestHosts.await(() -> p.exporter.pendingAdmissions() == 2, 30_000,
                        () -> "c's and d's admissions pending");      // d's SUBSCRIBE holds the second slot
                e.subscriber.subscribe(p.address(), SRC);          // global cap: refused at once
                LvTestHosts.await(() -> e.source(SRC) != null
                        && e.source(SRC).counters().getOrDefault(LiveView.REJECTS, 0L) >= 1, 5_000,
                        () -> "global cap refuses at once while two admissions are pending");
            } finally {
                policy.countDown();
            }
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.LIVE
                    && d.source(SRC).connection() == Connection.LIVE, 30_000, () -> "pending ones admitted");
        }
    }

    @Test
    void streamsClosedDuringASlowPolicyReadLeaveNoQueuedChecks() throws Exception {
        CountDownLatch policy = new CountDownLatch(1);
        AtomicInteger checks = new AtomicInteger();
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HANDSHAKE_TIMEOUT_MS", "60000",
                "CQELS_P2P_LV_HEARTBEAT_MS", "60000"));   // no re-check tick: only admission reads the policy
        StrictProtocolBinding<Object> binding = new StrictProtocolBinding<>(LiveViewProtocol.PROTOCOL_ID,
                new ProtocolHandler<Object>(Long.MAX_VALUE, Long.MAX_VALUE) {
                    @Override
                    protected CompletableFuture<Object> onStartInitiator(Stream stream) {
                        return CompletableFuture.completedFuture(stream);
                    }

                    @Override
                    protected CompletableFuture<Object> onStartResponder(Stream stream) {
                        throw new UnsupportedOperationException();
                    }
                }) {
        };
        byte[] subscribe = LvFrame.of(Type.SUBSCRIBE, "source", SRC.source(), "stream", SRC.stream(), "filter", "ALL",
                "maxRecords", 1_000, "maxBytes", 1_000_000, "credit", 4).encode();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits, () -> {
                checks.incrementAndGet();
                awaitQuietly(policy);
                return false;
            })) {
            p.exporter.export(SRC);
            Host host = LvTestHosts.startHost(binding);
            Multiaddr addr = Multiaddr.fromString(p.address());
            try {
                Stream first = (Stream) binding.dial(host, addr.getPeerId(), addr).getController().get(10, TimeUnit.SECONDS);
                first.writeAndFlush(Unpooled.wrappedBuffer(subscribe));
                LvTestHosts.await(() -> checks.get() == 1, 30_000, () -> "the exporter thread blocked in a policy read");
                int base = p.exporter.queuedTasks();
                for (int i = 0; i < 40; i++) {
                    Stream s = (Stream) binding.dial(host, addr.getPeerId(), addr).getController().get(10, TimeUnit.SECONDS);
                    s.writeAndFlush(Unpooled.wrappedBuffer(subscribe));
                    LvTestHosts.await(() -> p.exporter.queuedTasks() == base + 1, 10_000,
                            () -> "its check queued behind the blocked read: " + p.exporter.queuedTasks());
                    s.close();
                    int n = i;
                    LvTestHosts.await(() -> p.exporter.queuedTasks() == base, 10_000,
                            () -> "stream " + n + " closed but its check is still queued: " + p.exporter.queuedTasks());
                }
            } finally {
                policy.countDown();
                host.stop().get(10, TimeUnit.SECONDS);
            }
            Thread.sleep(300);
            assertEquals(1, checks.get(), "a released check never runs: only the first SUBSCRIBE was decided");
        }
    }

    @Test
    void theSetupDeadlineCoversAPendingAdmission() throws Exception {
        CountDownLatch policy = new CountDownLatch(1);
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HANDSHAKE_TIMEOUT_MS", "300"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits, () -> {
                awaitQuietly(policy);
                return false;
            })) {
            p.exporter.export(SRC);
            try (Raw raw = Raw.dial(p.address())) {
                raw.subscribe(4);
                LvFrame close = raw.next();
                assertEquals(Type.CLOSE, close.type);
                assertEquals("handshake-timeout", close.fields.get("reason"));
                raw.closed.get(10, TimeUnit.SECONDS);
            } finally {
                policy.countDown();
            }
        }
    }

    @Test
    void aDisconnectReleasesItsPendingAdmission() throws Exception {
        CountDownLatch policy = new CountDownLatch(1);
        AtomicInteger checks = new AtomicInteger();
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_MAX_SUBSCRIPTIONS", "1"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits, () -> {
                checks.incrementAndGet();
                awaitQuietly(policy);
                return false;
            })) {
            p.exporter.export(SRC);
            try {
                Raw first = Raw.dial(p.address());
                first.subscribe(4);
                LvTestHosts.await(() -> checks.get() == 1, 30_000, () -> "first check running");
                LvTestHosts.await(() -> p.exporter.pendingAdmissions() == 1, 30_000, () -> "first pending");
                first.close();
                LvTestHosts.await(() -> p.exporter.pendingAdmissions() == 0, 30_000,
                        () -> "the provider saw the stream end and released the slot");
                try (Raw next = Raw.dial(p.address())) {
                    next.subscribe(4);
                    LvTestHosts.await(() -> p.exporter.pendingAdmissions() == 1, 30_000,
                            () -> "next holds the released slot");
                    policy.countDown();
                    assertEquals(Type.ACCEPT, next.next().type, "the released slot admits the next subscriber");
                }
            } finally {
                policy.countDown();
            }
        }
    }

    @Test
    void anAckBeyondTheWindowIsRefusedEvenAtLongMaxValue() throws Exception {
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LiveViewLimits.defaults())) {
            p.exporter.export(SRC);   // empty: credit stays at the full window
            try (Raw raw = Raw.dial(p.address())) {
                raw.subscribe(4);
                raw.skipTo(Type.SNAP_END);
                raw.send(LvFrame.of(Type.ACK, "n", Long.MAX_VALUE).encode());
                assertEquals("malformed", raw.skipTo(Type.CLOSE).fields.get("reason"));
                raw.closed.get(10, TimeUnit.SECONDS);
                assertEquals(1L, p.exporter.counters().get("closed:malformed"));
            }
        }
    }

    @Test
    void exportedCurrentRecordsAreBoundedByCountAndBytes() throws Exception {
        long one = LvFrame.bodyBytes(LvFrameCodecTest.observation("urn:obs:1", 1));
        for (Map<String, String> env : List.of(Map.of("CQELS_P2P_LV_MAX_EXPORT_RECORDS", "2"),
                Map.of("CQELS_P2P_LV_MAX_EXPORT_BYTES", Long.toString(2 * one)))) {
            LiveViewExporter exporter = new LiveViewExporter(LvTestHosts.limits(env), () -> false);
            try {
                LiveViewExporter.ExportHandle h = exporter.export(SRC);
                h.insert("urn:obs:1", 1, LvFrameCodecTest.observation("urn:obs:1", 1));
                h.insert("urn:obs:2", 2, LvFrameCodecTest.observation("urn:obs:2", 2));
                long rev = h.rev();
                long retainedFrom = h.retainedFrom();
                assertThrows(IllegalArgumentException.class,
                        () -> h.insert("urn:obs:3", 3, LvFrameCodecTest.observation("urn:obs:3", 3)), env::toString);
                assertEquals(rev, h.rev(), "a refused write consumes no revision: " + env);
                assertEquals(2, h.records());
                assertEquals(retainedFrom, h.retainedFrom(), "and leaves the replay ring as it was");
                h.replace("urn:obs:1", 5, LvFrameCodecTest.observation("urn:obs:1", 5));   // same size: fits
                assertEquals(rev + 1, h.rev());
            } finally {
                exporter.close();
            }
        }
    }

    @Test
    void aRecordWhoseHeaderCouldExceedTheCapAtAnyLaterRevisionIsRefused() throws Exception {
        // "SNAP obs=<id> rev=<19 digits> t=0\n" is 38 bytes plus the id: a 987-byte id fits at rev 1 (even as SNAP)
        // but its WDR at a 19-digit revision would pass the 1 KiB cap, so a withdrawal could never be encoded
        String atCap = "urn:obs:" + "x".repeat(987 - "urn:obs:".length());
        String fits = "urn:obs:" + "y".repeat(986 - "urn:obs:".length());
        LvFrame.of(Type.WDR, "obs", fits, "rev", Long.MAX_VALUE, "t", 0).encode();   // its widest WDR fits
        LiveViewExporter exporter = new LiveViewExporter(LvTestHosts.limits(Map.of()), () -> false);
        try {
            LiveViewExporter.ExportHandle h = exporter.export(SRC);
            assertThrows(IllegalArgumentException.class,
                    () -> h.insert(atCap, 0, LvFrameCodecTest.observation(atCap, 0)));
            assertEquals(0, h.rev(), "a refused write consumes no revision");
            assertEquals(0, h.records());
            h.insert(fits, 0, LvFrameCodecTest.observation(fits, 0));
            assertEquals(1, h.records());
            assertEquals(2, h.withdraw(fits));
            assertEquals(0, h.records());
        } finally {
            exporter.close();
        }
    }

    // ── the credit window bounds the rate a subscription can follow ────────────────────────────────

    /**
     * Record frames one paced run inserts: one per elapsed millisecond, so about two seconds (see
     * {@link #pacedRun}).
     */
    private static final int PACED_RECORDS = 2_000;
    /** How late each of {@link #pacedRun}'s ACKs leaves, standing for the round trip back to the provider. */
    private static final long ACK_DELAY_MS = 50;

    /**
     * What reached the subscriber of a paced run: record frames, the GAP that ended its session (or null), and the
     * provider's send-queue overflows.
     */
    private record PacedRun(int received, LvFrame gap, Long sendQueueOverflows) {
    }

    /**
     * Provider and {@link Raw} subscriber both on {@code window}, a send queue of 400 frames. Raw acknowledges like
     * the real subscriber (SubscriberSession.onFrame: ACK n=window/2 after every half window of record frames), but
     * each ACK leaves {@link #ACK_DELAY_MS} late. The test thread paces by wall clock: after each 5 ms sleep it
     * inserts until it has inserted one record per millisecond elapsed since the loop began (capped at
     * {@link #PACED_RECORDS}), but at most 20 records per iteration. The pace is about 1 000 record frames a second
     * and never above that on average; a sleep that runs late is caught up at up to 4 000 a second (20 per 5 ms),
     * still below the large arm's 5 120 a second ACK return rate, so the large arm holds during catch-up. The pace
     * only falls short if sleeps take longer than 20 ms.
     */
    private static PacedRun pacedRun(int window) throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_CREDIT_WINDOW", String.valueOf(window),
                "CQELS_P2P_LV_SEND_QUEUE_FRAMES", "400"));
        ScheduledExecutorService acks = Executors.newSingleThreadScheduledExecutor();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits); Raw raw = Raw.dial(p.address())) {
            LiveViewExporter.ExportHandle h = p.exporter.export(SRC);
            raw.subscribe(window);
            assertEquals(String.valueOf(window), raw.next().fields.get("credit"), "ACCEPT grants the window");
            raw.skipTo(Type.SNAP_END);
            int half = window / 2;
            AtomicInteger inserted = new AtomicInteger();
            AtomicInteger received = new AtomicInteger();
            AtomicReference<LvFrame> gap = new AtomicReference<>();
            Thread reader = new Thread(() -> {
                try {
                    while (true) {
                        LvFrame f = raw.frames.take();
                        if (f.type == Type.GAP) {
                            gap.set(f);
                            return;
                        }
                        if (f.type.isRecord() && received.incrementAndGet() % half == 0) {
                            acks.schedule(() -> raw.send(LvFrame.of(Type.ACK, "n", half).encode()),
                                    ACK_DELAY_MS, TimeUnit.MILLISECONDS);
                        }
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }, "paced-raw-reader");
            reader.start();
            try {
                long t0 = System.nanoTime();
                while (inserted.get() < PACED_RECORDS) {
                    long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
                    int target = (int) Math.min(PACED_RECORDS, elapsedMs);
                    for (int k = 0; k < 20 && inserted.get() < target; k++) {
                        int n = inserted.get();
                        h.insert("urn:obs:" + n, n, LvFrameCodecTest.observation("urn:obs:" + n, n));
                        inserted.incrementAndGet();
                    }
                    Thread.sleep(5);
                }
                LvTestHosts.await(() -> received.get() == PACED_RECORDS || gap.get() != null, 10_000,
                        () -> "every record frame or a GAP; received " + received.get());
            } finally {
                reader.interrupt();
                reader.join(5_000);
            }
            return new PacedRun(received.get(), gap.get(), p.exporter.counters().get("overflow:send-queue"));
        } finally {
            acks.shutdownNow();
        }
    }

    /**
     * Window 8: an ACK of 4 credits leaves {@link #ACK_DELAY_MS} after the 4th frame, so about one window (8 frames)
     * returns per 50 ms: at most about 160 record frames a second, against a pace of about 1 000 (6x; catching up
     * after a late sleep only raises the pace). The backlog grows by about 840 frames a second and passes the send
     * queue of 400 after roughly 0.5 s, so the session ends with GAP overflow with the producer well short of its
     * 2 000 records (the test asserts the GAP's revision is below 1 000). The control is
     * {@link #aLargeCreditWindowFollowsTheSamePace}: the same pace, delay and queue with window 256.
     */
    @Test
    void aSmallCreditWindowCannotFollowAPaceItsAckRoundTripCannotReturn() throws Exception {
        PacedRun run = pacedRun(8);
        assertNotNull(run.gap(), "the session ended: received " + run.received());
        assertEquals("overflow", run.gap().fields.get("reason"));
        assertEquals(1L, run.sendQueueOverflows(), "counted overflow:send-queue");
        long toRev = Long.parseLong(run.gap().fields.get("toRev"));
        assertTrue(toRev < PACED_RECORDS / 2,
                "well before the producer finished: GAP up to revision " + toRev);
    }

    /**
     * Window 256: an ACK of 128 credits leaves {@link #ACK_DELAY_MS} after the 128th frame, so about one window
     * (256 frames) returns per 50 ms: up to about 5 120 record frames a second, 5x the pace and above the 4 000 a
     * second catch-up cap. The 2 000 records span about 8 windows, so the run rests on credit coming back: without
     * ACKs the provider would stop after 256 frames and the queue would overflow. Every record frame arrives, no
     * GAP, no overflow.
     */
    @Test
    void aLargeCreditWindowFollowsTheSamePace() throws Exception {
        PacedRun run = pacedRun(256);
        assertNull(run.gap(), "no GAP: " + run.gap());
        assertEquals(PACED_RECORDS, run.received(), "every record frame arrived");
        assertNull(run.sendQueueOverflows(), "overflow:send-queue stays absent");
    }
}
