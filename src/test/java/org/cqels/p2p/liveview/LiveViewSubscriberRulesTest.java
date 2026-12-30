package org.cqels.p2p.liveview;

import io.libp2p.core.PeerId;
import io.libp2p.core.crypto.KeyKt;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.crypto.PrivKey;
import io.netty.buffer.Unpooled;
import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import java.security.MessageDigest;
import java.util.HexFormat;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;

/**
 * The consumer's protocol rules against a hand-driven provider: a hole in live revisions (record frame or FRONTIER)
 * is a GAP → DEGRADED → fresh snapshot; a live frame at or below snapshotUpperRev is a protocol error; an inbound
 * GAP resyncs; malformed/oversized provider frames install nothing; a stalled snapshot times out and retries;
 * a generation change resets event time; cancelling the initial setup leaves an empty view; unsubscribing
 * during a dial that then succeeds does not block a later subscribe to the same target, and a dial superseded by
 * a re-subscribe never binds.
 */
@Timeout(120)
class LiveViewSubscriberRulesTest {

    static final SourceRef SRC = LiveViewIdentityTest.SRC;

    private static LvFrame rec(Type type, String obs, long rev, long t) {
        return LvFrame.withBody(type, LvFrameCodecTest.observation(obs, (int) rev), "obs", obs, "rev", rev, "t", t);
    }

    private static LvFrame snapEnd(long count, long upperRev) {
        return LvFrame.of(Type.SNAP_END, "count", count, "snapshotUpperRev", upperRev, "tmax", Long.MIN_VALUE);
    }

    private static void await(LvTestHosts.Consumer c, Predicate<LiveView.SourceState> condition, String what)
            throws InterruptedException {
        LvTestHosts.await(() -> c.source(SRC) != null && condition.test(c.source(SRC)), 30_000,
                () -> what + ": " + c.source(SRC));
    }

    private static long counter(LvTestHosts.Consumer c, String name) {
        return c.source(SRC).counters().getOrDefault(name, 0L);
    }

    /** Subscribe, ACCEPT an empty snapshot of g1, and wait for LIVE. */
    private static LvTestHosts.Conn liveOnEmptySnapshot(LvTestHosts.FakeProvider p, LvTestHosts.Consumer c)
            throws InterruptedException {
        c.subscriber.subscribe(p.address(), SRC);
        LvTestHosts.Conn conn = p.accept();
        conn.acceptSnapshot(SRC.source(), "g1", 0);
        conn.send(snapEnd(0, 0));
        await(c, s -> s.connection() == Connection.LIVE, "LIVE");
        return conn;
    }

    @Test
    void anUnknownStreamRejectStopsTheSourceWithoutRedialling() throws Exception {
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LiveViewLimits.defaults());   // exports nothing
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            await(c, s -> s.connection() == Connection.CLOSED, "CLOSED");
            Thread.sleep(1_000);   // ten backoff base periods: a retryable reason would have redialled by now
            assertEquals(1L, p.exporter.counters().get("rejected:unknown-stream"), "terminal: never redialled");
            assertEquals(Connection.CLOSED, c.source(SRC).connection());
            assertTrue(c.source(SRC).coverage() != Coverage.REVOKED, "STOP, but not a revocation");
        }
    }

    @Test
    void aHoleInLiveRecordRevisionsIsAGapAndAFreshSnapshot() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            LvTestHosts.Conn c1 = liveOnEmptySnapshot(p, c);
            c1.send(rec(Type.INS, "urn:obs:1", 1, 10));
            c1.send(rec(Type.INS, "urn:obs:3", 3, 30));   // rev 2 never arrives
            assertEquals("resync-hole", c1.nextNonAck().fields.get("reason"));
            await(c, s -> s.counters().getOrDefault(LiveView.GAPS, 0L) == 1, "gap counted");
            assertEquals(1, c.view.state().records().size(), "rev 3 was not applied across the hole");

            LvTestHosts.Conn c2 = p.accept();
            assertFalse(c2.subscribe.fields.containsKey("resumeGen"), "a gap clears the cursor: fresh snapshot");
            assertTrue(c.source(SRC).connection() != Connection.LIVE, "DEGRADED/resyncing, never LIVE across a gap");
            c2.acceptSnapshot(SRC.source(), "g1", 3);
            c2.send(rec(Type.SNAP, "urn:obs:1", 1, 10));
            c2.send(rec(Type.SNAP, "urn:obs:3", 3, 30));
            c2.send(snapEnd(2, 3));
            await(c, s -> s.connection() == Connection.LIVE && s.cursor().rev() == 3, "LIVE after a clean resync");
            assertEquals(2, c.view.state().records().size());
            assertEquals(1, counter(c, LiveView.RESYNCS));
        }
    }

    @Test
    void aFrontierAheadOfTheDeliveredRevisionsIsAGap() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            LvTestHosts.Conn c1 = liveOnEmptySnapshot(p, c);
            c1.send(rec(Type.INS, "urn:obs:1", 1, 10));
            c1.send(LvFrame.of(Type.FRONTIER, "rev", 2, "t", 50));   // claims rev 2, never delivered
            assertEquals("resync-hole", c1.nextNonAck().fields.get("reason"));
            await(c, s -> s.counters().getOrDefault(LiveView.GAPS, 0L) == 1, "gap counted");
            assertFalse(p.accept().subscribe.fields.containsKey("resumeGen"));
        }
    }

    @Test
    void aLiveFrameAtOrBelowTheSnapshotUpperRevIsAProtocolError() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn c1 = p.accept();
            c1.acceptSnapshot(SRC.source(), "g1", 2);
            c1.send(rec(Type.SNAP, "urn:obs:1", 1, 10));
            c1.send(rec(Type.SNAP, "urn:obs:2", 2, 20));
            c1.send(snapEnd(2, 2));
            await(c, s -> s.connection() == Connection.LIVE, "LIVE");
            c1.send(rec(Type.REP, "urn:obs:2", 2, 25));   // rev 2 is already covered by the snapshot
            assertEquals("malformed", c1.nextNonAck().fields.get("reason"));
            c1.closed.get(10, TimeUnit.SECONDS);
            await(c, s -> s.counters().getOrDefault(LiveView.PROTOCOL_ERRORS, 0L) == 1, "protocol error counted");
            assertEquals(20, c.view.state().records().get(new LiveView.RecordKey(SRC, "g1", "urn:obs:2")).eventTime(),
                    "the offending frame changed nothing");
            LvTestHosts.Conn c2 = p.accept();
            assertEquals("2", c2.subscribe.fields.get("resumeRev"), "the cursor survives: resume at rev 2");
        }
    }

    @Test
    void anInboundGapDegradesAndResyncs() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            LvTestHosts.Conn c1 = liveOnEmptySnapshot(p, c);
            c1.send(LvFrame.of(Type.GAP, "fromRev", 1, "toRev", 9, "reason", "overflow"));
            assertEquals("resync-overflow", c1.nextNonAck().fields.get("reason"));
            await(c, s -> s.counters().getOrDefault(LiveView.GAPS, 0L) == 1
                    && s.counters().getOrDefault(LiveView.RESYNCS, 0L) == 1, "gap and resync counted");
            assertFalse(p.accept().subscribe.fields.containsKey("resumeGen"));
        }
    }

    @Test
    void malformedAndOversizedProviderFramesInstallNoPartialRecord() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn c1 = p.accept();
            c1.acceptSnapshot(SRC.source(), "g1", 2);
            c1.send(rec(Type.SNAP, "urn:obs:1", 1, 10));
            byte[] h = "SNAP obs=urn:obs:2 rev=2 t=20\n".getBytes(StandardCharsets.US_ASCII);   // no body
            c1.sendRaw(Unpooled.buffer().writeInt(h.length).writeBytes(h).array());
            assertEquals("malformed", c1.nextNonAck().fields.get("reason"));
            await(c, s -> s.counters().getOrDefault(LiveView.PROTOCOL_ERRORS, 0L) == 1, "malformed counted");
            assertTrue(c.view.state().records().isEmpty(), "the side-built SNAP was never installed");

            LvTestHosts.Conn c2 = p.accept();
            c2.acceptSnapshot(SRC.source(), "g1", 2);
            c2.send(rec(Type.SNAP, "urn:obs:1", 1, 10));
            c2.sendRaw(Unpooled.buffer().writeInt(LvFrame.maxFrameLength(LiveViewLimits.defaults()) + 1)
                    .writeZero(8).array());
            assertEquals("oversized", c2.nextNonAck().fields.get("reason"));
            await(c, s -> s.counters().getOrDefault(LiveView.PROTOCOL_ERRORS, 0L) == 2, "oversized counted");
            assertTrue(c.view.state().records().isEmpty());
        }
    }

    @Test
    void aStalledSnapshotTimesOutAndRetries() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HANDSHAKE_TIMEOUT_MS", "300"));
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn c1 = p.accept();
            c1.acceptSnapshot(SRC.source(), "g1", 5);
            c1.send(rec(Type.SNAP, "urn:obs:1", 1, 10));   // …then nothing
            assertEquals("snapshot-timeout", c1.nextNonAck().fields.get("reason"));
            LvTestHosts.Conn c2 = p.accept();
            assertFalse(c2.subscribe.fields.containsKey("resumeGen"), "nothing was installed: fresh again");
            assertTrue(c.view.state().records().isEmpty());
        }
    }

    @Test
    void aGenerationChangeIsFlaggedAndResetsEventTime() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn c1 = p.accept();
            c1.acceptSnapshot(SRC.source(), "g1", 1);
            c1.send(rec(Type.SNAP, "urn:obs:old", 1, 50_000));
            c1.send(snapEnd(1, 1));
            c1.send(LvFrame.of(Type.FRONTIER, "rev", 1, "t", 60_000));
            LvTestHosts.await(() -> c.view.state().viewFrontier() == 60_000, 30_000, () -> "g1 frontier");
            c1.close();   // provider restarts without its history

            LvTestHosts.Conn c2 = p.accept();
            assertEquals("g1", c2.subscribe.fields.get("resumeGen"));
            c2.send(LvFrame.of(Type.REJECT, "reason", "history-unavailable"));
            LvTestHosts.Conn c3 = p.accept();
            assertFalse(c3.subscribe.fields.containsKey("resumeGen"));
            c3.acceptSnapshot(SRC.source(), "g2", 1);
            await(c, s -> s.coverage() == Coverage.GEN_CHANGED, "GEN_CHANGED while the new snapshot builds");
            c3.send(rec(Type.SNAP, "urn:obs:new", 1, 1_000));
            c3.send(snapEnd(1, 1));
            await(c, s -> s.connection() == Connection.LIVE && "g2".equals(s.cursor().gen()), "LIVE on g2");
            assertEquals(Coverage.FRESH, c.source(SRC).coverage());
            LiveView.Record r = c.view.state().records().get(new LiveView.RecordKey(SRC, "g2", "urn:obs:new"));
            assertEquals(1, c.view.state().records().size(), "the old generation's records are gone");
            assertFalse(r.late(), "the old generation's frontier does not make new records late");
            assertEquals(1_000, c.view.state().viewFrontier(), "event-time state reset on the gen change");
        }
    }

    /**
     * A loopback TCP relay to {@code targetPort} that holds every connection's bytes until {@link #release}. The
     * target can be moved (a restarted provider); a connection the target refuses is dropped.
     */
    private static final class GatedRelay implements AutoCloseable {
        final ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        final CountDownLatch accepted = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final List<Socket> sockets = new CopyOnWriteArrayList<>();
        volatile int targetPort;

        GatedRelay(int targetPort) throws IOException {
            this.targetPort = targetPort;
            Thread t = new Thread(() -> {
                try {
                    while (true) {
                        Socket in = server.accept();
                        Socket out;
                        try {
                            out = new Socket(InetAddress.getLoopbackAddress(), this.targetPort);
                        } catch (IOException refused) {
                            in.close();
                            continue;
                        }
                        sockets.add(in);
                        sockets.add(out);
                        accepted.countDown();
                        pump(in, out);
                        pump(out, in);
                    }
                } catch (IOException e) {
                    // closed
                }
            }, "lv-test-relay");
            t.setDaemon(true);
            t.start();
        }

        private void pump(Socket from, Socket to) {
            Thread t = new Thread(() -> {
                byte[] buf = new byte[8192];
                try (InputStream i = from.getInputStream(); OutputStream o = to.getOutputStream()) {
                    if (!release.await(30, TimeUnit.SECONDS)) {
                        return;
                    }
                    for (int n; (n = i.read(buf)) >= 0; ) {
                        o.write(buf, 0, n);
                        o.flush();
                    }
                } catch (IOException | InterruptedException e) {
                    // either side closed
                }
            }, "lv-test-relay-pump");
            t.setDaemon(true);
            t.start();
        }

        @Override
        public void close() throws IOException {
            server.close();
            for (Socket s : sockets) {
                s.close();
            }
        }
    }

    @Test
    void unsubscribingDuringADialThatSucceedsDoesNotBlockALaterSubscribe() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults());
             GatedRelay relay = new GatedRelay(Integer.parseInt(p.address().replaceAll(".*/tcp/(\\d+)/.*", "$1")))) {
            String viaRelay = p.address().replaceFirst("/tcp/\\d+/", "/tcp/" + relay.server.getLocalPort() + "/");
            c.subscriber.subscribe(viaRelay, SRC);
            assertTrue(relay.accepted.await(30, TimeUnit.SECONDS), "the dial reached the relay");
            c.subscriber.unsubscribe(viaRelay, SRC);                 // while the dial is held in flight
            relay.release.countDown();
            LvTestHosts.Conn c1 = p.conns.poll(30, TimeUnit.SECONDS);
            assertTrue(c1 != null, "the held dial completed and opened a stream");
            c1.closed.get(30, TimeUnit.SECONDS);                     // ...which the cancelled session shut down
            assertTrue(c1.in.isEmpty(), "the cancelled session never subscribed");

            c.subscriber.subscribe(viaRelay, SRC);
            LvTestHosts.Conn c2 = p.accept();
            c2.acceptSnapshot(SRC.source(), "g1", 0);
            c2.send(snapEnd(0, 0));
            await(c, s -> s.connection() == Connection.LIVE, "LIVE after re-subscribing");
        }
    }

    @Test
    void aDialSupersededByAReSubscribeNeverBindsAndLeavesNoOrphan() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults());
             GatedRelay relay = new GatedRelay(Integer.parseInt(p.address().replaceAll(".*/tcp/(\\d+)/.*", "$1")))) {
            String viaRelay = p.address().replaceFirst("/tcp/\\d+/", "/tcp/" + relay.server.getLocalPort() + "/");
            LiveViewSubscriber sub = c.subscriber;
            sub.subscribe(viaRelay, SRC);
            LvTestHosts.await(() -> sub.dialsInFlight() == 1, 30_000, () -> "first dial in flight");
            sub.unsubscribe(viaRelay, SRC);
            sub.subscribe(viaRelay, SRC);                            // before the first dial completes
            LvTestHosts.await(() -> sub.dialsInFlight() == 2, 30_000, () -> "second dial in flight");
            relay.release.countDown();

            LvTestHosts.Conn a = p.conns.poll(30, TimeUnit.SECONDS);
            LvTestHosts.Conn b = p.conns.poll(30, TimeUnit.SECONDS);
            assertTrue(a != null && b != null, "both dials opened a stream");
            LvTestHosts.await(() -> sub.dialsInFlight() == 0, 30_000, () -> "both dials settled");
            assertEquals(1, sub.activeSessions().size(), "exactly one bound session");
            LvTestHosts.await(() -> a.closed.isDone() != b.closed.isDone(), 30_000,
                    () -> "exactly one dial-side session closed");
            LvTestHosts.Conn bound = a.closed.isDone() ? b : a;
            LvTestHosts.Conn stale = bound == a ? b : a;
            assertTrue(stale.in.isEmpty(), "the superseded session never subscribed");

            bound.subscribe = bound.next();
            assertEquals(Type.SUBSCRIBE, bound.subscribe.type);
            bound.acceptSnapshot(SRC.source(), "g1", 0);
            bound.send(snapEnd(0, 0));
            await(c, s -> s.connection() == Connection.LIVE, "LIVE");
            bound.send(rec(Type.INS, "urn:obs:1", 1, 10));
            await(c, s -> s.cursor().rev() == 1, "rev 1 applied");

            sub.unsubscribe(viaRelay, SRC);
            assertEquals("unsubscribe", bound.nextNonAck().fields.get("reason"));
            await(c, s -> s.connection() == Connection.CLOSED, "CLOSED");
            for (LvTestHosts.Conn conn : List.of(a, b)) {
                conn.send(rec(Type.INS, "urn:obs:2", 2, 20));        // nobody may still apply this
            }
            Thread.sleep(300);
            assertEquals(1, c.view.state().records().size(), "no session writes to the view after unsubscribe");
            assertEquals(1, c.source(SRC).cursor().rev());
            LvTestHosts.await(() -> sub.activeSessions().isEmpty(), 30_000, () -> "no session left in active");
        }
    }

    @Test
    void aSourceSubscribedAtOneProviderIsRefusedAtAnotherAndAnotherAddressOfTheSameProviderIsIgnored() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            String first = p.address();
            String samePeer = first.replaceFirst("/tcp/\\d+/", "/tcp/1/");
            String otherPeer = "/ip4/127.0.0.1/tcp/1/p2p/" + PeerId.random().toBase58();
            c.subscriber.subscribe(first, SRC);
            c.subscriber.subscribe(first, SRC);                      // the same subscription again: a no-op
            c.subscriber.subscribe(samePeer, SRC);                   // same provider, another address: first wins
            assertEquals(Map.of(SRC, first), c.subscriber.targets());
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> c.subscriber.subscribe(otherPeer, SRC));
            assertTrue(e.getMessage().contains("already subscribed at another provider, " + first), e.getMessage());
            assertEquals(Map.of(SRC, first), c.subscriber.targets());

            c.subscriber.unsubscribe(first, SRC);
            c.subscriber.subscribe(otherPeer, SRC);                  // free again once unsubscribed
            assertEquals(Map.of(SRC, otherPeer), c.subscriber.targets());
        }
    }

    private static int port(String address) {
        return Integer.parseInt(address.replaceAll(".*/tcp/(\\d+)/.*", "$1"));
    }

    @Test
    void aSubscribeWhileTheProviderClosesIsUnavailableAndARestartResyncs() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        PrivKey key = KeyKt.generateKeyPair(KeyType.ED25519).getFirst();
        LvTestHosts.Provider first = new LvTestHosts.Provider(limits, key);
        LvTestHosts.Provider restarted = null;
        try (LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits);
             GatedRelay relay = new GatedRelay(port(first.address()))) {
            relay.release.countDown();
            String viaRelay = first.address().replaceFirst("/tcp/\\d+/", "/tcp/" + relay.server.getLocalPort() + "/");
            first.exporter.export(SRC).insert("urn:obs:1", 10, LvFrameCodecTest.observation("urn:obs:1", 1));
            c.subscriber.subscribe(viaRelay, SRC);
            await(c, s -> s.connection() == Connection.LIVE, "LIVE on the first provider");

            first.exporter.close();   // rolling restart: CLOSE shutdown; the host still answers while it goes down
            LvTestHosts.await(() -> first.exporter.counters().getOrDefault("rejected:unavailable", 0L) >= 1, 30_000,
                    () -> "a SUBSCRIBE to the closing exporter is unavailable: " + first.exporter.counters());
            assertTrue(c.source(SRC).coverage() != Coverage.REVOKED, "not a revocation: " + c.source(SRC));
            assertEquals(1, c.view.state().records().size(), "records kept while retrying");
            first.host.stop().get(10, TimeUnit.SECONDS);

            restarted = new LvTestHosts.Provider(limits, key);       // same PeerID, new port, new generation
            LiveViewExporter.ExportHandle h = restarted.exporter.export(SRC);
            h.insert("urn:obs:2", 20, LvFrameCodecTest.observation("urn:obs:2", 2));
            relay.targetPort = port(restarted.address());            // only once it exports: else unknown-stream
            await(c, s -> s.connection() == Connection.LIVE && s.cursor() != null && h.gen().equals(s.cursor().gen()),
                    "resynced onto the restarted provider");
            assertTrue(c.source(SRC).coverage() != Coverage.REVOKED, "not REVOKED after the restart");
            assertEquals(1, c.view.state().records().size(), "the new generation's snapshot");
        } finally {
            first.host.stop().get(10, TimeUnit.SECONDS);
            if (restarted != null) {
                restarted.close();
            }
        }
    }

    @Test
    void unframableIrisAreRefusedAtSubscribeAndExport() throws Exception {
        List<SourceRef> bad = List.of(new SourceRef("urn:example:quelle-ä", SRC.stream()),
                new SourceRef(SRC.source(), "urn:s:" + "x".repeat(1100)));
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            LiveViewExporter exporter = new LiveViewExporter(LiveViewLimits.defaults(), () -> false);
            try {
                for (SourceRef src : bad) {
                    IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                            () -> c.subscriber.subscribe(p.address(), src));
                    assertTrue(e.getMessage().contains("cannot be framed"), e.getMessage());
                    assertThrows(IllegalArgumentException.class, () -> exporter.export(src), src::toString);
                }
                assertTrue(c.subscriber.targets().isEmpty());
                assertTrue(exporter.exports().isEmpty());
            } finally {
                exporter.close();
            }
        }
    }

    @Test
    void aSubscribeThatCannotBeEncodedEndsTheSessionInsteadOfHangingInAuthorising() throws Exception {
        // the longest generation whose ACCEPT still fits the header: the resume SUBSCRIBE echoing it cannot
        int len = 1_000;
        while (true) {
            try {
                LvFrame.of(Type.ACCEPT, "source", SRC.source(), "gen", "g".repeat(len), "mode", "snapshot",
                        "snapshotUpperRev", 0, "retainedFrom", 0, "scopeHash", "s1", "credit", 256).encode();
                break;
            } catch (IllegalArgumentException tooLong) {
                len--;
            }
        }
        String gen = "g".repeat(len);
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn first = p.accept();
            first.acceptSnapshot(SRC.source(), gen, 0);
            first.send(snapEnd(0, 0));
            await(c, s -> s.connection() == Connection.LIVE && s.cursor() != null, "LIVE with the long generation");
            first.close();                                           // the reconnect resumes: SUBSCRIBE cannot encode
            await(c, s -> s.counters().getOrDefault(LiveView.UNENCODABLE, 0L) == 1
                    && s.connection() == Connection.CLOSED, "ended for good, not stuck AUTHORISING");
            LvTestHosts.await(() -> c.subscriber.activeSessions().isEmpty() && c.subscriber.dialsInFlight() == 0,
                    30_000, () -> "no session left behind");
        }
    }

    @Test
    void cancellingTheInitialSetupLeavesAnEmptyUncoveredView() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn c1 = p.accept();
            c1.acceptSnapshot(SRC.source(), "g1", 2);
            c1.send(rec(Type.SNAP, "urn:obs:1", 1, 10));
            await(c, s -> s.connection() == Connection.SNAPSHOTTING, "SNAPSHOTTING");
            c.subscriber.unsubscribe(p.address(), SRC);
            assertEquals("unsubscribe", c1.nextNonAck().fields.get("reason"));
            await(c, s -> s.connection() == Connection.CLOSED, "CLOSED");
            assertTrue(c.view.state().records().isEmpty(), "no previous view, nothing half-installed");
            assertNull(c.source(SRC).cursor());
            assertNull(c.source(SRC).coverage(), "never covered: no FRESH/STALE claim is made");
            assertEquals(Long.MIN_VALUE, c.view.state().viewFrontier());
        }
    }

    /** Answer every subscriber stream at once: ACCEPT a snapshot, optionally go LIVE, then GAP; count attempts. */
    private static int attemptsAgainstAGappingProvider(LvTestHosts.FakeProvider p, LvTestHosts.Consumer c,
                                                       boolean goLiveFirst, long forMs) throws InterruptedException {
        c.subscriber.subscribe(p.address(), SRC);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(forMs);
        int attempts = 0;
        while (System.nanoTime() < deadline) {
            LvTestHosts.Conn conn = p.conns.poll(20, TimeUnit.MILLISECONDS);
            if (conn == null) {
                continue;
            }
            attempts++;
            conn.subscribe = conn.next();
            conn.acceptSnapshot(SRC.source(), "g1", 0);
            if (goLiveFirst) {
                conn.send(snapEnd(0, 0));
            }
            conn.send(LvFrame.of(Type.GAP, "fromRev", 1, "toRev", 1, "reason", "overflow"));
        }
        return attempts;
    }

    @Test
    void aProviderThatGapsRightAfterAcceptGetsOneImmediateResyncThenBackoff() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            int attempts = attemptsAgainstAGappingProvider(p, c, false, 2_000);
            // immediate, then 100, 200, 400, 800 ms: about 6 attempts in 2 s, never a snapshot storm
            assertTrue(attempts >= 2 && attempts <= 8, "attempts in 2 s: " + attempts);
        }
    }

    @Test
    void aProviderThatGapsRightAfterGoingLiveGetsOneImmediateResyncThenBackoff() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            int attempts = attemptsAgainstAGappingProvider(p, c, true, 2_000);
            assertTrue(attempts >= 2 && attempts <= 8, "a brief LIVE does not reset the backoff; attempts in 2 s: "
                    + attempts);
        }
    }

    @Test
    void aStableLivePeriodRestoresTheImmediateResync() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "200"));
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            c.subscriber.subscribe(p.address(), SRC);
            for (int i = 0; i < 6; i++) {   // immediate, then 100 .. 1 600 ms: the next backoff would be 3.2 s
                LvTestHosts.Conn conn = p.accept();
                conn.acceptSnapshot(SRC.source(), "g1", 0);
                conn.send(LvFrame.of(Type.GAP, "fromRev", 1, "toRev", 1, "reason", "overflow"));
            }
            LvTestHosts.Conn stable = p.accept();
            stable.acceptSnapshot(SRC.source(), "g1", 0);
            stable.send(snapEnd(0, 0));
            await(c, s -> s.connection() == Connection.LIVE, "LIVE");
            Thread.sleep(500);                // LIVE for longer than one heartbeat period
            long sent = System.nanoTime();
            stable.send(LvFrame.of(Type.GAP, "fromRev", 1, "toRev", 1, "reason", "overflow"));
            p.accept();
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sent);
            assertTrue(ms < 1_500, "after a stable LIVE period a gap resyncs at once again, took " + ms + " ms");
        }
    }

    /** The skolem namespace of a source as the consumer knows it (independent of LvFrame). */
    private static String skolemNs(SourceRef src) throws Exception {
        byte[] d = MessageDigest.getInstance("SHA-256")
                .digest((src.source() + "\n" + src.stream()).getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(d, 0, 16);
    }

    private static LvFrame snapNaming(String obs, long rev, String iri) {
        SimpleValueFactory vf = SimpleValueFactory.getInstance();
        Statement st = vf.createStatement(vf.createIRI(obs), vf.createIRI("urn:p:result"), vf.createIRI(iri),
                vf.createIRI("urn:g:" + obs));
        return LvFrame.withBody(Type.SNAP, List.of(st), "obs", obs, "rev", rev, "t", 1);
    }

    @Test
    void aProviderCannotForgeAnotherSourcesSkolemIris() throws Exception {
        SourceRef other = LiveViewTimeTest.B;
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn c1 = p.accept();
            c1.acceptSnapshot(SRC.source(), "g1", 1);
            // another provider's gen, rev and label, under that provider's (source, stream) namespace
            c1.send(snapNaming("urn:obs:1", 1, "urn:cqels:p2p:bnode:" + skolemNs(other) + ":g1:1:r"));
            c1.send(snapEnd(1, 1));
            assertEquals("malformed", c1.nextNonAck().fields.get("reason"));
            await(c, s -> s.counters().getOrDefault(LiveView.PROTOCOL_ERRORS, 0L) == 1, "forgery refused");
            assertTrue(c.view.state().records().isEmpty(), "nothing installed");

            LvTestHosts.Conn c2 = p.accept();   // its own namespace, gen and rev: accepted
            c2.acceptSnapshot(SRC.source(), "g1", 1);
            c2.send(snapNaming("urn:obs:1", 1, "urn:cqels:p2p:bnode:" + skolemNs(SRC) + ":g1:1:r"));
            c2.send(snapEnd(1, 1));
            await(c, s -> s.connection() == Connection.LIVE, "LIVE with its own skolem IRIs");
            assertEquals(1, c.view.state().records().size());
        }
    }

    @Test
    void unsubscribingAnUnknownTargetLeavesNoState() throws Exception {
        try (LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.unsubscribe("/ip4/127.0.0.1/tcp/1/p2p/12D3KooWD3eckifWpRn9wQpMG9R9hX3sD158z7EqHWmweQAJU5SA",
                    SRC);
            assertTrue(c.view.state().sources().isEmpty(), () -> "no source entry: " + c.view.state().sources());
        }
    }

    @Test
    void reSubscribingStartsWithAFreshBackoff() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            for (int i = 0; i < 6; i++) {   // immediate, then 100 .. 1 600 ms: the next backoff would be 3.2 s
                LvTestHosts.Conn conn = p.accept();
                conn.acceptSnapshot(SRC.source(), "g1", 0);
                conn.send(LvFrame.of(Type.GAP, "fromRev", 1, "toRev", 1, "reason", "overflow"));
            }
            p.accept();                                         // the 7th attempt, still in its handshake
            c.subscriber.unsubscribe(p.address(), SRC);
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn fresh = p.accept();
            fresh.acceptSnapshot(SRC.source(), "g1", 0);
            long sent = System.nanoTime();
            fresh.send(LvFrame.of(Type.GAP, "fromRev", 1, "toRev", 1, "reason", "overflow"));
            p.accept();
            long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - sent);
            assertTrue(ms < 1_500, "a re-subscription has its immediate resync back, took " + ms + " ms");
        }
    }

    @Test
    void anUnsubscribeBetweenADialsCurrencyCheckAndItsBindLeavesNoSession() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            CountDownLatch atProbe = new CountDownLatch(1);
            CountDownLatch release = new CountDownLatch(1);
            c.subscriber.bindProbe = () -> {
                atProbe.countDown();
                try {
                    release.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };
            c.subscriber.subscribe(p.address(), SRC);
            assertTrue(atProbe.await(30, TimeUnit.SECONDS), "the dial reached its bind");
            Thread unsubscribe = new Thread(() -> c.subscriber.unsubscribe(p.address(), SRC));
            unsubscribe.start();
            unsubscribe.join(500);   // either it returned (no barrier) or it waits for the bind
            c.subscriber.bindProbe = null;
            release.countDown();
            unsubscribe.join(10_000);
            assertFalse(unsubscribe.isAlive(), "unsubscribe returned");
            LvTestHosts.Conn conn = p.conns.poll(10, TimeUnit.SECONDS);   // drive whatever stream opened to LIVE
            if (conn != null && conn.in.poll(2, TimeUnit.SECONDS) != null) {
                conn.acceptSnapshot(SRC.source(), "g1", 0);
                conn.send(snapEnd(0, 0));
            }
            LvTestHosts.await(() -> c.subscriber.activeSessions().isEmpty(), 5_000,
                    () -> "no session outlives the unsubscribe: " + c.subscriber.activeSessions());
            assertTrue(c.source(SRC) == null || c.source(SRC).connection() != Connection.LIVE,
                    () -> "never LIVE after unsubscribe: " + c.source(SRC));
        }
    }

    @Test
    void aRelayTargetIsAttributedToTheProviderBehindTheHubNotTheHub() {
        String hub = PeerId.random().toBase58();
        String provider = PeerId.random().toBase58();
        LiveViewSubscriber.Target relayed = new LiveViewSubscriber.Target(
                "/ip4/127.0.0.1/tcp/1/p2p/" + hub + "/p2p-circuit/p2p/" + provider, SRC);
        assertEquals(provider, relayed.peer());   // a refusal through the hub is the provider's, not the hub's
        assertEquals(provider, new LiveViewSubscriber.Target("/ip4/127.0.0.1/tcp/1/p2p/" + provider, SRC).peer());
    }

    /**
     * The subscriber acknowledges every half window of record frames (SubscriberSession.onFrame), with
     * {@code n} = the frames since the last ACK: not after every frame, not only at the full window.
     */
    @Test
    void theSubscriberAcknowledgesEveryHalfWindowOfRecordFrames() throws Exception {
        try (LvTestHosts.FakeProvider p = new LvTestHosts.FakeProvider();
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LiveViewLimits.defaults())) {
            c.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.Conn conn = p.accept();
            assertEquals("256", conn.subscribe.fields.get("credit"), "the subscriber asks for its own window");
            conn.send(LvFrame.of(Type.ACCEPT, "source", SRC.source(), "gen", "g1", "mode", "snapshot",
                    "snapshotUpperRev", 0, "retainedFrom", 0, "scopeHash", "s1", "credit", 8));
            conn.send(snapEnd(0, 0));
            await(c, s -> s.connection() == Connection.LIVE, "LIVE");
            for (int rev = 1; rev <= 7; rev++) {
                conn.send(rec(Type.INS, "urn:obs:" + rev, rev, rev));
            }
            await(c, s -> s.cursor() != null && s.cursor().rev() == 7, "revision 7 applied");
            LvFrame ack = conn.next();
            assertEquals(Type.ACK, ack.type);
            assertEquals("4", ack.fields.get("n"), "one ACK after half the granted window of 8");
            assertNull(conn.in.poll(300, TimeUnit.MILLISECONDS), "frames 5 to 7 are not acknowledged yet");
            conn.send(rec(Type.INS, "urn:obs:8", 8, 8));
            ack = conn.next();
            assertEquals(Type.ACK, ack.type);
            assertEquals("4", ack.fields.get("n"), "the next ACK at the next half window");
        }
    }
}
