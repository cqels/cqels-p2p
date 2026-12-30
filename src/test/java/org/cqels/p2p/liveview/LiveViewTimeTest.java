package org.cqels.p2p.liveview;

import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.RecordKey;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.cqels.p2p.liveview.check.Recorded;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.eclipse.rdf4j.model.Statement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Event time at the projection layer: correction of value and of event time, withdrawal, late marking,
 * frontier-driven expiry, the min-over-sources view frontier, and STALE after missed heartbeats; over the wire,
 * FRONTIER heartbeats keep a source FRESH and a lost provider leaves its records in place, marked STALE.
 */
@Timeout(60)
class LiveViewTimeTest {

    static final SourceRef A = LiveViewIdentityTest.SRC;
    static final SourceRef B = new SourceRef("urn:example:source:yard-B", "urn:example:source:yard-B/hw");
    static final LiveViewLimits LIMITS = LiveViewLimits.fromEnv(Map.of(
            "CQELS_P2P_LV_RANGE_MS", "10000", "CQELS_P2P_LV_LATENESS_MS", "1000",
            "CQELS_P2P_LV_HEARTBEAT_MS", "100")::get);

    private final ReferenceChecker checker = new ReferenceChecker(10_000, 1_000);
    private final LiveView view = new LiveView(LIMITS, null);

    private void op(SourceRef src, String type, String obs, long rev, long t, int value) {
        List<Statement> st = type.equals("WDR") ? List.of() : LvFrameCodecTest.observation(obs, value);
        checker.record(new ReferenceChecker.Op(src, "g1", type, obs, rev, t, st));
        view.apply(src, "g1", Type.valueOf(type), obs, rev, t, st);
    }

    private void frontier(SourceRef src, long rev, long t) {
        checker.record(new ReferenceChecker.Frontier(src, rev, t));
        view.frontier(src, t);
    }

    private LiveView.Record rec(SourceRef src, String obs) {
        return view.state().records().get(new RecordKey(src, "g1", obs));
    }

    @Test
    void correctionsWithdrawalLatenessAndExpiry() {
        view.install(A, "g1", "h", 0, List.of());
        op(A, "INS", "urn:obs:1", 1, 5_000, 10);
        op(A, "REP", "urn:obs:1", 2, 5_000, 11);                 // value correction
        assertEquals(2, rec(A, "urn:obs:1").rev());
        checker.assertInvariants(view.state());

        op(A, "INS", "urn:obs:2", 3, 20_000, 1);
        op(A, "REP", "urn:obs:2", 4, 21_000, 2);                 // event-time correction: whole-record replace
        assertEquals(21_000, rec(A, "urn:obs:2").eventTime());
        assertEquals(null, rec(A, "urn:obs:1"), "expired: obs:1@5 s < frontier 21 s − 1 s lateness − 10 s range");
        checker.assertInvariants(view.state());

        op(A, "INS", "urn:obs:3", 5, 22_000, 3);
        op(A, "WDR", "urn:obs:3", 6, 22_000, 0);
        assertEquals(null, rec(A, "urn:obs:3"), "withdrawn ⇒ absent (I5)");

        op(A, "INS", "urn:obs:late", 7, 19_000, 4);              // behind frontier 22 s − 1 s
        assertTrue(rec(A, "urn:obs:late").late(), "accepted, marked late");
        assertEquals(1L, view.state().sources().get(A).counters().get(LiveView.LATE));
        checker.assertInvariants(view.state());

        frontier(A, 7, 40_000);                                  // idle advancement by heartbeat
        assertEquals(39_000, view.state().viewFrontier());
        assertFalse(view.state().records().containsKey(new RecordKey(A, "g1", "urn:obs:2")),
                "expired by frontier: 21 s < 39 s − 10 s");
        assertTrue(view.state().sources().get(A).counters().get(LiveView.EXPIRED) >= 3);
        checker.assertInvariants(view.state());
    }

    @Test
    void aReplaceThatMovesTheEventTimeOutOfTheWindowRemovesTheRecord() {
        view.install(A, "g1", "h", 0, List.of());
        frontier(A, 0, 30_000);                                  // cutoff 30 s − 1 s − 10 s = 19 s
        op(A, "INS", "urn:obs:m", 1, 25_000, 1);
        assertTrue(rec(A, "urn:obs:m") != null, "inside the window");
        op(A, "REP", "urn:obs:m", 2, 15_000, 2);                 // corrected to an earlier time, outside it
        assertEquals(null, rec(A, "urn:obs:m"), "moved out of the window: removed from the view");
        assertEquals(1L, view.state().sources().get(A).counters().get(LiveView.EXPIRED));
        checker.assertInvariants(view.state());
        op(A, "REP", "urn:obs:m", 3, 29_000, 3);                 // and back in
        assertEquals(3, rec(A, "urn:obs:m").rev());
        checker.assertInvariants(view.state());
    }

    @Test
    void aFrontierThatRetreatsWithANewGenerationStillExpiresOnTheNextAdvance() {
        LiveViewLimits limits = LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_RANGE_MS", "10000")::get);
        LiveView v = new LiveView(limits, null);
        v.install(A, "g1", "h", 0, List.of());
        v.apply(A, "g1", Type.INS, "urn:obs:old", 1, 100_000, LvFrameCodecTest.observation("urn:obs:old", 1));
        v.frontier(A, 100_000);                                  // cutoff 90 s

        // the new generation alone is what the view must now hold: the checker sees only g2
        ReferenceChecker g2 = new ReferenceChecker(10_000, 0);
        List<Statement> snap = LvFrameCodecTest.observation("urn:obs:s", 2);
        g2.record(new ReferenceChecker.Op(A, "g2", "INS", "urn:obs:s", 1, 20_000, snap));
        v.install(A, "g2", "h", 1, List.of(new LiveView.Record(new RecordKey(A, "g2", "urn:obs:s"), 1, 20_000,
                snap, false)));                                  // the frontier retreats to 20 s
        assertEquals(20_000, v.state().viewFrontier());
        g2.assertInvariants(v.state());

        List<Statement> st = LvFrameCodecTest.observation("urn:obs:n", 3);
        g2.record(new ReferenceChecker.Op(A, "g2", "INS", "urn:obs:n", 2, 75_000, st));
        v.apply(A, "g2", Type.INS, "urn:obs:n", 2, 75_000, st);
        g2.record(new ReferenceChecker.Frontier(A, 2, 80_000));
        v.frontier(A, 80_000);                                   // cutoff 70 s, below the old 90 s
        assertFalse(v.state().records().containsKey(new RecordKey(A, "g2", "urn:obs:s")),
                "expired: 20 s < 80 s − 10 s, although the old generation's cutoff was higher");
        assertTrue(v.state().records().containsKey(new RecordKey(A, "g2", "urn:obs:n")));
        g2.assertInvariants(v.state());
    }

    @Test
    void restoringAMultiSourceCheckpointSourceBySourceKeepsEverySavedRecord() {
        LiveViewLimits limits = LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_RANGE_MS", "10000")::get);
        LiveView v = new LiveView(limits, null);
        LiveView.Record a0 = new LiveView.Record(new RecordKey(A, "g", "urn:obs:a0"), 1, 0,
                LvFrameCodecTest.observation("urn:obs:a0", 1), false);
        LiveView.Record a1 = new LiveView.Record(new RecordKey(A, "g", "urn:obs:a1"), 2, 100_000,
                LvFrameCodecTest.observation("urn:obs:a1", 2), false);
        LiveView.Record b0 = new LiveView.Record(new RecordKey(B, "g", "urn:obs:b0"), 1, 0,
                LvFrameCodecTest.observation("urn:obs:b0", 3), false);

        // A first: alone, its frontier (100 s) would put a0 below the cutoff, though B holds the saved one at 0
        assertTrue(v.restore(A, new LiveView.Cursor("g", 2, "h"), List.of(a0, a1)));
        assertTrue(v.restore(B, new LiveView.Cursor("g", 1, "h"), List.of(b0)));
        assertEquals(0, v.state().viewFrontier());
        assertTrue(v.state().records().containsKey(a0.key()), "a0 is in the saved window: " + v.state().records());

        v.frontier(B, 0);                                        // the next update expires against it: a0 stays
        assertEquals(3, v.state().records().size());
        v.frontier(B, 100_000);                                  // cutoff 90 s: expiry resumes
        assertFalse(v.state().records().containsKey(a0.key()));
        assertFalse(v.state().records().containsKey(b0.key()));
        assertTrue(v.state().records().containsKey(a1.key()));
    }

    @Test
    void aFrontierAtLongMaxValueIsAFrontierAndExpiresTheView() {
        LiveViewLimits limits = LiveViewLimits.fromEnv(Map.of(
                "CQELS_P2P_LV_RANGE_MS", "10000", "CQELS_P2P_LV_LATENESS_MS", "0")::get);
        LiveView v = new LiveView(limits, null);
        v.install(A, "g1", "h", 0, List.of());
        v.apply(A, "g1", Type.INS, "urn:obs:1", 1, 5_000, LvFrameCodecTest.observation("urn:obs:1", 1));
        v.frontier(A, Long.MAX_VALUE);
        assertEquals(Long.MAX_VALUE, v.state().viewFrontier(), "not mistaken for 'no participating source'");
        assertTrue(v.state().records().isEmpty(), "the expiry scan ran: t = 5 s is below MAX − 10 s");
        assertEquals(1L, v.state().sources().get(A).counters().get(LiveView.EXPIRED));
    }

    @Test
    void viewFrontierIsTheMinimumOverCoveredSourcesAndStalenessIsVisible() {
        view.install(A, "g1", "h", 0, List.of());
        view.install(B, "g1", "h", 0, List.of());
        op(A, "INS", "urn:obs:a", 1, 50_000, 1);
        op(B, "INS", "urn:obs:b", 1, 30_000, 1);
        frontier(B, 1, 31_000);
        assertEquals(30_000, view.state().viewFrontier(), "min(50 s, 31 s) − 1 s lateness");
        checker.assertInvariants(view.state());

        view.checkStale(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(301));
        assertEquals(Coverage.STALE, view.state().sources().get(A).coverage(), "3 missed 100 ms heartbeats");
        assertEquals(30_000, view.state().viewFrontier(), "a STALE source still holds the frontier back");
        frontier(A, 1, 51_000);
        assertEquals(Coverage.FRESH, view.state().sources().get(A).coverage(), "FRESH again via a heartbeat");
    }

    @Test
    void aSnapshotAfterTheLatestRecordWasWithdrawnKeepsTheProvidersFrontier() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_RANGE_MS", "10000",
                "CQELS_P2P_LV_HEARTBEAT_MS", "50"));
        ReferenceChecker wire = new ReferenceChecker(10_000, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer resumed = new LvTestHosts.Consumer(limits);
             LvTestHosts.Consumer fresh = new LvTestHosts.Consumer(limits)) {
            Recorded r = new Recorded(p.exporter.export(A), wire);
            r.insert("urn:obs:A", 20_000, LvFrameCodecTest.observation("urn:obs:A", 1));
            resumed.subscriber.subscribe(p.address(), A);
            LvTestHosts.await(() -> resumed.source(A) != null && resumed.source(A).connection() == Connection.LIVE,
                    30_000, () -> "LIVE: " + resumed.source(A));
            resumed.subscriber.unsubscribe(p.address(), A);
            LvTestHosts.await(() -> resumed.source(A).connection() == Connection.CLOSED, 30_000, () -> "CLOSED");

            r.insert("urn:obs:B", 100_000, LvFrameCodecTest.observation("urn:obs:B", 2));
            r.withdraw("urn:obs:B");                                 // the snapshot alone now says t ≤ 20 s

            fresh.subscriber.subscribe(p.address(), A);
            resumed.subscriber.subscribe(p.address(), A);            // resumes from rev 1: sees INS B, WDR B
            for (LvTestHosts.Consumer c : List.of(fresh, resumed)) {
                LvTestHosts.await(() -> c.source(A) != null && c.source(A).connection() == Connection.LIVE
                        && c.source(A).cursor().rev() == r.handle().rev(), 30_000, () -> "LIVE: " + c.source(A));
                assertEquals(100_000, c.view.state().viewFrontier(), "the provider's high-watermark, via tmax");
                assertTrue(c.view.state().records().isEmpty(), "A expired: 20 s < 100 s − 10 s");
                wire.assertInvariants(c.view.state());
            }
            Thread.sleep(200);                                       // heartbeats carry the high-watermark too
            assertEquals(100_000, fresh.view.state().viewFrontier());
            assertEquals(fresh.view.state().viewFrontier(), resumed.view.state().viewFrontier());
        }
    }

    @Test
    void heartbeatsKeepTheSourceFreshAndADisconnectionLeavesRecordsStale() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "50"));
        ReferenceChecker wire = new ReferenceChecker(0, 0);
        LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits);
        try {
            LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
            Recorded r = new Recorded(p.exporter.export(A), wire);
            try {
                r.insert("urn:obs:1", 5_000, LvFrameCodecTest.observation("urn:obs:1", 1));
                c.subscriber.subscribe(p.address(), A);
                LvTestHosts.await(() -> c.source(A) != null && c.source(A).connection() == Connection.LIVE,
                        30_000, () -> "LIVE: " + c.source(A));
                Thread.sleep(400);   // > 3 × 50 ms: only the heartbeats keep it FRESH
                assertEquals(Coverage.FRESH, c.source(A).coverage(), "FRESH via heartbeats");
                r.frontier(99_000);
                LvTestHosts.await(() -> c.view.state().viewFrontier() == 99_000, 10_000,
                        () -> "provider frontier: " + c.view.state().viewFrontier());
                wire.assertInvariants(c.view.state());
            } finally {
                p.close();
            }
            LvTestHosts.await(() -> c.source(A).coverage() == Coverage.STALE, 10_000, () -> "STALE: " + c.source(A));
            assertTrue(c.source(A).connection() != Connection.LIVE);
            assertEquals(1, c.view.state().records().size(), "disconnection is not evidence: records stay");
        } finally {
            c.close();
        }
    }

    @Test
    void anEventTimeNearLongMinValueDoesNotWrapTheExpiryCutoff() {
        LiveViewLimits noLateness = LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_RANGE_MS", "10000")::get);
        for (LiveViewLimits limits : List.of(LIMITS, noLateness)) {
            LiveView v = new LiveView(limits, null);
            v.install(A, "g1", "h", 0, List.of());
            v.apply(A, "g1", Type.INS, "urn:obs:min", 1, Long.MIN_VALUE + 1,
                    LvFrameCodecTest.observation("urn:obs:min", 1));
            assertTrue(v.state().records().containsKey(new RecordKey(A, "g1", "urn:obs:min")),
                    "nothing lies below Long.MIN_VALUE: the record stays (lateness " + limits.latenessMs() + ")");
            assertEquals(0L, v.state().sources().get(A).counters().getOrDefault(LiveView.EXPIRED, 0L));
        }
    }

    @Test
    void aSnapshotOfAnotherScopeExpiresAsItWouldForAFreshConsumer() {
        LiveViewLimits limits = LiveViewLimits.fromEnv(Map.of(
                "CQELS_P2P_LV_RANGE_MS", "10", "CQELS_P2P_LV_LATENESS_MS", "0")::get);
        LiveView.Record a = new LiveView.Record(new RecordKey(A, "g1", "urn:obs:a"), 1, 20,
                LvFrameCodecTest.observation("urn:obs:a", 1), false);
        LiveView.Record b = new LiveView.Record(new RecordKey(A, "g1", "urn:obs:b"), 2, 100,
                LvFrameCodecTest.observation("urn:obs:b", 2), false);
        LiveView connected = new LiveView(limits, null);
        assertTrue(connected.install(A, "g1", "wide", 2, List.of(a, b), 100));
        assertFalse(connected.state().records().containsKey(a.key()), "the wide scope's frontier 100 expires t=20");

        // B is revoked: the provider rebuilds the role's scope with A alone, its newest event time 20
        LiveView.Record a1 = new LiveView.Record(new RecordKey(A, "g1", "urn:obs:a"), 1, 20,
                LvFrameCodecTest.observation("urn:obs:a", 1), false);
        LiveView fresh = new LiveView(limits, null);
        assertTrue(fresh.install(A, "g1", "narrow", 1, List.of(a1), 20));
        assertTrue(connected.install(A, "g1", "narrow", 1, List.of(a1), 20));
        assertEquals(fresh.state().records().keySet(), connected.state().records().keySet(),
                "the consumer that saw the wide scope holds what a fresh one holds");
        assertTrue(connected.state().records().containsKey(a1.key()), "t=20 is inside the narrow scope's window");
        connected.frontier(A, 20);
        assertTrue(connected.state().records().containsKey(a1.key()), "a heartbeat at the scope's own tmax keeps it");
    }

    @Test
    void aSnapshotInstallAppliesLatenessBeforeTheRange() {
        LiveViewLimits limits = LiveViewLimits.fromEnv(Map.of(
                "CQELS_P2P_LV_RANGE_MS", "10", "CQELS_P2P_LV_LATENESS_MS", "20")::get);
        LiveView v = new LiveView(limits, null);
        LiveView.Record keep = new LiveView.Record(new RecordKey(A, "g1", "urn:obs:85"), 1, 85,
                LvFrameCodecTest.observation("urn:obs:85", 1), false);
        LiveView.Record drop = new LiveView.Record(new RecordKey(A, "g1", "urn:obs:65"), 2, 65,
                LvFrameCodecTest.observation("urn:obs:65", 2), false);
        assertTrue(v.install(A, "g1", "h", 2, List.of(keep, drop), 100));
        assertTrue(v.state().records().containsKey(keep.key()),
                "t=85 stays: cutoff = tmax 100 - lateness 20 - range 10 = 70");
        assertFalse(v.state().records().containsKey(drop.key()), "t=65 < cutoff 70 expires");
    }

    @Test
    void aHeartbeatBeforeAnyExplicitFrontierDoesNotAdvertiseTimeZero() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_RANGE_MS", "10",
                "CQELS_P2P_LV_LATENESS_MS", "0", "CQELS_P2P_LV_HEARTBEAT_MS", "50"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            Recorded r = new Recorded(p.exporter.export(A), new ReferenceChecker(10, 0));
            r.insert("urn:obs:neg", -100, LvFrameCodecTest.observation("urn:obs:neg", 1));
            c.subscriber.subscribe(p.address(), A);
            LvTestHosts.await(() -> c.source(A) != null && c.source(A).connection() == Connection.LIVE,
                    30_000, () -> "LIVE: " + c.source(A));
            Thread.sleep(400);                                       // several heartbeats, no frontier() call
            assertEquals(-100, c.source(A).frontier(), "source frontier stays at the record's time, not 0");
            assertEquals(1, c.view.state().records().size(), "the record is not expired by a time-zero heartbeat");
        }
    }

    /** Regression guard (restores coverage dropped in a rebase): an empty stream has no frontier to advertise. */
    @Test
    void aNeverWrittenStreamAdvertisesNoFrontierNotTimeZero() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_RANGE_MS", "10",
                "CQELS_P2P_LV_LATENESS_MS", "0", "CQELS_P2P_LV_HEARTBEAT_MS", "50"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            p.exporter.export(A);                                    // exported, never written, no frontier()
            c.subscriber.subscribe(p.address(), A);
            LvTestHosts.await(() -> c.source(A) != null && c.source(A).connection() == Connection.LIVE,
                    30_000, () -> "LIVE: " + c.source(A));
            Thread.sleep(400);                                       // several heartbeats on the empty stream
            assertEquals(Long.MIN_VALUE, c.source(A).frontier(), "no time-zero heartbeat on an empty stream");
            assertTrue(c.view.state().records().isEmpty());
        }
    }
}
