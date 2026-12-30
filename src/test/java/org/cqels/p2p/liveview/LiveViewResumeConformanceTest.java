package org.cqels.p2p.liveview;

import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.Cursor;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.check.Recorded;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Resuming after a partition and after a consumer restart, on loopback hosts. A partition is the consumer's stream going down
 * (unsubscribe) while the provider keeps writing, then coming back (subscribe): resuming at a revision the
 * provider still retains ({@code ≥ retainedFrom}) replays the missed revisions; resuming below it is
 * {@code REJECT history-unavailable} and a fresh snapshot. A consumer restarted from a saved
 * {@code (gen, rev, scopeHash)} checkpoint resumes instead of re-snapshotting. The {@link ReferenceChecker}
 * checks every outcome.
 */
@Timeout(120)
class LiveViewResumeConformanceTest {

    static final SourceRef SRC = LiveViewIdentityTest.SRC;
    private static final LiveViewLimits LIMITS = LvTestHosts.limits(Map.of("CQELS_P2P_LV_RETAIN_REVS", "8",
            "CQELS_P2P_LV_HEARTBEAT_MS", "200", "CQELS_P2P_LV_STALE_MISSES", "25"));

    private static void awaitCaughtUp(LvTestHosts.Consumer c, LiveViewExporter.ExportHandle h, String what)
            throws InterruptedException {
        LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.LIVE
                && c.source(SRC).cursor() != null && c.source(SRC).cursor().rev() == h.rev(), 30_000,
                () -> what + ": " + c.source(SRC));
    }

    private static long counter(LvTestHosts.Consumer c, String name) {
        return c.source(SRC).counters().getOrDefault(name, 0L);
    }

    private static void write(Recorded r, int from, int to) {
        for (int i = from; i <= to; i++) {
            if (i % 3 == 0) {
                r.replace("urn:obs:" + (i - 1), 100L * i, LvFrameCodecTest.observation("urn:obs:" + (i - 1), i));
            } else {
                r.insert("urn:obs:" + i, 100L * i, LvFrameCodecTest.observation("urn:obs:" + i, i));
            }
        }
    }

    @Test
    void c8PartitionResumesWithinRetainedHistoryAndResnapshotsBelowIt() throws Exception {
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LIMITS)) {
            Recorded r = new Recorded(p.exporter.export(SRC), checker);
            write(r, 1, 3);
            c.subscriber.subscribe(p.address(), SRC);
            awaitCaughtUp(c, r.handle(), "first snapshot");

            // partition inside the retained window: the missed revisions are replayed
            c.subscriber.unsubscribe(p.address(), SRC);
            checker.record(new ReferenceChecker.Link(SRC, false));
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.CLOSED, 30_000, () -> "partitioned");
            long cut = c.source(SRC).cursor().rev();
            write(r, 4, 8);
            assertTrue(cut >= r.handle().retainedFrom(), "resume point still retained");
            c.subscriber.subscribe(p.address(), SRC);
            checker.record(new ReferenceChecker.Link(SRC, true));
            awaitCaughtUp(c, r.handle(), "resumed");
            assertEquals(1, counter(c, LiveView.RESUMES));
            assertEquals(0, counter(c, LiveView.REJECTS));
            checker.assertInvariants(c.view.state());

            // partition past the retained window: REJECT history-unavailable, then a fresh snapshot
            c.subscriber.unsubscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.CLOSED, 30_000, () -> "partitioned again");
            long cut2 = c.source(SRC).cursor().rev();
            write(r, 9, 20);
            assertTrue(cut2 < r.handle().retainedFrom(), "resume point no longer retained");
            c.subscriber.subscribe(p.address(), SRC);
            checker.record(new ReferenceChecker.Resync(SRC, "history-unavailable"));
            awaitCaughtUp(c, r.handle(), "re-snapshotted");
            assertEquals(1, counter(c, LiveView.RESUMES), "no second resume");
            assertEquals(1, counter(c, LiveView.REJECTS));
            assertEquals(Coverage.FRESH, c.source(SRC).coverage());
            checker.assertInvariants(c.view.state());
            checker.assertPrefixConsistent(c.view.state());
        }
    }

    @Test
    void c9ConsumerRestartResumesFromASavedCheckpoint() throws Exception {
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS)) {
            Recorded r = new Recorded(p.exporter.export(SRC), checker);
            write(r, 1, 4);
            Cursor checkpoint;
            List<LiveView.Record> saved;
            try (LvTestHosts.Consumer c1 = new LvTestHosts.Consumer(LIMITS)) {
                c1.subscriber.subscribe(p.address(), SRC);
                awaitCaughtUp(c1, r.handle(), "first consumer");
                LiveView.State s = c1.view.state();
                checkpoint = s.sources().get(SRC).cursor();
                saved = s.records().values().stream().filter(x -> x.key().src().equals(SRC)).toList();
            }
            assertEquals(r.handle().gen(), checkpoint.gen());
            write(r, 5, 7);   // while no consumer runs

            try (LvTestHosts.Consumer c2 = new LvTestHosts.Consumer(LIMITS)) {
                assertTrue(c2.view.restore(SRC, checkpoint, saved));
                assertEquals(Coverage.STALE, c2.source(SRC).coverage(), "restored, not yet heard from");
                c2.subscriber.subscribe(p.address(), SRC);
                awaitCaughtUp(c2, r.handle(), "restarted consumer");
                assertEquals(1, counter(c2, LiveView.RESUMES), "resumed from the checkpoint, no fresh snapshot");
                assertEquals(0, counter(c2, LiveView.REJECTS));
                LvTestHosts.await(() -> c2.source(SRC).coverage() == Coverage.FRESH, 30_000,
                        () -> "FRESH after a heartbeat: " + c2.source(SRC));
                checker.assertInvariants(c2.view.state());
            }
        }
    }
}
