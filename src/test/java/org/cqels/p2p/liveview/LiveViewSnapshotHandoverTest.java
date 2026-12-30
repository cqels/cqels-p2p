package org.cqels.p2p.liveview;

import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter.ExportHandle;
import org.cqels.p2p.liveview.check.Recorded;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Snapshot/live handover over two loopback hosts: 1 000 updates race the snapshot of 1 000 records; a
 * consumer cancels a resync snapshot at a seeded point; every 5 ms sample of the view equals the checker's
 * view at the sample's cursor revision — the view never shows a half-installed snapshot — and the resync
 * withdraws records absent from the new snapshot.
 */
@Timeout(120)
class LiveViewSnapshotHandoverTest {

    static final SourceRef SRC = LiveViewIdentityTest.SRC;

    /** Samples the view every 5 ms under {@code opLock}, so every op it can observe is already recorded. */
    private static final class Sampler implements AutoCloseable {
        final List<Throwable> failures = new CopyOnWriteArrayList<>();
        final AtomicInteger samples = new AtomicInteger();
        final AtomicBoolean running = new AtomicBoolean(true);
        final Thread thread;

        Sampler(LiveView view, ReferenceChecker checker, Object opLock) {
            thread = new Thread(() -> {
                while (running.get()) {
                    LiveView.State s;
                    synchronized (opLock) {
                        s = view.state();
                    }
                    try {
                        checker.assertPrefixConsistent(s);
                    } catch (Throwable t) {
                        failures.add(t);
                    }
                    samples.incrementAndGet();
                    try {
                        Thread.sleep(5);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            }, "lv-sampler");
            thread.start();
        }

        @Override
        public void close() throws InterruptedException {
            running.set(false);
            thread.join(10_000);
            assertTrue(failures.isEmpty(), () -> "half-installed view observed: " + failures.get(0));
        }
    }

    private static void preload(Recorded r, int n) {
        for (int i = 0; i < n; i++) {
            r.insert("urn:obs:yard-A:" + i, 1_000L + i, LvFrameCodecTest.observation("urn:obs:yard-A:" + i, i));
        }
    }

    private static void randomOp(Recorded r, Random rnd, int n, Object opLock) {
        String obs = "urn:obs:yard-A:" + rnd.nextInt(n);
        synchronized (opLock) {
            ExportHandle h = r.handle();
            long t = 10_000L + h.rev();
            try {
                if (rnd.nextInt(5) == 0) {
                    r.withdraw(obs);
                } else {
                    r.replace(obs, t, LvFrameCodecTest.observation(obs, (int) h.rev()));
                }
            } catch (IllegalArgumentException absent) {
                r.insert(obs, t, LvFrameCodecTest.observation(obs, -1));
            }
        }
    }

    private static void awaitCaughtUp(LvTestHosts.Consumer c, ExportHandle h) throws InterruptedException {
        LvTestHosts.await(() -> {
            LiveView.SourceState s = c.source(SRC);
            return s != null && s.connection() == Connection.LIVE && s.cursor() != null
                    && s.cursor().rev() == h.rev();
        }, 60_000, () -> "consumer at rev " + h.rev() + ": " + c.source(SRC));
    }

    @Test
    void concurrentUpdatesDuringTheSnapshotConvergeToTheChecker() throws Exception {
        // A small credit window paces the snapshot by ACK round trips, so it is still streaming when the
        // writer — gated on SNAPSHOTTING — starts.
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_CREDIT_WINDOW", "4"));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        Object opLock = new Object();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), checker);
            preload(r, 1_000);
            try (Sampler sampler = new Sampler(c.view, checker, opLock)) {
                c.subscriber.subscribe(p.address(), SRC);
                LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.SNAPSHOTTING,
                        30_000, () -> "SNAPSHOTTING");
                Random rnd = new Random(4);
                for (int i = 0; i < 1_000; i++) {
                    randomOp(r, rnd, 1_000, opLock);
                }
                awaitCaughtUp(c, r.handle());
                assertTrue(sampler.samples.get() > 0);
            }
            checker.assertInvariants(c.view.state());
            assertEquals(2_000, r.handle().rev());
            assertTrue(c.source(SRC).counters().getOrDefault(LiveView.BUFFERED_DURING_SNAPSHOT, 0L) > 0,
                    () -> "updates raced the snapshot: " + c.source(SRC).counters());
        }
    }

    @Test
    void cancelledResyncSnapshotLeavesThePreviousViewAndTheResyncWithdrawsAbsentRecords() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_RETAIN_REVS", "10"));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        Object opLock = new Object();
        Random rnd = new Random(533);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            Recorded r = new Recorded(p.exporter.export(SRC), checker);
            preload(r, 20_000);   // large enough that the resync snapshot is still streaming when cancelled
            try (Sampler sampler = new Sampler(c.view, checker, opLock)) {
                c.subscriber.subscribe(p.address(), SRC);
                awaitCaughtUp(c, r.handle());
                long r0 = r.handle().rev();

                c.subscriber.unsubscribe(p.address(), SRC);
                LvTestHosts.await(() -> c.source(SRC).connection() == Connection.CLOSED, 10_000, () -> "CLOSED");
                synchronized (opLock) {
                    r.withdraw("urn:obs:yard-A:5");
                }
                for (int i = 0; i < 20; i++) {   // beyond RETAIN_REVS=10: resume is impossible
                    randomOp(r, rnd, 20_000, opLock);
                }
                Map<LiveView.RecordKey, LiveView.Record> before = c.view.state().records();
                assertTrue(before.keySet().stream().anyMatch(k -> k.obs().equals("urn:obs:yard-A:5")),
                        "the consumer still holds urn:obs:yard-A:5, withdrawn while it was away");
                assertEquals(r0, c.source(SRC).cursor().rev());

                c.subscriber.subscribe(p.address(), SRC);
                LvTestHosts.await(() -> c.source(SRC).connection() == Connection.SNAPSHOTTING, 30_000,
                        () -> "SNAPSHOTTING: " + c.source(SRC));
                Thread.sleep(rnd.nextInt(5));   // seeded cancellation point inside the snapshot
                c.subscriber.unsubscribe(p.address(), SRC);
                LvTestHosts.await(() -> c.source(SRC).connection() == Connection.CLOSED, 10_000, () -> "CLOSED");
                assertEquals(before, c.view.state().records(),
                        "a cancelled snapshot discards its side build: the previous view is untouched");
                assertTrue(c.source(SRC).counters().getOrDefault(LiveView.RESYNCS, 0L) >= 1,
                        "the history-unavailable resync is counted");

                c.subscriber.subscribe(p.address(), SRC);
                awaitCaughtUp(c, r.handle());
            }
            checker.record(new ReferenceChecker.Resync(SRC, "history-unavailable"));
            checker.assertInvariants(c.view.state());
            assertFalse(checker.expectedFinal().keySet().stream().anyMatch(k -> k.obs().equals("urn:obs:yard-A:5")),
                    "seed 533: no later op re-inserts urn:obs:yard-A:5");
            assertFalse(c.view.state().records().keySet().stream().anyMatch(k -> k.obs().equals("urn:obs:yard-A:5")),
                    "the resync withdrew the record absent from the new snapshot");
        }
    }
}
