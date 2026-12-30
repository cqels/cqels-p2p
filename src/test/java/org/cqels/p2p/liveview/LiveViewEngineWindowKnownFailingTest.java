package org.cqels.p2p.liveview;

import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;
import org.cqels.engine.QueryResultListener;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A known gap: a CQELS-QL {@code RANGE … COUNT} query over the engine-bridge stream
 * after INS(o1, t=5 s) then REP(o1, t=5 s) with a new value. The correct answer is exactly one binding for o1;
 * the engine cannot retract a pushed element by identity, so the bridge stream is append-only and the query
 * counts 2 today. The correct expectation stays {@code @Disabled} until the engine can retract one; the
 * enabled characterisation pins today's 2 so the gap stays visible (and flags the day it closes).
 */
@Timeout(60)
class LiveViewEngineWindowKnownFailingTest {

    static final SourceRef SRC = LiveViewIdentityTest.SRC;
    static final String STREAM = LiveView.engineStreamName(SRC.stream());

    /** INS then REP of o1 through the projection's engine bridge; returns the query's last COUNT. */
    private static long countAfterCorrection(LiveView[] viewOut) throws Exception {
        assertEquals("lv_hw", STREAM, "the bridge stream is a CQELS-QL identifier");
        CQELSEngine engine = CQELSEngine.builder().id("lv-correction").withMemoryStore().build();
        try {
            LiveView view = new LiveView(LiveViewLimits.defaults(), engine);
            viewOut[0] = view;
            view.createBridgeStream(SRC.stream());   // as P2pService.start does: the query needs the stream
            List<Map<String, Object>> rows = new CopyOnWriteArrayList<>();
            AtomicReference<Throwable> error = new AtomicReference<>();
            CountDownLatch completed = new CountDownLatch(1);
            engine.registerCqelsQuery("REGISTER QUERY correction AS\nSELECT (COUNT(?o) AS ?n)\nFROM STREAM " + STREAM
                    + " [RANGE 10s]\nWHERE {\nSTREAM " + STREAM + " { ?o <http://www.w3.org/ns/sosa/hasSimpleResult> ?v . }\n}",
                    new QueryResultListener<>() {
                        @Override public void onResult(Map<String, Object> r) { rows.add(r); }
                        @Override public void onError(Throwable t) { error.set(t); completed.countDown(); }
                        @Override public void onComplete() { completed.countDown(); }
                    });
            engine.start();

            view.install(SRC, "g1", "h", 0, List.of());
            view.apply(SRC, "g1", Type.INS, "urn:obs:o1", 1, 5_000, LvFrameCodecTest.observation("urn:obs:o1", 1));
            view.apply(SRC, "g1", Type.REP, "urn:obs:o1", 2, 5_000, LvFrameCodecTest.observation("urn:obs:o1", 2));
            DataStream stream = engine.getStream(STREAM);
            assertNotNull(stream, "the bridge created " + STREAM);
            stream.complete();

            assertTrue(completed.await(30, TimeUnit.SECONDS), "the query completes with its stream");
            assertNull(error.get(), () -> "query failed: " + error.get());
            assertFalse(rows.isEmpty(), "the aggregate emits at least one row");
            return Long.parseLong(String.valueOf(rows.get(rows.size() - 1).get("n")));
        } finally {
            engine.close();
        }
    }

    @Test
    @Disabled("known failing until the engine can retract an element by identity: the bridge stream is append-only, "
            + "so a REP is a second element and RANGE … COUNT returns 2, not 1")
    void aCorrectionIsCountedOnceInAWindow() throws Exception {
        assertEquals(1, countAfterCorrection(new LiveView[1]));
    }

    @Test
    void characterisationTodayAWindowCountsTheSupersededRecordToo() throws Exception {
        LiveView[] view = new LiveView[1];
        assertEquals(2, countAfterCorrection(view),
                "today: both the INS and its REP are in the window (no engine retraction by identity). "
                        + "If this now returns 1, the engine retracts: enable aCorrectionIsCountedOnceInAWindow.");
        assertEquals(1, view[0].state().records().size(), "the projection holds o1 once");
        assertEquals(2, view[0].state().records().values().iterator().next().rev(), "at the REP's revision");
    }
}
