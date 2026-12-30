package org.cqels.p2p.liveview;

import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;
import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.Outcome;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.cqels.stream.codec.RdfMessageCodec;
import org.eclipse.rdf4j.model.Statement;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import reactor.core.Disposable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Identity at the projection layer: 30 % retransmitted (duplicate or stale) revisions are refused — the
 * projection applies only revisions above its cursor (I4; the wire delivers them in order) — and the view
 * converges to one record per obs at its max revision; identical triples under distinct obs stay distinct.
 * Plus the engine bridge's push discipline and probe R1.
 */
@Timeout(60)
class LiveViewIdentityTest {

    static final SourceRef SRC = new SourceRef("urn:example:source:yard-A", "urn:example:source:yard-A/hw");
    static final String GEN = "g1";

    /** One provider op as the checker records it, replayable into a LiveView. */
    record Delivered(String type, String obs, long rev, long t, List<Statement> statements) {
        Outcome deliver(LiveView view) {
            return view.apply(SRC, GEN, Type.valueOf(type), obs, rev, t, statements);
        }
    }

    /** Seeded provider history: INS/REP/WDR over {@code obsCount} observations, revs 1..n. */
    static List<Delivered> history(ReferenceChecker checker, Random rnd, int ops, int obsCount) {
        List<Delivered> out = new ArrayList<>();
        Map<String, Boolean> live = new HashMap<>();
        for (int rev = 1; rev <= ops; rev++) {
            String obs = "urn:obs:yard-A:hive-" + rnd.nextInt(obsCount);
            boolean present = live.getOrDefault(obs, false);
            String type = !present ? "INS" : rnd.nextInt(4) == 0 ? "WDR" : "REP";
            long t = 1_000L * rev;
            List<Statement> st = type.equals("WDR") ? List.of() : LvFrameCodecTest.observation(obs, rev);
            live.put(obs, !type.equals("WDR"));
            checker.record(new ReferenceChecker.Op(SRC, GEN, type, obs, rev, t, st));
            out.add(new Delivered(type, obs, rev, t, st));
        }
        return out;
    }

    @Test
    void retransmittedAndStaleRevisionsAreRefusedAndTheViewConvergesToTheChecker() {
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        Random rnd = new Random(533);
        List<Delivered> ops = history(checker, rnd, 400, 40);
        LiveView view = new LiveView(LiveViewLimits.defaults(), null);
        view.install(SRC, GEN, "h", 0, List.of());

        int retransmitted = 0;
        for (int i = 0; i < ops.size(); i++) {
            if (i > 0 && rnd.nextInt(10) < 3) {   // 30 % retransmissions of an already-applied revision
                Delivered again = ops.get(rnd.nextInt(i));
                Outcome o = again.deliver(view);
                assertTrue(o == Outcome.DUPLICATE || o == Outcome.STALE, "never applied twice (I3/I4): " + again);
                checker.record(new ReferenceChecker.Delivery(SRC, again.rev(), o == Outcome.DUPLICATE ? "dup" : "stale"));
                retransmitted++;
            }
            assertEquals(Outcome.APPLIED, ops.get(i).deliver(view));
        }
        assertEquals(Outcome.DUPLICATE, ops.get(ops.size() - 1).deliver(view), "rev == cursor: duplicate");
        checker.record(new ReferenceChecker.Delivery(SRC, 400, "dup"));
        assertTrue(retransmitted > 50);
        checker.assertInvariants(view.state());
        assertEquals(400, view.state().sources().get(SRC).cursor().rev(), "cursor = highest revision applied");
    }

    @Test
    void applyWithoutAnInstalledGenerationIsRefused() {
        LiveView view = new LiveView(LiveViewLimits.defaults(), null);
        assertThrows(IllegalStateException.class, () -> view.apply(SRC, GEN, Type.INS, "urn:obs:a", 1, 1,
                LvFrameCodecTest.observation("urn:obs:a", 1)));
    }

    @Test
    void identicalTriplesUnderDistinctObsAreDistinctRecords() {
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        LiveView view = new LiveView(LiveViewLimits.defaults(), null);
        view.install(SRC, GEN, "h", 0, List.of());
        List<Statement> same = LvFrameCodecTest.observation("urn:obs:shared", 7);
        new Delivered("INS", "urn:obs:a", 1, 10, same).deliver(view);
        new Delivered("INS", "urn:obs:b", 2, 10, same).deliver(view);
        SourceRef other = new SourceRef("urn:example:source:yard-B", SRC.stream());
        view.install(other, GEN, "h", 0, List.of());
        view.apply(other, GEN, Type.INS, "urn:obs:a", 1, 10, same);
        checker.record(new ReferenceChecker.Op(SRC, GEN, "INS", "urn:obs:a", 1, 10, same));
        checker.record(new ReferenceChecker.Op(SRC, GEN, "INS", "urn:obs:b", 2, 10, same));
        checker.record(new ReferenceChecker.Op(other, GEN, "INS", "urn:obs:a", 1, 10, same));
        assertEquals(3, view.state().records().size(), "I11: same bytes, three distinct (source, obs) records");
        checker.assertInvariants(view.state());
    }

    @Test
    void engineBridgePushesOneElementPerInstalledRecordAndNothingForWithdrawalsOrDuplicates() {
        CQELSEngine engine = CQELSEngine.builder().id("lv-bridge").withMemoryStore().build();
        engine.start();
        try {
            LiveView view = new LiveView(LiveViewLimits.defaults(), engine);
            view.createBridgeStream(SRC.stream());   // the bridge pushes only into a stream it created
            DataStream stream = engine.getStream(LiveView.engineStreamName(SRC.stream()));
            List<Long> times = Collections.synchronizedList(new ArrayList<>());
            Disposable sub = stream.subscribe(e -> times.add(e.getTimestamp()));
            LiveView.Record snap = new LiveView.Record(new LiveView.RecordKey(SRC, GEN, "urn:obs:s"), 1, 5,
                    LvFrameCodecTest.observation("urn:obs:s", 1), false);
            view.install(SRC, GEN, "h", 1, List.of(snap));
            new Delivered("INS", "urn:obs:a", 2, 10, LvFrameCodecTest.observation("urn:obs:a", 1)).deliver(view);
            new Delivered("INS", "urn:obs:a", 2, 10, LvFrameCodecTest.observation("urn:obs:a", 1)).deliver(view);
            new Delivered("REP", "urn:obs:a", 3, 11, LvFrameCodecTest.observation("urn:obs:a", 2)).deliver(view);
            new Delivered("WDR", "urn:obs:a", 4, 11, List.of()).deliver(view);
            view.install(SRC, GEN, "h", 4, List.of(snap));   // resync: snap held at the same rev — no re-push
            sub.dispose();
            assertEquals(List.of(5L, 10L, 11L), times, "event time propagated, never re-stamped");
            assertEquals(Connection.DISCONNECTED, view.state().sources().get(SRC).connection());
            assertFalse(view.state().sources().get(SRC).counters().containsKey(LiveView.ENGINE_BRIDGE_DROPPED));
        } finally {
            engine.close();
        }
    }

    @Test
    void engineBridgeRepushesARecordReinstalledAtTheSameRevisionOfAnotherScope() {
        CQELSEngine engine = CQELSEngine.builder().id("lv-bridge-scope").withMemoryStore().build();
        engine.start();
        try {
            LiveView view = new LiveView(LiveViewLimits.defaults(), engine);
            view.createBridgeStream(SRC.stream());
            DataStream stream = engine.getStream(LiveView.engineStreamName(SRC.stream()));
            List<Long> times = Collections.synchronizedList(new ArrayList<>());
            Disposable sub = stream.subscribe(e -> times.add(e.getTimestamp()));
            LiveView.RecordKey key = new LiveView.RecordKey(SRC, GEN, "urn:obs:a");
            LiveView.Record a = new LiveView.Record(key, 2, 10, LvFrameCodecTest.observation("urn:obs:a", 1), false);
            view.install(SRC, GEN, "scope-1", 2, List.of(a));
            view.clearCursor(SRC);
            view.install(SRC, GEN, "scope-1", 2, List.of(a));   // same scope, same rev: the same version
            // a rebuilt role scope restarts its revisions under the same generation: rev 2 is another version
            LiveView.Record changed = new LiveView.Record(key, 2, 12, LvFrameCodecTest.observation("urn:obs:a", 2), false);
            view.clearCursor(SRC);
            view.install(SRC, GEN, "scope-2", 2, List.of(changed));
            sub.dispose();
            assertEquals(List.of(10L, 12L), times, "pushed once per (scope, rev), never suppressed across scopes");
        } finally {
            engine.close();
        }
    }

    @Test
    void aRecordInstalledAfterTheBridgeRemovedItsStreamsCreatesNoEngineStream() {
        CQELSEngine engine = CQELSEngine.builder().id("lv-bridge-closed").withMemoryStore().build();
        engine.start();
        try {
            LiveView view = new LiveView(LiveViewLimits.defaults(), engine);
            String name = LiveView.engineStreamName(SRC.stream());
            view.createBridgeStream(SRC.stream());
            view.removeBridgeStreams();   // stop; a session that outlived a failed subscriber close still installs
            view.install(SRC, GEN, "h", 1, List.of(new LiveView.Record(new LiveView.RecordKey(SRC, GEN, "urn:obs:s"),
                    1, 5, LvFrameCodecTest.observation("urn:obs:s", 1), false)));
            assertEquals(null, engine.getStream(name), "the stopped bridge never re-creates its stream");
            LiveView.SourceState s = view.state().sources().get(SRC);
            assertEquals(1L, s.counters().get(LiveView.ENGINE_BRIDGE_DROPPED));
            assertEquals(1, view.state().records().size(), "the projection still holds the record");
            assertThrows(IllegalStateException.class, () -> view.createBridgeStream(SRC.stream()));
        } finally {
            engine.close();
        }
    }

    @Test
    void aBridgedSourceWhoseStreamWasNeverRegisteredIsDroppedNotAdopted() {
        CQELSEngine engine = CQELSEngine.builder().id("lv-bridge-unregistered").withMemoryStore().build();
        engine.start();
        try {
            String name = LiveView.engineStreamName(SRC.stream());
            DataStream foreign = engine.getOrCreateStream(name);   // an embedder's stream, not the bridge's
            List<Long> seen = Collections.synchronizedList(new ArrayList<>());
            Disposable sub = foreign.subscribe(e -> seen.add(e.getTimestamp()));
            LiveView view = new LiveView(LiveViewLimits.defaults(), engine);   // no createBridgeStream
            view.install(SRC, GEN, "h", 0, List.of());
            new Delivered("INS", "urn:obs:a", 1, 10, LvFrameCodecTest.observation("urn:obs:a", 1)).deliver(view);
            new Delivered("INS", "urn:obs:b", 2, 11, LvFrameCodecTest.observation("urn:obs:b", 1)).deliver(view);
            sub.dispose();
            assertEquals(List.of(), seen, "nothing pushed into a stream the bridge did not register");
            LiveView.SourceState s = view.state().sources().get(SRC);
            assertEquals(2L, s.counters().get(LiveView.ENGINE_BRIDGE_DROPPED));
            assertEquals(Connection.DEGRADED, s.connection());
            view.removeBridgeStreams();
            assertTrue(engine.getStream(name) == foreign, "stop leaves a stream it never registered alone");
        } finally {
            engine.close();
        }
    }

    /**
     * Probe R1. Risk: a {@code multicast().onBackpressureBuffer()} sink buffers and then overflows with no
     * subscriber. Outcome on this engine: {@code getOrCreateStream} registers the stream with the engine's
     * catalog, which subscribes it, so {@code tryPush} keeps succeeding with no query attached; it fails only
     * on a terminated handle (here {@code removeStream}). The bridge therefore pushes unconditionally and
     * treats {@code false} as DEGRADED + {@code engineBridgeDropped}, never silently.
     */
    @Test
    void probeR1EngineStreamWithoutQueryDoesNotOverflowAndATerminatedHandleDegrades() {
        CQELSEngine engine = CQELSEngine.builder().id("lv-r1").withMemoryStore().build();
        engine.start();
        try {
            LiveView view = new LiveView(LiveViewLimits.defaults(), engine);
            view.createBridgeStream(SRC.stream());   // the bridge pushes only into a stream it created
            DataStream stream = engine.getStream(LiveView.engineStreamName(SRC.stream()));
            AtomicInteger ok = new AtomicInteger();
            List<Statement> st = LvFrameCodecTest.observation("urn:obs:r1", 1);
            for (int i = 0; i < 1_000; i++) {
                if (stream.tryPush(RdfMessageCodec.toStreamElement(st, i))) {
                    ok.incrementAndGet();
                }
            }
            assertEquals(1_000, ok.get(), "R1: no overflow without a subscribing query (engine catalog subscribes)");

            view.install(SRC, GEN, "h", 0, List.of());
            new Delivered("INS", "urn:obs:a", 1, 10, st).deliver(view);
            assertTrue(engine.removeStream(LiveView.engineStreamName(SRC.stream())));
            assertEquals(Outcome.APPLIED, new Delivered("INS", "urn:obs:b", 2, 11, st).deliver(view),
                    "the projection still holds the record — the view is the projection");
            LiveView.SourceState s = view.state().sources().get(SRC);
            assertEquals(Connection.DEGRADED, s.connection());
            assertEquals(1L, s.counters().get(LiveView.ENGINE_BRIDGE_DROPPED));
            assertEquals(2, view.state().records().size());
        } finally {
            engine.close();
        }
    }
}
