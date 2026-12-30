package org.cqels.p2p.liveview;

import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LvFrame.LvProtocolException;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.cqels.p2p.liveview.check.Recorded;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.cqels.stream.codec.RdfMessageCodec;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Payload rules — atomic multi-triple records, named graph preserved, blank nodes skolemised — and
 * resume: a retained-history resume replays without a snapshot and equals a fresh snapshot (I10); a cursor
 * whose scopeHash or revision is no longer valid gets {@code REJECT history-unavailable} and a fresh snapshot.
 */
@Timeout(60)
class LiveViewPayloadTest {

    static final SourceRef SRC = LiveViewIdentityTest.SRC;
    static final String BNODE_DOC = "<urn:obs:1> <urn:p:result> _:r <urn:g:1> .\n"
            + "_:r <urn:p:value> \"42\" <urn:g:1> .\n_:r <urn:p:unit> _:u <urn:g:1> .\n";

    private static Set<String> bnodeIds(List<Statement> statements) {
        return statements.stream().flatMap(s -> java.util.stream.Stream.of(s.getSubject(), s.getObject()))
                .filter(v -> v instanceof BNode).map(Value::stringValue).collect(Collectors.toSet());
    }

    /**
     * Probe R4: does {@code RdfMessageCodec.parseNQuads} keep blank-node labels stable? Outcome: no — the
     * default {@code ParserConfig} mints fresh {@code genid-<uuid>-…} ids per parse, so the same bytes parse
     * to different terms. Hence the provider skolemises, and blank nodes are refused on the wire.
     */
    @Test
    void probeR4BlankNodeLabelsAreNotStableAcrossParses() {
        List<Statement> a = RdfMessageCodec.parseNQuads(BNODE_DOC).get(0);
        List<Statement> b = RdfMessageCodec.parseNQuads(BNODE_DOC).get(0);
        assertEquals(2, bnodeIds(a).size());
        assertFalse(bnodeIds(a).contains("r"), "R4: the wire label is not preserved");
        assertNotEquals(bnodeIds(a), bnodeIds(b), "R4: two parses of the same message mint different blank nodes");
    }

    private static Set<String> skolemIris(List<Statement> statements) {
        return statements.stream().flatMap(s -> java.util.stream.Stream.of(s.getSubject(), s.getObject()))
                .map(Value::stringValue).filter(v -> v.startsWith(LvFrame.SKOLEM_PREFIX)).collect(Collectors.toSet());
    }

    @Test
    void skolemisationIsDeterministicPerRevisionAndNeverAliasesAReplacement() {
        List<Statement> parsed = RdfMessageCodec.parseNQuads(BNODE_DOC).get(0);
        String ns = LvFrame.skolemNamespace(SRC);
        List<Statement> rev5 = LvFrame.skolemise(ns, "g1", 5, parsed);
        List<Statement> rev5again = LvFrame.skolemise(ns, "g1", 5, parsed);
        List<Statement> rev6 = LvFrame.skolemise(ns, "g1", 6, parsed);
        assertEquals(rev5, rev5again, "a replayed rev yields identical terms");
        assertEquals(ReferenceChecker.skolemise(SRC, "g1", 5, parsed), rev5, "the checker's independent rule");
        assertTrue(bnodeIds(rev5).isEmpty(), "no blank node survives skolemisation");
        assertTrue(rev5.stream().anyMatch(s -> s.getObject().stringValue()
                .startsWith("urn:cqels:p2p:bnode:" + ns + ":g1:5:")));
        List<Statement> otherSource = LvFrame.skolemise(LvFrame.skolemNamespace(LiveViewTimeTest.B), "g1", 5, parsed);
        Set<String> mine = skolemIris(rev5);
        Set<String> theirs = skolemIris(otherSource);
        assertEquals(2, mine.size());
        assertTrue(java.util.Collections.disjoint(mine, theirs),
                "same gen, rev and label under another source: different IRIs " + mine + " / " + theirs);
        Set<String> t5 = rev5.stream().map(s -> s.getSubject().stringValue()).collect(Collectors.toSet());
        Set<String> t6 = rev6.stream().map(s -> s.getSubject().stringValue()).collect(Collectors.toSet());
        t5.retainAll(t6);
        assertEquals(Set.of("urn:obs:1"), t5, "a replacing revision shares only the ground terms");
        assertTrue(rev5.stream().allMatch(s -> s.getContext().stringValue().equals("urn:g:1")), "graph preserved");
    }

    @Test
    void blankNodesAreRefusedOnTheWire() {
        byte[] frame = ("INS obs=urn:obs:1 rev=1 t=1\n" + BNODE_DOC).getBytes(StandardCharsets.UTF_8);
        LvProtocolException e = assertThrows(LvProtocolException.class,
                () -> LvFrame.decode(frame, LiveViewLimits.defaults()));
        assertEquals("malformed", e.reason);
    }

    @Test
    void skolemisedRecordSurvivesTheWireAndAReplayAtomically() throws Exception {
        List<Statement> original = RdfMessageCodec.parseNQuads(BNODE_DOC).get(0);
        List<Statement> skolemised = LvFrame.skolemise(LvFrame.skolemNamespace(SRC), "g1", 3, original);
        byte[] enc = LvFrame.withBody(Type.INS, skolemised, "obs", "urn:obs:1", "rev", 3, "t", 9).encode();
        LvFrame first = LvFrame.decode(Arrays.copyOfRange(enc, 4, enc.length), LiveViewLimits.defaults());
        LvFrame replay = LvFrame.decode(Arrays.copyOfRange(enc, 4, enc.length), LiveViewLimits.defaults());

        ReferenceChecker checker = new ReferenceChecker(0, 0);
        checker.record(new ReferenceChecker.Op(SRC, "g1", "INS", "urn:obs:1", 3, 9, original));
        LiveView view = new LiveView(LiveViewLimits.defaults(), null);
        view.install(SRC, "g1", "h", 2, List.of());
        assertEquals(LiveView.Outcome.APPLIED, view.apply(SRC, "g1", first.type, "urn:obs:1", 3, 9, first.body));
        assertEquals(LiveView.Outcome.DUPLICATE, view.apply(SRC, "g1", replay.type, "urn:obs:1", 3, 9, replay.body));
        assertEquals(new HashSet<>(first.body), new HashSet<>(replay.body), "replay: identical skolem terms (I8)");
        assertEquals(3, view.state().records().values().iterator().next().statements().size(), "atomic: all 3");
        checker.assertInvariants(view.state());
    }

    private static Recorded seed(LvTestHosts.Provider p, ReferenceChecker checker) {
        Recorded r = new Recorded(p.exporter.export(SRC), checker);
        r.insert("urn:obs:bn", 5, RdfMessageCodec.parseNQuads(BNODE_DOC).get(0));
        for (int i = 0; i < 5; i++) {
            r.insert("urn:obs:" + i, 10 + i, LvFrameCodecTest.observation("urn:obs:" + i, i));
        }
        return r;
    }

    private static void awaitAt(LvTestHosts.Consumer c, long rev) throws InterruptedException {
        LvTestHosts.await(() -> {
            LiveView.SourceState s = c.source(SRC);
            return s != null && s.connection() == Connection.LIVE && s.cursor() != null && s.cursor().rev() == rev;
        }, 30_000, () -> "LIVE at rev " + rev + ": " + c.source(SRC));
    }

    private static long counter(LvTestHosts.Consumer c, String name) {
        return c.source(SRC).counters().getOrDefault(name, 0L);
    }

    @Test
    void resumeReplaysRetainedHistoryAndEqualsAFreshSnapshot() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits);
             LvTestHosts.Consumer fresh = new LvTestHosts.Consumer(limits)) {
            Recorded r = seed(p, checker);
            c.subscriber.subscribe(p.address(), SRC);
            awaitAt(c, r.handle().rev());
            Set<Statement> bnodeTermsBefore = new HashSet<>(c.view.state().records()
                    .get(new LiveView.RecordKey(SRC, r.handle().gen(), "urn:obs:bn")).statements());

            c.subscriber.unsubscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.CLOSED, 10_000, () -> "CLOSED");
            r.replace("urn:obs:1", 20, LvFrameCodecTest.observation("urn:obs:1", 100));
            r.withdraw("urn:obs:2");
            r.insert("urn:obs:9", 21, LvFrameCodecTest.observation("urn:obs:9", 9));
            c.subscriber.subscribe(p.address(), SRC);
            awaitAt(c, r.handle().rev());
            assertEquals(0, counter(c, LiveView.REJECTS), "retained history: resumed, no REJECT");
            assertEquals(0, counter(c, LiveView.RESYNCS), "retained history: no snapshot");

            fresh.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> fresh.source(SRC) != null && fresh.source(SRC).cursor() != null
                    && fresh.source(SRC).cursor().rev() == r.handle().rev(), 30_000, () -> "fresh consumer");
            Map<LiveView.RecordKey, LiveView.Record> resumed = c.view.state().records();
            assertEquals(fresh.view.state().records().keySet(), resumed.keySet(), "I10: resume == fresh snapshot");
            resumed.forEach((k, rec) -> assertEquals(new HashSet<>(fresh.view.state().records().get(k).statements()),
                    new HashSet<>(rec.statements()), "I8/I10: identical terms for " + k));
            assertEquals(bnodeTermsBefore, new HashSet<>(resumed.get(
                    new LiveView.RecordKey(SRC, r.handle().gen(), "urn:obs:bn")).statements()),
                    "skolem IRIs are stable across resume");
            checker.assertInvariants(c.view.state());
            checker.assertInvariants(fresh.view.state());
        }
    }

    @Test
    void aCursorWithAnotherScopeOrBeyondRetentionGetsAFreshSnapshot() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_RETAIN_REVS", "3"));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            Recorded r = seed(p, checker);
            // scopeHash bound into the cursor: a cursor for another scope never resumes.
            c.view.install(SRC, r.handle().gen(), "another-scope", r.handle().rev(), List.of());
            c.subscriber.subscribe(p.address(), SRC);
            awaitAt(c, r.handle().rev());
            assertEquals(1, counter(c, LiveView.REJECTS));
            assertEquals(1, counter(c, LiveView.RESYNCS));
            checker.assertInvariants(c.view.state());

            // retainedFrom: more revisions than RETAIN_REVS while away ⇒ history-unavailable ⇒ fresh snapshot.
            c.subscriber.unsubscribe(p.address(), SRC);
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.CLOSED, 10_000, () -> "CLOSED");
            for (int i = 0; i < 5; i++) {
                r.replace("urn:obs:" + i, 30 + i, LvFrameCodecTest.observation("urn:obs:" + i, 50 + i));
            }
            assertTrue(c.source(SRC).cursor().rev() < r.handle().retainedFrom());
            c.subscriber.subscribe(p.address(), SRC);
            awaitAt(c, r.handle().rev());
            assertEquals(2, counter(c, LiveView.REJECTS));
            assertEquals(2, counter(c, LiveView.RESYNCS));
            checker.record(new ReferenceChecker.Resync(SRC, "history-unavailable"));
            checker.record(new ReferenceChecker.Resync(SRC, "history-unavailable"));
            checker.assertInvariants(c.view.state());
        }
    }

    @Test
    void theExporterRefusesStatementsInTheReservedSkolemNamespace() throws Exception {
        LiveViewExporter exporter = new LiveViewExporter(LiveViewLimits.defaults(), () -> false);
        try {
            LiveViewExporter.ExportHandle h = exporter.export(SRC);
            org.eclipse.rdf4j.model.ValueFactory vf = org.eclipse.rdf4j.model.impl.SimpleValueFactory.getInstance();
            List<Statement> relayed = List.of(vf.createStatement(vf.createIRI("urn:obs:1"), vf.createIRI("urn:p:r"),
                    vf.createIRI("urn:cqels:p2p:bnode:0123:g9:4:r"), vf.createIRI("urn:g:1")));
            assertThrows(IllegalArgumentException.class, () -> h.insert("urn:obs:1", 1, relayed),
                    "urn:cqels:p2p:bnode: is minted by the exporter only: consumers verify it against the source");
            assertEquals(0, h.rev(), "no revision consumed");
        } finally {
            exporter.close();
        }
    }

    @Test
    void theExporterRefusesAReservedCqelsContextAndKeepsServingItsSubscribers() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_RANGE_MS", "10000",
                "CQELS_P2P_LV_HEARTBEAT_MS", "50"));
        org.eclipse.rdf4j.model.ValueFactory vf = org.eclipse.rdf4j.model.impl.SimpleValueFactory.getInstance();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer live = new LvTestHosts.Consumer(limits);
             LvTestHosts.Consumer fresh = new LvTestHosts.Consumer(limits)) {
            LiveViewExporter.ExportHandle h = p.exporter.export(SRC);
            ReferenceChecker checker = new ReferenceChecker(10_000, 0);
            Recorded r = new Recorded(h, checker);
            r.insert("urn:obs:1", 1, LvFrameCodecTest.observation("urn:obs:1", 1));
            live.subscriber.subscribe(p.address(), SRC);
            awaitAt(live, 1);

            for (String reserved : List.of("cqels://memory/policy", "cqels://x")) {
                List<Statement> poison = List.of(vf.createStatement(vf.createIRI("urn:obs:2"),
                        vf.createIRI("urn:p:r"), vf.createIRI("urn:o"), vf.createIRI(reserved)));
                assertThrows(IllegalArgumentException.class, () -> h.insert("urn:obs:2", 2, poison),
                        "the decoder rejects a cqels:// context, so the exporter must not retain one");
                assertThrows(IllegalArgumentException.class, () -> h.replace("urn:obs:1", 2, poison));
            }
            assertEquals(1, h.rev(), "no revision consumed");
            assertEquals(1, h.records(), "records unchanged");
            assertEquals(0, h.retainedFrom(), "ring unchanged");

            r.insert("urn:obs:3", 3, LvFrameCodecTest.observation("urn:obs:3", 3));
            awaitAt(live, 2);                                        // the existing subscriber was not poisoned
            fresh.subscriber.subscribe(p.address(), SRC);
            awaitAt(fresh, 2);                                       // a new subscriber's snapshot decodes
            assertEquals(0, counter(live, LiveView.REJECTS));
            checker.assertInvariants(live.view.state());
            checker.assertInvariants(fresh.view.state());
        }
    }
}
