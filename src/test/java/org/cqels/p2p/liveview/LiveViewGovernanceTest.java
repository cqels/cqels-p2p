package org.cqels.p2p.liveview;

import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter.ExportHandle;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.cqels.plugin.spi.StatementVisibility;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Access policy over two real loopback peers: the provider takes the host's access checks through the
 * {@link StatementVisibility} seam with the subscriber's PeerID as the role. A role the policy does not grant is
 * refused; a mid-session revocation ends the subscription with {@code GAP revoked} and the consumer purges; a
 * label split never delivers part of an observation, and the scope's own revision sequence leaves no hole a
 * subscriber could infer a hidden record from.
 */
@Timeout(120)
class LiveViewGovernanceTest {

    static final SourceRef SRC = LiveViewIdentityTest.SRC;
    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final String LABELLED = "urn:p:label:";
    private static final LiveViewLimits LIMITS = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "100"));

    /**
     * A stand-in for the MCP adapter with its decision rule (conjunctive labels, an unlabelled statement only
     * for {@code "*"}, an unknown role sees nothing). A statement's label is the suffix of a
     * {@code urn:p:label:<label>} predicate; any other predicate is unlabelled. Like the adapter,
     * {@link #snapshot()} freezes the grants; the live policy counts every direct question, which the exporter
     * must never ask.
     */
    static final class Policy implements StatementVisibility {
        final Map<String, Set<String>> grants;
        final List<String> threads;
        final boolean frozen;
        volatile boolean enforcing = true;
        /** While set, taking a snapshot throws, as a policy read against a failing store does. */
        volatile boolean failing;
        int liveQuestions;
        int snapshots;

        Policy() {
            this(new ConcurrentHashMap<>(), new ArrayList<>(), false);
        }

        private Policy(Map<String, Set<String>> grants, List<String> threads, boolean frozen) {
            this.grants = grants;
            this.threads = threads;
            this.frozen = frozen;
        }

        @Override
        public synchronized StatementVisibility snapshot() {
            if (frozen) {
                return this;
            }
            if (failing) {
                throw new IllegalStateException("policy store unavailable");
            }
            snapshots++;
            Policy view = new Policy(Map.copyOf(grants), threads, true);
            view.enforcing = enforcing;
            return view;
        }

        void grant(LvTestHosts.Consumer role, String... labels) {
            grants.put(role.host.getPeerId().toBase58(), Set.of(labels));
        }

        void revoke(LvTestHosts.Consumer role) {
            grants.remove(role.host.getPeerId().toBase58());
        }

        @Override
        public boolean enforcementActive() {
            return enforcing;
        }

        @Override
        public Set<String> labelsOf(Statement statement) {
            String p = statement.getPredicate().stringValue();
            return p.startsWith(LABELLED) ? Set.of(p.substring(LABELLED.length())) : Set.of();
        }

        @Override
        public boolean visible(Set<String> labels, String role) {
            synchronized (threads) {
                threads.add(Thread.currentThread().getName());
            }
            if (!frozen) {
                synchronized (this) {
                    liveQuestions++;
                }
            }
            Set<String> permitted = role == null ? Set.of() : grants.getOrDefault(role, Set.of());
            return labels.isEmpty() ? permitted.contains("*") : permitted.containsAll(labels);
        }

        List<String> threads() {
            synchronized (threads) {
                return List.copyOf(threads);
            }
        }
    }

    @Test
    void withTheSeamButNoPolicyInForceEveryRoleIsAdmittedToEverything() throws Exception {
        Policy policy = new Policy();
        policy.enforcing = false;
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer b = new LvTestHosts.Consumer(LIMITS)) {
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-B"));
            b.subscriber.subscribe(p.address(), SRC);   // B holds no grant at all
            LvTestHosts.await(() -> b.view.state().records().size() == 2, 30_000, () -> "B sees both: " + b.source(SRC));
            assertEquals(2L, b.source(SRC).cursor().rev(), "the unrestricted scope: the handle's own revisions");
            assertEquals(h.rev(), b.source(SRC).cursor().rev());
            assertTrue(p.exporter.counters().getOrDefault("withheld", 0L) == 0L, p.exporter.counters().toString());
        }
    }

    @Test
    void enforcementSwitchingOffMovesARoleScopeBackToTheUnrestrictedOne() throws Exception {
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A");
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-B"));
            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "A live in its scope: " + a.source(SRC));
            assertEquals(Set.of("urn:obs:1"), obsOf(a.view));

            policy.enforcing = false;
            LvTestHosts.await(() -> p.exporter.counters().getOrDefault("rescoped", 0L) == 1L, 30_000,
                    () -> "GAP scope within a heartbeat: " + p.exporter.counters());
            h.insert("urn:obs:3", 3_000, obs("urn:obs:3", 3, "yard-B"));
            LvTestHosts.await(() -> obsOf(a.view).equals(Set.of("urn:obs:1", "urn:obs:2", "urn:obs:3")), 30_000,
                    () -> "A resynced into the unrestricted scope, not starved: " + obsOf(a.view) + " " + a.source(SRC));
            assertEquals(h.rev(), a.source(SRC).cursor().rev(), "on the handle's own revisions again");
            assertEquals(0L, p.exporter.counters().getOrDefault("revoked", 0L));
        }
    }

    /** An observation of one statement per label: {@code obs urn:p:label:<label> value}. */
    static List<Statement> obs(String obs, int value, String... labels) {
        IRI o = VF.createIRI(obs);
        List<Statement> out = new ArrayList<>();
        for (String l : labels) {
            out.add(VF.createStatement(o, VF.createIRI(LABELLED + l), VF.createLiteral(value), VF.createIRI("urn:g")));
        }
        return out;
    }

    @Test
    void anUngrantedRoleIsAdmittedToAnEmptyScopeAndAGrantedOneSeesOnlyItsScope() throws Exception {
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS);
             LvTestHosts.Consumer b = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A");
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-B"));

            b.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> b.source(SRC) != null && b.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "B admitted: " + b.source(SRC));
            assertEquals(Coverage.FRESH, b.source(SRC).coverage());
            assertTrue(b.view.state().records().isEmpty(), "B receives nothing");
            assertEquals(0L, b.source(SRC).cursor().rev(), "an empty scope: no revision of B's");
            assertEquals(null, p.exporter.counters().get("rejected:unauthorised"));

            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "A live: " + a.source(SRC));
            assertEquals(Set.of("urn:obs:1"), obsOf(a.view), "A sees the yard-A record only");
            assertEquals(1L, a.source(SRC).cursor().rev(), "the hidden record consumed no revision in A's scope");
            String writer = Thread.currentThread().getName();
            assertTrue(policy.threads().stream().allMatch(t -> t.equals("cqels-p2p-lv-exporter") || t.equals(writer)),
                    "policy reads run on the exporter thread or the writer, never an event loop: " + policy.threads());
            synchronized (policy) {
                assertTrue(policy.snapshots >= 2, "a snapshot per admission: " + policy.snapshots);
                assertEquals(0, policy.liveQuestions, "every judgement asks a snapshot, never the live seam");
            }
        }
    }

    @Test
    void aMidSessionRevocationSendsGapRevokedAndThePurgeIsTheDefault() throws Exception {
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A");
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            a.subscriber.subscribe(p.address(), SRC);
            h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-A"));
            LvTestHosts.await(() -> a.view.state().records().size() == 2, 30_000, () -> "A holds both: " + a.source(SRC));

            policy.revoke(a);
            LvTestHosts.await(() -> a.source(SRC).counters().getOrDefault(LiveView.REVOCATIONS, 0L) == 1L, 30_000,
                    () -> "GAP revoked within a heartbeat: " + a.source(SRC));
            assertTrue(a.view.state().records().isEmpty(), "purged by default");
            assertEquals(2L, a.source(SRC).counters().get(LiveView.PURGED));
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.LIVE, 30_000,
                    () -> "the reconnect is admitted to an empty scope: " + a.source(SRC));
            assertTrue(a.view.state().records().isEmpty(), "the empty scope delivers nothing");
            assertEquals(1L, a.source(SRC).counters().get(LiveView.REVOCATIONS));
            assertEquals(1L, p.exporter.counters().get("revoked"));
            assertEquals(null, p.exporter.counters().get("rejected:unauthorised"));
        }
    }

    @Test
    void aLabelSplitNeverDeliversAPartialObservation() throws Exception {
        Policy policy = new Policy();
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A", "yard-A2");
            ExportHandle h = p.exporter.export(SRC);
            a.subscriber.subscribe(p.address(), SRC);   // an empty export admits; the scope then filters every write
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "A live: " + a.source(SRC));

            // the checker sees what A's scope should hold, at the scope's own revisions
            h.insert("urn:obs:split", 1_000, obs("urn:obs:split", 1, "yard-A", "yard-B"));   // withheld whole
            List<Statement> whole = obs("urn:obs:whole", 2, "yard-A", "yard-A2");
            h.insert("urn:obs:whole", 2_000, whole);
            checker.record(new ReferenceChecker.Op(SRC, h.gen(), "INS", "urn:obs:whole", 1, 2_000, whole));
            LvTestHosts.await(() -> obsOf(a.view).contains("urn:obs:whole"), 30_000, () -> "whole delivered");

            // a replace that adds a hidden statement withdraws the record from A rather than trimming it
            h.replace("urn:obs:whole", 3_000, obs("urn:obs:whole", 3, "yard-A", "yard-B"));
            checker.record(new ReferenceChecker.Op(SRC, h.gen(), "WDR", "urn:obs:whole", 2, 0, List.of()));
            List<Statement> later = obs("urn:obs:later", 4, "yard-A");
            h.insert("urn:obs:later", 4_000, later);
            checker.record(new ReferenceChecker.Op(SRC, h.gen(), "INS", "urn:obs:later", 3, 4_000, later));
            LvTestHosts.await(() -> a.source(SRC).cursor() != null && a.source(SRC).cursor().rev() == 3, 30_000,
                    () -> "A at scope rev 3: " + a.source(SRC));

            assertEquals(Set.of("urn:obs:later"), obsOf(a.view));
            checker.assertInvariants(a.view.state());   // I8: every held record carries its full statement set
            assertEquals(4L, h.rev(), "the unrestricted sequence counted every write");
            assertEquals(2L, p.exporter.counters().get("withheld"), "the split insert and the split replace");
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.GAPS, 0L), "no hole from withholding");
        }
    }

    @Test
    void whileAPolicyIsInForceTheAdvertCarriesNoRetainedHistory() throws Exception {
        Policy policy = new Policy();
        List<String> readers = new CopyOnWriteArrayList<>();
        LiveViewExporter exporter = new LiveViewExporter(LvTestHosts.limits(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "100",
                "CQELS_P2P_LV_RETAIN_REVS", "4")), () -> {
                    readers.add(Thread.currentThread().getName());
                    return false;
                }, policy);
        try {
            ExportHandle h = exporter.export(SRC);
            for (int i = 1; i <= 20; i++) {
                h.insert("urn:obs:" + i, i, obs("urn:obs:" + i, i, "hidden"));   // visible to no role
            }
            assertEquals(16L, h.retainedFrom(), "the unrestricted ring trimmed: its value tracks every write");
            readers.clear();
            assertEquals(0L, h.advertisedRetainedFrom(), "the gossiped value shows nothing of the hidden writes");
            assertFalse(readers.contains(Thread.currentThread().getName()),
                    "the advert never reads the policy on the caller's (discovery) thread: " + readers);
            policy.enforcing = false;
            LvTestHosts.await(() -> h.advertisedRetainedFrom() == 16L, 30_000,
                    () -> "without a policy the advert carries the real value: " + h.advertisedRetainedFrom());
        } finally {
            exporter.close();
        }
    }

    @Test
    void enforcementSwitchedOnMidSessionRevokesTheUngrantedAndRescopesTheGranted() throws Exception {
        Policy policy = new Policy();
        policy.enforcing = false;
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS);
             LvTestHosts.Consumer b = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A");   // a full grant: A sees every record of the export
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-A"));
            a.subscriber.subscribe(p.address(), SRC);
            b.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && b.source(SRC) != null
                    && a.view.state().records().size() == 2 && b.view.state().records().size() == 2
                    && a.source(SRC).connection() == Connection.LIVE && b.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "both live in the unrestricted scope: " + a.source(SRC) + " " + b.source(SRC));
            String unrestricted = a.source(SRC).cursor().scopeHash();
            assertEquals(unrestricted, b.source(SRC).cursor().scopeHash());

            policy.enforcing = true;
            LvTestHosts.await(() -> b.source(SRC).counters().getOrDefault(LiveView.REVOCATIONS, 0L) == 1L, 30_000,
                    () -> "B (no grant) gets GAP revoked: " + b.source(SRC));
            assertEquals(2L, b.source(SRC).counters().get(LiveView.PURGED), "and purges what it held");
            assertTrue(b.view.state().records().isEmpty());

            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.LIVE && a.source(SRC).cursor() != null
                    && !unrestricted.equals(a.source(SRC).cursor().scopeHash()), 30_000,
                    () -> "A (full grant) gets GAP scope and resyncs into its role scope: " + a.source(SRC));
            assertTrue(a.source(SRC).counters().getOrDefault(LiveView.RESYNCS, 0L) >= 1);
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.REVOCATIONS, 0L), "A is not revoked");
            assertEquals(Set.of("urn:obs:1", "urn:obs:2"), obsOf(a.view));
            assertEquals(1L, p.exporter.counters().get("revoked"));
            assertTrue(p.exporter.counters().getOrDefault("rescoped", 0L) >= 1);
        }
    }

    @Test
    void admissionDoesNotDependOnWhatTheExportHolds() throws Exception {
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer b = new LvTestHosts.Consumer(LIMITS);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(LIMITS);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            SourceRef empty = new SourceRef(SRC.source(), SRC.stream() + "-empty");
            p.exporter.export(SRC).insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));   // hidden from B and C
            p.exporter.export(empty);
            b.subscriber.subscribe(p.address(), SRC);
            c.subscriber.subscribe(p.address(), empty);
            LvTestHosts.await(() -> b.source(SRC) != null && b.source(SRC).connection() == Connection.LIVE
                    && c.source(empty) != null && c.source(empty).connection() == Connection.LIVE, 30_000,
                    () -> "both admitted alike: " + b.source(SRC) + " " + c.source(empty));
            assertEquals(b.source(SRC).cursor().rev(), c.source(empty).cursor().rev(), "the same empty scope");
            assertTrue(b.view.state().records().isEmpty() && c.view.state().records().isEmpty());
            assertEquals(null, p.exporter.counters().get("rejected:unauthorised"));

            policy.grant(a, "yard-B");   // granted, but nothing of the export is visible to it yet
            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE, 30_000,
                    () -> "A admitted with zero visible records: " + a.source(SRC));
            assertEquals(Coverage.FRESH, a.source(SRC).coverage());
            p.exporter.exports().stream().filter(x -> x.source().equals(SRC)).findFirst().orElseThrow()
                    .insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-B"));
            LvTestHosts.await(() -> obsOf(a.view).equals(Set.of("urn:obs:2")), 30_000,
                    () -> "A receives its first record: " + a.source(SRC));
            assertEquals(Coverage.FRESH, a.source(SRC).coverage());
            assertTrue(b.view.state().records().isEmpty(), "B still sees nothing");
        }
    }

    @Test
    void aRevokedDiscoveredSourceIsNeverReDialedFromTheRefusingPeerUntilAnOperatorSubscribes() throws Exception {
        AtomicBoolean refusing = new AtomicBoolean(true);   // a policy and no seam: REJECT unauthorised
        try (LvTestHosts.Provider p1 = new LvTestHosts.Provider(LIMITS, refusing::get);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            ExportHandle h = p1.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));

            a.subscriber.discovered(p1.address(), SRC, h.gen());
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).coverage() == Coverage.REVOKED, 30_000,
                    () -> "refused: " + a.source(SRC));
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.CLOSED, 30_000,
                    () -> "closed: " + a.source(SRC));

            a.subscriber.discovered(p1.address(), SRC, "another-gen");  // a new generation, same peer
            a.subscriber.expire(SRC);
            a.subscriber.discovered(p1.address(), SRC, h.gen());        // a fresh advert after the lease passed
            Thread.sleep(10 * LIMITS.heartbeatMs());                     // well past the reconnect backoff
            assertEquals(Coverage.REVOKED, a.source(SRC).coverage(), "REVOKED is sticky: " + a.source(SRC));
            assertTrue(a.subscriber.targets().isEmpty(), "nothing dials (expire dropped the one target): " + a.subscriber.targets());
            assertEquals(1L, p1.exporter.counters().get("rejected:unauthorised"), "p1 saw one SUBSCRIBE");

            refusing.set(false);
            a.subscriber.subscribe(p1.address(), SRC);                  // only the operator lifts it
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.LIVE, 30_000,
                    () -> "operator subscription live: " + a.source(SRC));
            assertEquals(Set.of("urn:obs:1"), obsOf(a.view));
        }
    }

    @Test
    void aPeerThatTakesOverAnAdvertAndRefusesDoesNotBlockTheRealProvider() throws Exception {
        try (LvTestHosts.Provider real = new LvTestHosts.Provider(LIMITS);
             LvTestHosts.Provider mallory = new LvTestHosts.Provider(LIMITS, () -> true);   // refuses everyone
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            ExportHandle h = real.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            ExportHandle m = mallory.exporter.export(SRC);

            a.subscriber.discovered(real.address(), SRC, h.gen());
            LvTestHosts.await(() -> a.source(SRC) != null && obsOf(a.view).equals(Set.of("urn:obs:1")), 30_000,
                    () -> "the real provider's view: " + a.source(SRC));

            a.subscriber.discovered(mallory.address(), SRC, m.gen());   // M became the advertised owner
            LvTestHosts.await(() -> a.source(SRC).coverage() == Coverage.REVOKED, 30_000,
                    () -> "M refused: " + a.source(SRC));
            assertTrue(a.view.state().records().isEmpty(), "the purge on revoke stays");

            a.subscriber.discovered(real.address(), SRC, h.gen());      // the real provider advertises again
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1")), 30_000,
                    () -> "the real provider is dialed and restores the view: " + a.source(SRC));
            assertEquals(Coverage.FRESH, a.source(SRC).coverage());
            assertEquals(1L, mallory.exporter.counters().get("rejected:unauthorised"), "M was asked once");
        }
    }

    @Test
    void aGrantRemovedWhileOfflineDropsTheRetainedHistoryInsteadOfReplayingIt() throws Exception {
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A", "yard-X");
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1")), 30_000, () -> "A live: " + a.source(SRC));
            a.subscriber.unsubscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.CLOSED, 30_000, () -> "A away");

            // while A is away, with a valid cursor: a yard-X record comes and goes, another is superseded
            h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-X"));
            h.withdraw("urn:obs:2");
            h.insert("urn:obs:3", 3_000, obs("urn:obs:3", 3, "yard-X"));
            h.replace("urn:obs:3", 4_000, obs("urn:obs:3", 4, "yard-A"));
            policy.grant(a, "yard-A");   // yard-X revoked: no current record shows it, the retained bodies do

            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1", "urn:obs:3")), 30_000,
                    () -> "A back: " + obsOf(a.view) + " " + a.source(SRC));
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.RESUMES, 0L),
                    "no replay of the yard-X bodies");
            assertEquals(1L, p.exporter.counters().get("rejected:history-unavailable"), "a fresh snapshot instead");
            assertEquals(0L, p.exporter.counters().getOrDefault("revoked", 0L), "the current scope still matched");
        }
    }

    @Test
    void aWriteWhoseRoleScopedBodyExceedsTheLimitChangesNoScope() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "100",
                "CQELS_P2P_LV_MAX_BODY_BYTES", "4096"));
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(limits)) {
            policy.grant(a, "yard-A");
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1")), 30_000, () -> "A live: " + a.source(SRC));

            // blank nodes skolemise to longer IRIs in A's scope (<gen>-<scopeHash>) than in the unrestricted one
            int pad = 4096 - LvFrame.bodyBytes(LvFrame.skolemise(LvFrame.skolemNamespace(SRC), h.gen(), 2, blanks("")));
            List<Statement> big = blanks("x".repeat(pad));
            assertEquals(4096, LvFrame.bodyBytes(LvFrame.skolemise(LvFrame.skolemNamespace(SRC), h.gen(), 2, big)), "fits the unrestricted scope");
            assertThrows(IllegalArgumentException.class, () -> h.replace("urn:obs:1", 2_000, big));
            assertEquals(1L, h.rev(), "refused before any scope consumed a revision");

            // blank nodes again, small: A's consumer accepts its scope's <gen>-<scopeHash> skolem IRIs
            h.replace("urn:obs:1", 3_000, blanks("small"));
            assertEquals(2L, h.rev());
            LvTestHosts.await(() -> a.source(SRC).cursor() != null && a.source(SRC).cursor().rev() == 2
                    && a.view.state().records().values().stream().allMatch(r -> r.eventTime() == 3_000), 30_000,
                    () -> "A at its scope's rev 2 with the new version: " + a.source(SRC));
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.GAPS, 0L));
        }
    }

    @Test
    void anOperatorSubscriptionAtAnotherAddressOfTheProviderReplacesARefusedDiscoveredTarget() throws Exception {
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> true);   // a policy, no seam: refused
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            a.subscriber.discovered(p.address(), SRC, h.gen());
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).coverage() == Coverage.REVOKED
                    && a.source(SRC).connection() == Connection.CLOSED, 30_000, () -> "refused: " + a.source(SRC));
            assertEquals(Map.of(SRC, p.address()), a.subscriber.targets(), "the refused target is still held");

            String samePeer = p.address().replaceFirst("/tcp/\\d+/", "/tcp/1/");
            a.subscriber.subscribe(samePeer, SRC);   // the operator's address, same PeerID
            assertEquals(Map.of(SRC, samePeer), a.subscriber.targets(), "the operator's address replaced it");
        }
    }

    @Test
    void aRecordTooLargeForAnyRoleScopeIsRefusedBeforeAnyScopeExists() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "100",
                "CQELS_P2P_LV_MAX_BODY_BYTES", "4096"));
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(limits)) {
            policy.grant(a, "yard-A");
            ExportHandle h = p.exporter.export(SRC);
            int pad = 4096 - LvFrame.bodyBytes(LvFrame.skolemise(LvFrame.skolemNamespace(SRC), h.gen(), 1, blanks("")));
            List<Statement> big = blanks("x".repeat(pad));
            // no role scope exists yet: the write must still fit every scope a later admission would build
            assertThrows(IllegalArgumentException.class, () -> h.insert("urn:obs:big", 1_000, big));
            assertEquals(0L, h.rev());
            h.insert("urn:obs:1", 2_000, blanks("small"));

            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1")), 30_000, () -> "A admitted: " + a.source(SRC));
            assertEquals(0L, p.exporter.counters().getOrDefault("rejected:unavailable", 0L));
        }
    }

    @Test
    void aGrantWidenedMidSessionSendsGapScopeAndTheRoleResyncsIntoTheWiderScope() throws Exception {
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A");
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-B"));
            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1")), 30_000, () -> "A live in its scope: " + a.source(SRC));
            String narrow = a.source(SRC).cursor().scopeHash();

            policy.grant(a, "yard-A", "yard-B");   // nothing A holds is hidden; the withheld yard-B record is not
            LvTestHosts.await(() -> p.exporter.counters().getOrDefault("rescoped", 0L) == 1L, 30_000,
                    () -> "GAP scope within a heartbeat: " + p.exporter.counters());
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1", "urn:obs:2")), 30_000,
                    () -> "A resynced into the wider scope: " + obsOf(a.view) + " " + a.source(SRC));
            assertFalse(narrow.equals(a.source(SRC).cursor().scopeHash()), "a fresh scope, not the narrow one");
            assertTrue(a.source(SRC).counters().getOrDefault(LiveView.RESYNCS, 0L) >= 1);
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.REVOCATIONS, 0L), "widening revokes nothing");
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.PURGED, 0L));
            assertEquals(0L, p.exporter.counters().getOrDefault("revoked", 0L));
        }
    }

    @Test
    void aResumeIntoAScopeTheGrantRescopedWhileAwayIsRefusedAndSnapshotsAfresh() throws Exception {
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A");
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2, "yard-B"));
            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1")), 30_000, () -> "A live: " + a.source(SRC));
            String before = a.source(SRC).cursor().scopeHash();
            a.subscriber.unsubscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.CLOSED, 30_000, () -> "A away");

            policy.grant(a, "yard-A", "yard-B");   // widened while A holds a valid cursor into the narrow scope
            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1", "urn:obs:2")), 30_000,
                    () -> "A back in the wider scope: " + obsOf(a.view) + " " + a.source(SRC));
            assertEquals(1L, p.exporter.counters().get("rejected:history-unavailable"),
                    "the cursor names the rescoped scope: refused, not replayed");
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.RESUMES, 0L));
            assertFalse(before.equals(a.source(SRC).cursor().scopeHash()), "a fresh snapshot of a new scope");
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.REVOCATIONS, 0L));
        }
    }

    @Test
    void aFailedRecheckEndsEverySubscriptionWithGapUnavailableAndTheConsumerKeepsItsRecords() throws Exception {
        Policy policy = new Policy();
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(LIMITS, () -> false, policy);
             LvTestHosts.Consumer a = new LvTestHosts.Consumer(LIMITS)) {
            policy.grant(a, "yard-A");
            ExportHandle h = p.exporter.export(SRC);
            h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1, "yard-A"));
            a.subscriber.subscribe(p.address(), SRC);
            LvTestHosts.await(() -> a.source(SRC) != null && a.source(SRC).connection() == Connection.LIVE
                    && obsOf(a.view).equals(Set.of("urn:obs:1")), 30_000, () -> "A live: " + a.source(SRC));

            policy.failing = true;
            LvTestHosts.await(() -> p.exporter.counters().getOrDefault("unavailable", 0L) == 1L, 30_000,
                    () -> "GAP unavailable within a heartbeat: " + p.exporter.counters());
            LvTestHosts.await(() -> p.exporter.counters().getOrDefault("rejected:unavailable", 0L) >= 1L, 30_000,
                    () -> "the reconnect is refused while the policy cannot be read: " + p.exporter.counters());
            assertEquals(0, h.subscribers(), "no session survives a re-check that failed");
            assertEquals(Set.of("urn:obs:1"), obsOf(a.view), "an error, not a verdict: the consumer keeps its records");
            assertEquals(0L, a.source(SRC).counters().getOrDefault(LiveView.REVOCATIONS, 0L));
            assertEquals(0L, p.exporter.counters().getOrDefault("revoked", 0L));

            policy.failing = false;
            LvTestHosts.await(() -> a.source(SRC).connection() == Connection.LIVE && h.subscribers() == 1, 30_000,
                    () -> "admitted again once the policy reads: " + a.source(SRC));
            assertEquals(Set.of("urn:obs:1"), obsOf(a.view));
        }
    }

    /** A yard-A observation of four blank-node subjects, the first carrying {@code pad} in its literal. */
    private static List<Statement> blanks(String pad) {
        List<Statement> out = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            out.add(VF.createStatement(VF.createBNode("b" + i), VF.createIRI(LABELLED + "yard-A"),
                    VF.createLiteral(i == 0 ? pad : "v"), VF.createIRI("urn:g")));
        }
        return out;
    }

    private static Set<String> obsOf(LiveView view) {
        Set<String> out = new HashSet<>();
        view.state().records().keySet().forEach(k -> out.add(k.obs()));
        return out;
    }
}
