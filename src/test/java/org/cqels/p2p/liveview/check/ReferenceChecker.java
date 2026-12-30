package org.cqels.p2p.liveview.check;

import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.RecordKey;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The reference checker: replays the recorded event history with plain maps — no production
 * window/subscription code — and computes the expected view, then checks invariants I1–I9 and I11 against a
 * {@link LiveView.State}. Thread-safe recording (providers record from test threads).
 *
 * <p>Discovery events: {@link Advert} (one capability of an advert offered to the consumer at
 * {@code atMs}) and {@link LeaseExpired}. {@link #expectedAdvertOutcomes} replays the advert rules (replay guard,
 * lease already past) with plain maps, and {@link #assertCoverage} checks that a source whose owner's lease
 * expired after its last accepted advert is EXPIRED with its records kept, and that any other advertised source
 * is FRESH.
 */
public final class ReferenceChecker {

    public sealed interface Event permits Op, Frontier, Delivery, Link, Resync, Advert, LeaseExpired {
    }

    /** A provider operation; {@code type} is INS, REP or WDR; {@code statements} as handed to the provider. */
    public record Op(SourceRef src, String gen, String type, String obs, long rev, long t,
                     List<Statement> statements) implements Event {
    }

    public record Frontier(SourceRef src, long rev, long t) implements Event {
    }

    /** A delivery the test perturbed: {@code kind} is "dup" or "stale". */
    public record Delivery(SourceRef src, long rev, String kind) implements Event {
    }

    public record Link(SourceRef src, boolean up) implements Event {
    }

    public record Resync(SourceRef src, String reason) implements Event {
    }

    /** A capability of an advert by {@code peer}, offered at {@code atMs} (wall clock) with its lease end. */
    public record Advert(String peer, SourceRef src, String gen, long seq, long leaseUntilMs, long atMs)
            implements Event {
    }

    /** {@code peer}'s lease passed with no renewal. */
    public record LeaseExpired(String peer) implements Event {
    }

    /** What the advert rules make of the recorded adverts, per outcome: accepted, replay, leasePast. */
    public record AdvertOutcomes(int accepted, int replay, int leasePast) {
    }

    public record Expected(long rev, long t, Set<Statement> statements) {
    }

    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private final long rangeMs;
    private final long latenessMs;
    private final List<Event> history = new ArrayList<>();

    public ReferenceChecker(long rangeMs, long latenessMs) {
        this.rangeMs = rangeMs;
        this.latenessMs = latenessMs;
    }

    public synchronized void record(Event e) {
        history.add(e);
    }

    public synchronized List<Event> history() {
        return List.copyOf(history);
    }

    /** The expected records of {@code src} once every op with revision ≤ {@code rev} of its latest gen applied. */
    public synchronized Map<RecordKey, Expected> expectedAt(SourceRef src, long rev) {
        return expected(Set.of(src), Map.of(src, rev));
    }

    public synchronized Map<RecordKey, Expected> expectedFinal() {
        Set<SourceRef> all = new HashSet<>();
        for (Event e : history) {
            if (e instanceof Op op) {
                all.add(op.src());
            }
        }
        return expected(all, Map.of());
    }

    private Map<RecordKey, Expected> expected(Set<SourceRef> srcs, Map<SourceRef, Long> upTo) {
        Map<SourceRef, String> latestGen = new HashMap<>();
        for (Event e : history) {
            if (e instanceof Op op) {
                latestGen.put(op.src(), op.gen());
            }
        }
        Map<RecordKey, Expected> present = new HashMap<>();
        Map<RecordKey, Long> revs = new HashMap<>();
        Map<SourceRef, Long> maxT = new HashMap<>();
        for (Event e : history) {
            if (e instanceof Op op && srcs.contains(op.src()) && op.gen().equals(latestGen.get(op.src()))
                    && op.rev() <= upTo.getOrDefault(op.src(), Long.MAX_VALUE)) {
                RecordKey key = new RecordKey(op.src(), op.gen(), op.obs());
                if (op.rev() <= revs.getOrDefault(key, Long.MIN_VALUE)) {
                    continue;   // the checker applies by revision too: order of recording does not matter
                }
                revs.put(key, op.rev());
                if (op.type().equals("WDR")) {
                    present.remove(key);
                } else {
                    present.put(key, new Expected(op.rev(), op.t(),
                            new HashSet<>(skolemise(op.src(), op.gen(), op.rev(), op.statements()))));
                    maxT.merge(op.src(), op.t(), Math::max);
                }
            } else if (e instanceof Frontier f && srcs.contains(f.src())
                    && f.rev() <= upTo.getOrDefault(f.src(), Long.MAX_VALUE)) {
                maxT.merge(f.src(), f.t(), Math::max);
            }
        }
        if (rangeMs > 0 && !maxT.isEmpty()) {
            long cutoff = maxT.values().stream().mapToLong(Long::longValue).min().getAsLong() - latenessMs - rangeMs;
            present.values().removeIf(x -> x.t() < cutoff);
        }
        return present;
    }

    /** I7's expectation: min over sources of (max frontier/event time − lateness). */
    public synchronized long expectedViewFrontier() {
        Map<SourceRef, Long> maxT = new HashMap<>();
        for (Event e : history) {
            if (e instanceof Op op && !op.type().equals("WDR")) {
                maxT.merge(op.src(), op.t(), Math::max);
            } else if (e instanceof Frontier f) {
                maxT.merge(f.src(), f.t(), Math::max);
            }
        }
        return maxT.isEmpty() ? Long.MIN_VALUE
                : maxT.values().stream().mapToLong(Long::longValue).min().getAsLong() - latenessMs;
    }

    /** I1–I9, I11 against the final expected view. */
    public synchronized void assertInvariants(LiveView.State state) {
        Map<RecordKey, Expected> expected = expectedFinal();
        Map<RecordKey, LiveView.Record> actual = state.records();
        Set<RecordKey> withdrawn = new HashSet<>();
        Map<SourceRef, Integer> dups = new HashMap<>();
        Map<SourceRef, Integer> stale = new HashMap<>();
        Map<SourceRef, Integer> resyncs = new HashMap<>();
        for (Event e : history) {
            if (e instanceof Op op && op.type().equals("WDR")) {
                withdrawn.add(new RecordKey(op.src(), op.gen(), op.obs()));
            } else if (e instanceof Delivery d) {
                (d.kind().equals("dup") ? dups : stale).merge(d.src(), 1, Integer::sum);
            } else if (e instanceof Resync r) {
                resyncs.merge(r.src(), 1, Integer::sum);
            }
        }
        // I1 one record per (source, stream, gen, obs), one gen per source; I11 distinct obs stay distinct
        Map<SourceRef, Set<String>> gens = new HashMap<>();
        actual.keySet().forEach(k -> gens.computeIfAbsent(k.src(), s -> new HashSet<>()).add(k.gen()));
        gens.forEach((src, g) -> assertEquals(1, g.size(), "I1: one generation per source: " + src + " " + g));
        // I6 present iff not withdrawn/expired/out of scope (key sets agree)
        assertEquals(expected.keySet(), actual.keySet(), "I6/I11: the view's record keys");
        for (Map.Entry<RecordKey, Expected> e : expected.entrySet()) {
            LiveView.Record r = actual.get(e.getKey());
            // I2/I4 the value is the highest applied revision
            assertEquals(e.getValue().rev(), r.rev(), "I2/I4: revision of " + e.getKey());
            assertEquals(e.getValue().t(), r.eventTime(), "event time of " + e.getKey());
            // I8 atomic, full statement set, graph preserved, consistent skolem IRIs
            assertEquals(e.getValue().statements(), new HashSet<>(r.statements()), "I8: statements of " + e.getKey());
        }
        // I5 withdrawn ⇒ absent (unless re-inserted later — then expected holds it)
        for (RecordKey k : withdrawn) {
            assertTrue(expected.containsKey(k) || !actual.containsKey(k), "I5: withdrawn record present: " + k);
        }
        // I3 no revision applied twice / I9 nothing silent: perturbations and resyncs are counted
        for (Map.Entry<SourceRef, LiveView.SourceState> s : state.sources().entrySet()) {
            Map<String, Long> c = s.getValue().counters();
            assertTrue(c.getOrDefault("duplicates", 0L) >= dups.getOrDefault(s.getKey(), 0),
                    "I3: duplicates counted for " + s.getKey() + " " + c);
            assertTrue(c.getOrDefault("staleRevs", 0L) >= stale.getOrDefault(s.getKey(), 0),
                    "I3: stale revisions counted for " + s.getKey() + " " + c);
            assertTrue(c.getOrDefault("resyncs", 0L) >= resyncs.getOrDefault(s.getKey(), 0),
                    "I9: resyncs visible for " + s.getKey() + " " + c);
        }
        // I7 view frontier = min per-source frontier
        if (state.sources().values().stream().allMatch(s -> s.coverage() == LiveView.Coverage.FRESH
                || s.coverage() == LiveView.Coverage.STALE)) {
            assertEquals(expectedViewFrontier(), state.viewFrontier(), "I7: view frontier");
        }
    }

    /**
     * The view of every source equals the expected view at that source's cursor revision: it shows either
     * the previous installed state or a complete newer one, never a half-installed snapshot.
     */
    public synchronized void assertPrefixConsistent(LiveView.State state) {
        for (Map.Entry<SourceRef, LiveView.SourceState> s : state.sources().entrySet()) {
            if (s.getValue().cursor() == null) {
                continue;
            }
            Map<RecordKey, Expected> expected = expectedAt(s.getKey(), s.getValue().cursor().rev());
            Map<RecordKey, Long> actualRevs = new HashMap<>();
            state.records().forEach((k, r) -> {
                if (k.src().equals(s.getKey())) {
                    actualRevs.put(k, r.rev());
                }
            });
            Map<RecordKey, Long> expectedRevs = new HashMap<>();
            expected.forEach((k, x) -> expectedRevs.put(k, x.rev()));
            assertEquals(expectedRevs, actualRevs,
                    "view of " + s.getKey() + " at cursor rev " + s.getValue().cursor().rev());
        }
    }

    /**
     * Replay the advert rules over the recorded {@link Advert}s: a lease at or before {@code atMs} is dropped
     * even if newer, a sequence at or below the last accepted for the peer is a replay. Adverts recorded per
     * capability with the same (peer, seq) count once.
     */
    public synchronized AdvertOutcomes expectedAdvertOutcomes() {
        Map<String, Long> last = new HashMap<>();
        Set<String> counted = new HashSet<>();
        int accepted = 0;
        int replay = 0;
        int leasePast = 0;
        for (Event e : history) {
            if (e instanceof Advert a && counted.add(a.peer() + "#" + a.seq() + "@" + a.atMs())) {
                if (a.leaseUntilMs() <= a.atMs()) {
                    leasePast++;
                } else if (a.seq() <= last.getOrDefault(a.peer(), Long.MIN_VALUE)) {
                    replay++;
                } else {
                    last.put(a.peer(), a.seq());
                    accepted++;
                }
            }
        }
        return new AdvertOutcomes(accepted, replay, leasePast);
    }

    /**
     * Every advertised source: EXPIRED if its owner's last accepted advert was followed by {@link LeaseExpired},
     * FRESH otherwise — and an EXPIRED source keeps exactly its expected records (not deleted).
     */
    public synchronized void assertCoverage(LiveView.State state) {
        Map<String, Long> last = new HashMap<>();
        Map<String, Long> lastAt = new HashMap<>();
        Map<SourceRef, String> owner = new HashMap<>();
        Map<String, Boolean> expired = new HashMap<>();
        for (Event e : history) {
            long seen = last.getOrDefault(e instanceof Advert a0 ? a0.peer() : "", Long.MIN_VALUE);
            if (e instanceof Advert a && a.leaseUntilMs() > a.atMs() && (a.seq() > seen
                    || (a.seq() == seen && lastAt.get(a.peer()) == a.atMs()))) {   // the same advert's other capability
                last.put(a.peer(), a.seq());
                lastAt.put(a.peer(), a.atMs());
                owner.put(a.src(), a.peer());
                expired.put(a.peer(), false);
            } else if (e instanceof LeaseExpired x) {
                expired.put(x.peer(), true);
            }
        }
        Map<RecordKey, Expected> expected = expectedFinal();
        owner.forEach((src, peer) -> {
            LiveView.SourceState s = state.sources().get(src);
            LiveView.Coverage want = expired.get(peer) ? LiveView.Coverage.EXPIRED : LiveView.Coverage.FRESH;
            assertEquals(want, s == null ? null : s.coverage(), "coverage of " + src);
            if (want == LiveView.Coverage.EXPIRED) {
                Set<RecordKey> keys = new HashSet<>();
                expected.keySet().stream().filter(k -> k.src().equals(src)).forEach(keys::add);
                Set<RecordKey> actual = new HashSet<>();
                state.records().keySet().stream().filter(k -> k.src().equals(src)).forEach(actual::add);
                assertEquals(keys, actual, "an EXPIRED source keeps its records: " + src);
            }
        });
    }

    /**
     * Independent re-implementation of the wire skolemisation rule:
     * {@code urn:cqels:p2p:bnode:<hex(SHA-256(source "\n" stream))[0..32)>:<gen>:<rev>:<label>}.
     */
    public static List<Statement> skolemise(SourceRef src, String gen, long rev, List<Statement> statements) {
        String base;
        try {
            byte[] d = MessageDigest.getInstance("SHA-256")
                    .digest((src.source() + "\n" + src.stream()).getBytes(StandardCharsets.UTF_8));
            base = "urn:cqels:p2p:bnode:" + HexFormat.of().formatHex(d, 0, 16) + ":" + gen + ":" + rev + ":";
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
        List<Statement> out = new ArrayList<>();
        for (Statement st : statements) {
            out.add(VF.createStatement((Resource) sk(base, st.getSubject()), st.getPredicate(),
                    sk(base, st.getObject()), (Resource) sk(base, st.getContext())));
        }
        return out;
    }

    private static Value sk(String base, Value v) {
        if (v instanceof BNode b) {
            return VF.createIRI(base + URLEncoder.encode(b.getID(), StandardCharsets.UTF_8));
        }
        return v;
    }
}
