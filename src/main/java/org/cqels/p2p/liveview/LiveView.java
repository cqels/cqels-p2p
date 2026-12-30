package org.cqels.p2p.liveview;

import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;
import org.cqels.stream.StreamNames;
import org.cqels.stream.codec.RdfMessageCodec;
import org.eclipse.rdf4j.model.Statement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The consumer-side projection, which IS the bounded current view: one record per
 * {@code (source, stream, gen, obs)} at its highest applied revision, per-source coverage/connection state,
 * cursors and counters, and the event-time view frontier. All mutation, every copy handed out by
 * {@link #state()} and every engine-bridge {@code tryPush} happen under one {@link ReentrantLock}, so a
 * reader never sees a half-installed snapshot.
 *
 * <p><b>Engine bridge</b> (off unless an engine is passed): each newly installed INS/REP/SNAP record is
 * pushed as one {@code GraphStreamElement} at its event time to {@link #engineStreamName}, which must have been
 * registered with {@link #createBridgeStream}; nothing is pushed for a withdrawal. That stream is append-only — a query over it does NOT see corrections. A {@code false}
 * from {@code tryPush}, a stream never registered, or a push after {@link #removeBridgeStreams} marks the source DEGRADED and counts {@code engineBridgeDropped}, without RESYNC
 * (re-pushing would duplicate in an append-only stream). The push runs on the subscriber's Netty event
 * loop, so a query operator subscribed synchronously to that stream runs there too.
 *
 * <p>A source marked {@link #projectionOnly} (every discovered source) is never bridged, whatever the engine.
 *
 * <p><b>DEGRADED is sticky</b>: once a source is degraded (bridge drop, view overflow, gap) it reports DEGRADED
 * instead of LIVE until a later {@link #install} completes without a further degradation.
 */
public final class LiveView {

    private static final Logger logger = LoggerFactory.getLogger(LiveView.class);

    public record SourceRef(String source, String stream) {
    }

    public record RecordKey(SourceRef src, String gen, String obs) {
    }

    /** @param late {@code true} if its event time was behind the source frontier when it arrived */
    public record Record(RecordKey key, long rev, long eventTime, List<Statement> statements, boolean late) {
    }

    /** A resume cursor; bound to (gen, scopeHash) — a per-(source, gen) counter, NOT an LSN, CID or frontier. */
    public record Cursor(String gen, long rev, String scopeHash) {
    }

    /** EXPIRED: the source's provider let its advert lease pass — its records are kept, not deleted. */
    public enum Coverage { FRESH, STALE, EXPIRED, REVOKED, GEN_CHANGED }

    /** DISCOVERED: taken up from an advert, not yet dialed. */
    public enum Connection { DISCOVERED, AUTHORISING, SNAPSHOTTING, LIVE, DEGRADED, RESYNC, DISCONNECTED, CLOSED }

    /**
     * @param frontier     this source's event-time frontier ({@link Long#MIN_VALUE} = none yet)
     * @param creditWindow the credit window the provider granted in the most recent ACCEPT, kept when that
     *                     session ends and when a later one is refused; a provider running this code grants the
     *                     smaller of both ends' {@code CQELS_P2P_LV_CREDIT_WINDOW} ({@code null} before any ACCEPT)
     */
    public record SourceState(Connection connection, Coverage coverage, Cursor cursor, long frontier,
                              Map<String, Long> counters, Long creditWindow) {
    }

    /** An atomic copy of the view. {@code viewFrontier} is {@link Long#MIN_VALUE} until a source has one. */
    public record State(Map<RecordKey, Record> records, Map<SourceRef, SourceState> sources, long viewFrontier) {
    }

    enum Outcome { APPLIED, DUPLICATE, STALE, OVERFLOW }

    static final String DUPLICATES = "duplicates";
    static final String STALE_REVS = "staleRevs";
    static final String LATE = "late";
    static final String EXPIRED = "expired";
    static final String GAPS = "gaps";
    static final String RESYNCS = "resyncs";
    static final String PROTOCOL_ERRORS = "protocolErrors";
    static final String LIVE_BUFFER_OVERFLOWS = "liveBufferOverflows";
    static final String REJECTS = "rejects";
    static final String VIEW_OVERFLOWS = "viewOverflows";
    static final String ENGINE_BRIDGE_DROPPED = "engineBridgeDropped";
    static final String BUFFERED_DURING_SNAPSHOT = "bufferedDuringSnapshot";
    public static final String DISCOVERED = "discovered";
    public static final String RESUMES = "resumes";
    public static final String LEASE_EXPIRED = "leaseExpired";
    public static final String REVOCATIONS = "revocations";
    public static final String PURGED = "purged";
    static final String UNENCODABLE = "unencodable";

    private static final class Src {
        Connection connection = Connection.DISCONNECTED;
        Coverage coverage;
        String revokedBy;    // PeerID (base58) of the provider whose refusal or revocation made coverage REVOKED
        long revokedSeq;     // order of revocations, so reclaim keeps a peer's most recent ones
        Cursor cursor;
        String gen;          // generation of the installed records; survives clearCursor (GEN_CHANGED check)
        String scopeHash;    // scope of the installed records' revisions; survives clearCursor (bridge dedup)
        boolean degraded;
        long maxT = Long.MIN_VALUE;
        long frontierT = Long.MIN_VALUE;
        long lastHeardNanos = System.nanoTime();
        final Map<String, Long> counters = new LinkedHashMap<>();
        Long creditWindow;   // granted in the most recent ACCEPT; null before any
        boolean projectionOnly;
        boolean bridgeFailureLogged;
    }

    private final LiveViewLimits limits;
    private final CQELSEngine engine;
    private final boolean purgeOnRevoke;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<RecordKey, Record> records = new LinkedHashMap<>();
    private final Map<SourceRef, Src> sources = new LinkedHashMap<>();
    /** The engine bridge's lifecycle: OPEN until {@link #removeBridgeStreams}, then CLOSED for good. */
    private enum BridgeState { OPEN, CLOSED }

    /** A stream the bridge pushes into, and whether this view created it (only those are removed at stop). */
    private record BridgeStream(DataStream stream, boolean created) {
    }

    /**
     * Engine streams registered by {@link #createBridgeStream}; the bridge pushes only into these and never
     * creates or adopts a stream itself.
     */
    private final Map<String, BridgeStream> bridgeStreams = new HashMap<>();
    private BridgeState bridgeState = BridgeState.OPEN;
    private long expiredBelow = Long.MIN_VALUE;
    private long revocationSeq;

    /**
     * Refuse a source whose IRIs cannot travel in a {@code /cqels/lv/1.0} frame header: each must be a
     * printable-ASCII token, and the widest SUBSCRIBE and ACCEPT naming them must fit the 1 KiB header cap.
     *
     * @throws IllegalArgumentException naming the source
     */
    public static void requireFramable(SourceRef src) {
        LvFrame.requireFramable(src);
    }

    /**
     * The engine stream a source's records are bridged into: {@code lv_} + the stream IRI's local name (after
     * its last {@code /}, {@code #} or {@code :}) with every character outside {@code [A-Za-z0-9_-]} replaced by
     * {@code _}, truncated below the {@link StreamNames#MAX_NAME_BYTES} bound — a CQELS-QL identifier, so a
     * query can name it ({@code FROM STREAM lv_hw [RANGE 10s]}). {@code lv/<stream>} would not be a legal
     * CQELS-QL stream name. Distinct IRIs can collide (P2pService refuses colliding configured subscriptions).
     */
    public static String engineStreamName(String streamIri) {
        int cut = Math.max(streamIri.lastIndexOf('/'), Math.max(streamIri.lastIndexOf('#'), streamIri.lastIndexOf(':')));
        String name = "lv_" + streamIri.substring(cut + 1).replaceAll("[^A-Za-z0-9_-]", "_");
        return name.length() < StreamNames.MAX_NAME_BYTES ? name : name.substring(0, StreamNames.MAX_NAME_BYTES - 1);
    }

    /** @param engine the engine-bridge target, or {@code null} for no bridge */
    public LiveView(LiveViewLimits limits, CQELSEngine engine) {
        this(limits, engine, true);
    }

    /**
     * @param purgeOnRevoke the consumer policy for a revoked source: {@code true}, the default, drops
     *                      its records from the view; {@code false} keeps them, still marked REVOKED
     */
    public LiveView(LiveViewLimits limits, CQELSEngine engine, boolean purgeOnRevoke) {
        this.limits = limits;
        this.engine = engine;
        this.purgeOnRevoke = purgeOnRevoke;
    }

    public State state() {
        lock.lock();
        try {
            Map<SourceRef, SourceState> copy = new LinkedHashMap<>();
            sources.forEach((ref, s) -> copy.put(ref, new SourceState(s.connection, s.coverage, s.cursor,
                    sourceFrontier(s), Map.copyOf(s.counters), s.creditWindow)));
            return new State(Map.copyOf(records), copy, viewFrontier());
        } finally {
            lock.unlock();
        }
    }

    void connection(SourceRef ref, Connection connection) {
        lock.lock();
        try {
            Src s = src(ref);
            s.connection = connection == Connection.LIVE && s.degraded ? Connection.DEGRADED : connection;
        } finally {
            lock.unlock();
        }
    }

    Coverage coverage(SourceRef ref) {
        lock.lock();
        try {
            Src s = sources.get(ref);
            return s == null ? null : s.coverage;
        } finally {
            lock.unlock();
        }
    }

    void coverage(SourceRef ref, Coverage coverage) {
        lock.lock();
        try {
            src(ref).coverage = coverage;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Set {@code coverage} unless {@code ref} is REVOKED, atomically: a revocation handled between a caller's
     * decision and this write (an EXPIRED re-applied after a session's last frame) is never overwritten, so the
     * refusing provider stays recorded.
     */
    void coverageUnlessRevoked(SourceRef ref, Coverage coverage) {
        lock.lock();
        try {
            Src s = src(ref);
            if (s.coverage != Coverage.REVOKED) {
                s.coverage = coverage;
            }
        } finally {
            lock.unlock();
        }
    }

    void count(SourceRef ref, String counter) {
        lock.lock();
        try {
            src(ref).counters.merge(counter, 1L, Long::sum);
        } finally {
            lock.unlock();
        }
    }

    /** The credit window the provider granted {@code ref} in an ACCEPT; kept after the session ends. */
    void creditWindow(SourceRef ref, long window) {
        lock.lock();
        try {
            src(ref).creditWindow = window;
        } finally {
            lock.unlock();
        }
    }

    Cursor cursor(SourceRef ref) {
        lock.lock();
        try {
            return src(ref).cursor;
        } finally {
            lock.unlock();
        }
    }

    /** Whether {@code ref} is REVOKED by the provider {@code peer} (PeerID, base58) rather than by another one. */
    boolean revokedBy(SourceRef ref, String peer) {
        lock.lock();
        try {
            Src s = sources.get(ref);
            return s != null && s.coverage == Coverage.REVOKED && peer.equals(s.revokedBy);
        } finally {
            lock.unlock();
        }
    }

    /** The generation of the installed records, kept across {@link #clearCursor} ({@code null} before any). */
    String gen(SourceRef ref) {
        lock.lock();
        try {
            return src(ref).gen;
        } finally {
            lock.unlock();
        }
    }

    /**
     * The provider {@code peer} refused or revoked {@code ref} ({@code REJECT unauthorised}, {@code GAP revoked}):
     * coverage REVOKED by that peer, the cursor dropped (a later scope cannot resume this one), counted, and — by
     * default — its records purged. Records already delivered cannot be recalled from anywhere else they were
     * copied to, including the append-only engine bridge.
     */
    void revoke(SourceRef ref, String peer) {
        lock.lock();
        try {
            Src s = src(ref);
            s.coverage = Coverage.REVOKED;
            s.revokedBy = peer;
            s.revokedSeq = ++revocationSeq;
            s.cursor = null;
            s.counters.merge(REVOCATIONS, 1L, Long::sum);
            if (purgeOnRevoke) {
                int before = records.size();
                records.keySet().removeIf(k -> k.src().equals(ref));
                if (records.size() < before) {
                    s.counters.merge(PURGED, (long) (before - records.size()), Long::sum);
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** Degrade {@code ref} (sticky until a clean install). */
    void degrade(SourceRef ref) {
        lock.lock();
        try {
            degrade(src(ref));
        } finally {
            lock.unlock();
        }
    }

    private static void degrade(Src s) {
        s.degraded = true;
        s.connection = Connection.DEGRADED;
    }

    /** Drop the resume cursor (the next SUBSCRIBE takes a fresh snapshot); records and generation stay. */
    void clearCursor(SourceRef ref) {
        lock.lock();
        try {
            src(ref).cursor = null;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Atomically replace every record of {@code ref} with {@code snapshot} (records absent from it are
     * withdrawn in the view). A record already held at the same revision of the same generation and scope is
     * kept without a second engine push (a rebuilt role scope restarts its revisions under the same generation).
     * A new generation resets the source's event-time state. A clean install (no bridge drop) clears DEGRADED.
     *
     * @return {@code false} (nothing changed, VIEW_OVERFLOWS counted, DEGRADED) if the view would exceed
     *         {@code maxViewRecords}
     */
    boolean install(SourceRef ref, String gen, String scopeHash, long upperRev, Collection<Record> snapshot) {
        return install(ref, gen, scopeHash, upperRev, snapshot, Long.MIN_VALUE);
    }

    /**
     * As {@link #install(SourceRef, String, String, long, Collection)}, with SNAP-END's {@code tmax}: the source
     * frontier becomes at least the provider's event-time high-watermark, which the snapshot alone may not show
     * (its latest record was withdrawn), and expiry runs against it.
     */
    boolean install(SourceRef ref, String gen, String scopeHash, long upperRev, Collection<Record> snapshot,
                    long tmax) {
        return install(ref, gen, scopeHash, upperRev, snapshot, tmax, true);
    }

    /** @param evict expire against the new view frontier now; else leave it to the next update, which rescans */
    private boolean install(SourceRef ref, String gen, String scopeHash, long upperRev, Collection<Record> snapshot,
                            long tmax, boolean evict) {
        lock.lock();
        try {
            Src s = src(ref);
            long others = records.keySet().stream().filter(k -> !k.src().equals(ref)).count();
            if (others + snapshot.size() > limits.maxViewRecords()) {
                s.counters.merge(VIEW_OVERFLOWS, 1L, Long::sum);
                degrade(s);
                return false;
            }
            s.degraded = false;
            Map<RecordKey, Record> previous = new HashMap<>();
            records.entrySet().removeIf(e -> {
                if (e.getKey().src().equals(ref)) {
                    previous.put(e.getKey(), e.getValue());
                    return true;
                }
                return false;
            });
            boolean sameScope = scopeHash.equals(s.scopeHash);
            // a new generation or scope brings its own event times: keeping the old ones (a record now hidden may
            // have carried the newest) would expire what a fresh consumer of the same snapshot keeps
            if (s.gen != null && (!s.gen.equals(gen) || !sameScope)) {
                s.maxT = Long.MIN_VALUE;
                s.frontierT = Long.MIN_VALUE;
            }
            s.gen = gen;
            s.scopeHash = scopeHash;
            for (Record r : snapshot) {
                records.put(r.key(), r);
                s.maxT = Math.max(s.maxT, r.eventTime());
                Record old = previous.get(r.key());
                if (old == null || old.rev() != r.rev() || !sameScope) {
                    bridge(ref, s, r);
                }
            }
            s.frontierT = Math.max(s.frontierT, tmax);
            s.cursor = new Cursor(gen, upperRev, scopeHash);
            s.coverage = Coverage.FRESH;
            s.lastHeardNanos = System.nanoTime();
            if (evict) {
                expire(true);
            } else {
                expiredBelow = Long.MIN_VALUE;
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Restore a consumer checkpoint: the records saved with their cursor {@code (gen, rev, scopeHash)},
     * so the next SUBSCRIBE resumes from it instead of taking a fresh snapshot. Coverage is STALE until the
     * provider is heard from again. Nothing is expired here: restoring the sources of a multi-source checkpoint
     * one by one would otherwise evict a saved record against a partial view frontier (the source holding the
     * frontier back not restored yet); the next update expires against the restored frontier.
     *
     * @return {@code false} as {@link #install} does when the view would overflow
     * @throws IllegalArgumentException if a record is not of {@code ref} at the cursor's generation
     */
    public boolean restore(SourceRef ref, Cursor cursor, Collection<Record> records) {
        for (Record r : records) {
            if (!r.key().src().equals(ref) || !r.key().gen().equals(cursor.gen()) || r.rev() > cursor.rev()) {
                throw new IllegalArgumentException("record " + r.key() + " is not part of checkpoint " + cursor);
            }
        }
        lock.lock();
        try {
            if (!install(ref, cursor.gen(), cursor.scopeHash(), cursor.rev(), records, Long.MIN_VALUE, false)) {
                return false;
            }
            src(ref).coverage = Coverage.STALE;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Apply one live record frame on top of the installed snapshot or resume point. Revisions are strictly
     * increasing on the wire, so anything at or below the cursor is refused (I4): equal is a counted duplicate,
     * lower is counted stale; neither changes the view. {@code OVERFLOW} (view full) changes nothing either and
     * leaves the cursor where it was — the caller must treat it as a gap.
     *
     * @throws IllegalStateException if {@code gen} has no cursor (nothing installed or resumed)
     */
    Outcome apply(SourceRef ref, String gen, LvFrame.Type type, String obs, long rev, long eventTime,
                  List<Statement> statements) {
        lock.lock();
        try {
            Src s = src(ref);
            if (s.cursor == null || !s.cursor.gen().equals(gen)) {
                throw new IllegalStateException("no cursor for " + ref + " gen " + gen);
            }
            s.lastHeardNanos = System.nanoTime();
            if (rev <= s.cursor.rev()) {
                s.counters.merge(rev == s.cursor.rev() ? DUPLICATES : STALE_REVS, 1L, Long::sum);
                return rev == s.cursor.rev() ? Outcome.DUPLICATE : Outcome.STALE;
            }
            RecordKey key = new RecordKey(ref, gen, obs);
            Record current = records.get(key);
            if (type == LvFrame.Type.WDR) {
                records.remove(key);
            } else {
                if (current == null && records.size() >= limits.maxViewRecords()) {
                    s.counters.merge(VIEW_OVERFLOWS, 1L, Long::sum);
                    degrade(s);
                    return Outcome.OVERFLOW;
                }
                boolean late = eventTime < sourceFrontier(s);
                if (late) {
                    s.counters.merge(LATE, 1L, Long::sum);
                }
                Record r = new Record(key, rev, eventTime, List.copyOf(statements), late);
                records.put(key, r);
                s.maxT = Math.max(s.maxT, eventTime);
                bridge(ref, s, r);
            }
            s.cursor = new Cursor(gen, rev, s.cursor.scopeHash());
            expire(type != LvFrame.Type.WDR && eventTime < expiredBelow);
            return Outcome.APPLIED;
        } finally {
            lock.unlock();
        }
    }

    /**
     * A provider FRONTIER: "no observation with t below tFrontier will follow". Marks a STALE or EXPIRED source
     * FRESH (it is heard from again).
     */
    void frontier(SourceRef ref, long tFrontier) {
        lock.lock();
        try {
            Src s = src(ref);
            s.frontierT = Math.max(s.frontierT, tFrontier);
            s.lastHeardNanos = System.nanoTime();
            if (s.coverage == Coverage.STALE || s.coverage == Coverage.EXPIRED || s.coverage == null) {
                s.coverage = Coverage.FRESH;
            }
            expire(false);
        } finally {
            lock.unlock();
        }
    }

    /** Mark FRESH sources STALE when nothing was heard for {@code heartbeatMs × staleMisses}. */
    void checkStale(long nowNanos) {
        lock.lock();
        try {
            long staleNanos = TimeUnit.MILLISECONDS.toNanos(limits.heartbeatMs() * limits.staleMisses());
            for (Src s : sources.values()) {
                if (s.coverage == Coverage.FRESH && nowNanos - s.lastHeardNanos > staleNanos) {
                    s.coverage = Coverage.STALE;
                }
            }
        } finally {
            lock.unlock();
        }
    }

    private Src src(SourceRef ref) {
        return sources.computeIfAbsent(ref, r -> new Src());
    }

    private long sourceFrontier(Src s) {
        long f = Math.max(s.frontierT, s.maxT);
        return minus(f, limits.latenessMs());
    }

    /** {@code t - d} for {@code d >= 0}, saturating at {@link Long#MIN_VALUE}: a provider may send any long t. */
    private static long minus(long t, long d) {
        return t < Long.MIN_VALUE + d ? Long.MIN_VALUE : t - d;
    }

    /** min per-source frontier over sources in coverage FRESH or STALE. */
    private long viewFrontier() {
        boolean any = false;   // separate from min: a source may legitimately hold frontier Long.MAX_VALUE
        long min = Long.MAX_VALUE;
        for (Src s : sources.values()) {
            if (s.coverage == Coverage.FRESH || s.coverage == Coverage.STALE) {
                any = true;
                min = Math.min(min, sourceFrontier(s));
            }
        }
        return any ? min : Long.MIN_VALUE;
    }

    /**
     * A record leaves the view when its event time falls below viewFrontier − range; the source is untouched.
     * Scans only when the cutoff advanced (or {@code force}, after an install); {@link #apply} checks the record
     * it just placed. The watermark follows the current cutoff down too: the view frontier retreats when a new
     * generation installs at a lower time or a slower source joins, and the next advance must scan again.
     */
    private void expire(boolean force) {
        long vf = viewFrontier();
        if (limits.rangeMs() == 0 || vf == Long.MIN_VALUE) {
            expiredBelow = Long.MIN_VALUE;
            return;
        }
        long cutoff = minus(vf, limits.rangeMs());
        if (!force && cutoff <= expiredBelow) {
            expiredBelow = cutoff;   // nothing at or above the old cutoff is below a lower one
            return;
        }
        for (Iterator<Record> it = records.values().iterator(); it.hasNext(); ) {
            Record r = it.next();
            if (r.eventTime() < cutoff) {
                it.remove();
                sources.get(r.key().src()).counters.merge(EXPIRED, 1L, Long::sum);
            }
        }
        expiredBelow = cutoff;
    }

    /**
     * Drop every projection-only source outside {@code keep} that holds no records, with its state. A REVOKED
     * source is kept, so the next advert does not re-dial a source the provider refused, but only the
     * {@code maxSubscriptionsPerPeer} most recently revoked of each provider and the {@code maxSubscriptions} most
     * recently revoked overall: one peer, or ever new peers, refusing ever new sources must not grow the view
     * either. An older one forgotten costs at most one more refused dial per advert.
     */
    void reclaim(Set<SourceRef> keep) {
        lock.lock();
        try {
            Set<SourceRef> idle = new HashSet<>();
            Map<String, List<Map.Entry<SourceRef, Src>>> revoked = new HashMap<>();
            sources.forEach((ref, s) -> {
                if (s.projectionOnly && !keep.contains(ref)) {
                    if (s.coverage == Coverage.REVOKED) {
                        revoked.computeIfAbsent(s.revokedBy, k -> new ArrayList<>()).add(Map.entry(ref, s));
                    } else {
                        idle.add(ref);
                    }
                }
            });
            Comparator<Map.Entry<SourceRef, Src>> newestFirst =
                    Comparator.comparingLong((Map.Entry<SourceRef, Src> e) -> e.getValue().revokedSeq).reversed();
            List<Map.Entry<SourceRef, Src>> kept = new ArrayList<>();
            revoked.values().forEach(list -> {
                list.sort(newestFirst);
                list.stream().skip(limits.maxSubscriptionsPerPeer()).forEach(e -> idle.add(e.getKey()));
                list.stream().limit(limits.maxSubscriptionsPerPeer()).forEach(kept::add);
            });
            kept.sort(newestFirst);
            kept.stream().skip(limits.maxSubscriptions()).forEach(e -> idle.add(e.getKey()));
            if (idle.isEmpty()) {
                return;
            }
            records.keySet().forEach(k -> idle.remove(k.src()));
            sources.keySet().removeAll(idle);
        } finally {
            lock.unlock();
        }
    }

    /** Never bridge {@code ref} to the engine (discovered sources bypass the engine-stream collision check). */
    void projectionOnly(SourceRef ref) {
        lock.lock();
        try {
            src(ref).projectionOnly = true;
        } finally {
            lock.unlock();
        }
    }

    /** Whether {@code ref}'s records are pushed to the engine bridge. */
    public boolean bridged(SourceRef ref) {
        lock.lock();
        try {
            Src s = sources.get(ref);
            return engine != null && (s == null || !s.projectionOnly);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Create the bridge's engine stream for {@code streamIri} now, so queries can be registered over it before
     * the first record arrives (CQELS-QL refuses a query over a stream that does not exist yet). The
     * {@code lv_} prefix is reserved for the bridge, so an existing stream of that name is adopted — on a
     * persistence-enabled engine it is the bridge's own stream from an earlier run, journaled and re-created; on
     * an engine upgraded from a release that did not reserve the prefix it may be a user's. An adopted stream is
     * pushed into but never removed: {@link #removeBridgeStreams} removes only the streams this view created.
     *
     * @throws IllegalStateException after {@link #removeBridgeStreams}
     */
    public void createBridgeStream(String streamIri) {
        if (engine == null) {
            return;
        }
        String name = engineStreamName(streamIri);
        lock.lock();
        try {
            if (bridgeState == BridgeState.CLOSED) {
                throw new IllegalStateException("live-view engine bridge already removed its streams");
            }
            if (!bridgeStreams.containsKey(name)) {
                boolean existed = engine.getStream(name) != null;
                bridgeStreams.put(name, new BridgeStream(engine.getOrCreateStream(name), !existed));
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Close the bridge (on stop) and remove the engine streams it created, so a later start can create them
     * again; adopted streams are left in place. A record installed afterwards (a session that outlived a failed
     * stop) is dropped and counted, and never re-creates a stream. Retryable: a failed removal stays listed.
     */
    public void removeBridgeStreams() {
        lock.lock();
        try {
            bridgeState = BridgeState.CLOSED;
            Iterator<Map.Entry<String, BridgeStream>> it = bridgeStreams.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<String, BridgeStream> e = it.next();
                if (e.getValue().created()) {
                    engine.removeStream(e.getKey());
                }
                it.remove();
            }
        } finally {
            lock.unlock();
        }
    }

    private void bridge(SourceRef ref, Src s, Record r) {
        if (engine == null || s.projectionOnly) {
            return;
        }
        String name = engineStreamName(ref.stream());
        BridgeStream target = bridgeStreams.get(name);
        boolean pushed;
        try {
            if (target == null) {
                throw new IllegalStateException(bridgeState == BridgeState.CLOSED ? "the engine bridge was stopped"
                        : "engine stream " + name + " was not registered with createBridgeStream");
            }
            pushed = target.stream().tryPush(RdfMessageCodec.toStreamElement(r.statements(), r.eventTime()));
        } catch (RuntimeException e) {
            // an unregistered stream, a stopped bridge or a closing engine: the same as a dropped push.
            if (s.bridgeFailureLogged) {
                logger.debug("cqels-p2p live-view engine bridge push to {} failed", name, e);
            } else {   // the first failure per source is visible at default levels: it may be a real engine fault
                s.bridgeFailureLogged = true;
                logger.warn("cqels-p2p live-view engine bridge push to {} failed (later failures of this source at "
                        + "debug)", name, e);
            }
            pushed = false;
        }
        if (!pushed) {
            s.counters.merge(ENGINE_BRIDGE_DROPPED, 1L, Long::sum);
            degrade(s);
        }
    }
}
