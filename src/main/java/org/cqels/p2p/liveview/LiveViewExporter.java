package org.cqels.p2p.liveview;

import io.libp2p.core.PeerId;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.cqels.plugin.spi.StatementVisibility;
import org.eclipse.rdf4j.model.Statement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * The provider side of {@code /cqels/lv/1.0}: the exported streams ({@link ExportHandle}) and the subscriber
 * sessions they feed. One lock ({@code synchronized(this)}) orders every revision and every session
 * registration; it is never held across I/O — sessions only enqueue onto their own event loop under it, and
 * every policy read happens before it is taken.
 *
 * <p><b>Governance.</b> A policy is active when {@code policyActive} reports true or the
 * host's {@link StatementVisibility} reports {@link StatementVisibility#enforcementActive() enforcement}. With
 * no policy any reachable Noise peer may subscribe to the unrestricted scope (R12). With a policy and no seam
 * every SUBSCRIBE is refused with {@code REJECT unauthorised} (fail closed). With a policy and the seam, the
 * role is the subscriber's PeerID and the subscriber gets its own <b>scope</b>: the records whose every
 * statement is visible to the role (whole-observation rule — an observation with one hidden statement is
 * withheld entirely and counted {@code withheld}), numbered by a revision sequence of that scope alone, so a
 * hidden record consumes no revision and leaves no gap to infer it from. A role that sees none of the export is
 * admitted to an empty scope: admission never depends on what the export holds, so its answer tells a role
 * nothing about records hidden from it, and the role receives its first record once it is granted one. Every
 * judgement uses a {@link StatementVisibility#snapshot() snapshot}: a fresh one per
 * admission and per re-check tick; a write reuses the latest, at most one heartbeat old, so labels are read
 * when a record is written and a policy change reaches new writes within a heartbeat.
 *
 * <p>Policy reads may touch the repository, so admission and the revocation check run on this exporter's own
 * thread {@code cqels-p2p-lv-exporter} — never on an event loop, never under the lock. Every
 * {@code heartbeatMs} that thread re-evaluates every scope: a role that lost sight of a record it holds gets
 * {@code GAP revoked} and is closed; a role that gained sight of a withheld record gets {@code GAP scope} and
 * resynchronises into a rebuilt scope; a session admitted before the policy appeared gets one of the two.
 * A check that throws (the policy could not be read, or a role's scope could not be built) and a SUBSCRIBE that
 * arrives while the exporter closes are refused with the retryable {@code REJECT unavailable}: still fail
 * closed, but not a policy verdict, so the consumer backs off and retries.
 *
 * <p>A SUBSCRIBE takes a subscription slot (global and per peer) before its check is queued and keeps it until
 * the verdict or until its stream ends, so pending checks are bounded by the same caps as subscriptions; one
 * that finds no slot is refused at once with {@code REJECT limit}.
 */
public final class LiveViewExporter {

    private static final Logger logger = LoggerFactory.getLogger(LiveViewExporter.class);
    private static final long CLOSE_TIMEOUT_SECONDS = 10;
    private static final SecureRandom RANDOM = new SecureRandom();

    /** A queued admission check: its handle in the executor queue (cancelled on remove) and the check itself. */
    private record Pending(Future<?> queued, Runnable check) {
    }

    /**
     * The verdict of admission for one SUBSCRIBE: refused with the {@code refusal} to send ({@code unauthorised} by
     * the policy, {@code unavailable} when it could not be evaluated), or the unrestricted scope ({@code role}
     * null), or a role's.
     */
    record Admission(String refusal, String role) {
        static final Admission DENIED = new Admission("unauthorised", null);
        static final Admission UNAVAILABLE = new Admission("unavailable", null);
        static final Admission OPEN = new Admission(null, null);
    }

    private final LiveViewLimits limits;
    private final BooleanSupplier policyActive;
    private final StatementVisibility visibility;
    private final Map<String, ExportHandle> exports = new LinkedHashMap<>();
    private final Set<ExporterSession> sessions = new LinkedHashSet<>();
    private final Map<String, Long> counters = new LinkedHashMap<>();
    /** Sessions holding a subscription slot while their policy check is pending, with that queued check. */
    private final Map<ExporterSession, Pending> admitting = new LinkedHashMap<>();
    private final ScheduledThreadPoolExecutor admission;
    private volatile boolean closing;
    /** The latest policy snapshot and when it was taken; re-taken per admission and per re-check tick. */
    private volatile Taken taken;
    /**
     * Whether the last policy read found a policy in force; {@code true} until one succeeds and after one fails
     * (fail closed). Written only where the policy is read, so a reader that must not block (discovery) uses it.
     */
    private volatile boolean enforcing = true;

    /**
     * @param view   the seam's snapshot, {@code null} without the seam
     * @param active a policy is (or may be) in force: {@code policyActive}, or the snapshot's enforcement
     */
    private record Taken(StatementVisibility view, boolean active, long nanos) {
    }

    /** An exporter without the host's governance seam: any active policy refuses every subscription. */
    public LiveViewExporter(LiveViewLimits limits, BooleanSupplier policyActive) {
        this(limits, policyActive, null);
    }

    /** @param visibility the host's governance seam, or {@code null} when the host offers none */
    public LiveViewExporter(LiveViewLimits limits, BooleanSupplier policyActive, StatementVisibility visibility) {
        this.limits = limits;
        this.policyActive = policyActive;
        this.visibility = visibility;
        this.admission = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r, "cqels-p2p-lv-exporter");
            t.setDaemon(true);
            return t;
        });
        admission.setRemoveOnCancelPolicy(true);   // a check cancelled by remove() leaves the queue at once
        admission.scheduleWithFixedDelay(this::recheck, limits.heartbeatMs(), limits.heartbeatMs(),
                TimeUnit.MILLISECONDS);
    }

    /** Export a stream under a fresh generation (one generation per export; no history is persisted). */
    public synchronized ExportHandle export(SourceRef src) {
        LvFrame.requireFramable(src);
        if (exports.containsKey(src.stream())) {
            throw new IllegalArgumentException("stream already exported: " + src.stream());
        }
        byte[] g = new byte[8];
        RANDOM.nextBytes(g);
        ExportHandle handle = new ExportHandle(src, "g" + HexFormat.of().formatHex(g));
        exports.put(src.stream(), handle);
        return handle;
    }

    public synchronized List<ExportHandle> exports() {
        return List.copyOf(exports.values());
    }

    public synchronized Map<String, Long> counters() {
        return Map.copyOf(counters);
    }

    synchronized void count(String counter) {
        counters.merge(counter, 1L, Long::sum);
    }

    /**
     * The policy as one immutable {@link StatementVisibility#snapshot() snapshot} with whether it is in force: a
     * fresh one when {@code fresh} (admission, re-check tick), else the latest unless it is older than a
     * heartbeat. Taking one reads the repository, so never on an event loop and never under the lock.
     */
    private Taken policy(boolean fresh) {
        Taken t = taken;
        long now = System.nanoTime();
        if (fresh || t == null || now - t.nanos > TimeUnit.MILLISECONDS.toNanos(limits.heartbeatMs())) {
            try {
                StatementVisibility view = visibility == null ? null : visibility.snapshot();
                t = new Taken(view, policyActive.getAsBoolean() || (view != null && view.enforcementActive()), now);
            } catch (RuntimeException e) {
                enforcing = true;
                throw e;
            }
            taken = t;
            enforcing = t.active;
        }
        return t;
    }

    /**
     * Reserve a subscription slot for {@code session}, then evaluate the policy for its SUBSCRIBE off the event
     * loop and hand the verdict back to the session's loop ({@code then}). A throwing check (a policy read, or
     * building the role's scope) is logged and refuses with the retryable {@code unavailable}, as does a
     * SUBSCRIBE arriving while the exporter closes: an error is not a policy verdict. The slot is released by {@link #subscribe} or, if the stream ends first, by {@link #remove},
     * which also cancels the queued check, so stream churn during a slow policy read retains no tasks.
     *
     * @return {@code null} once the check is queued, or the {@code REJECT limit} to send when no slot is free
     */
    LvFrame admit(ExporterSession session, LvFrame sub, Consumer<Admission> then) {
        synchronized (this) {
            PeerId peer = session.peer();
            long perPeer = sessions.stream().filter(s -> peer.equals(s.peer())).count()
                    + admitting.keySet().stream().filter(s -> peer.equals(s.peer())).count();
            if (sessions.size() + admitting.size() >= limits.maxSubscriptions()
                    || perPeer >= limits.maxSubscriptionsPerPeer()) {
                return reject("limit");
            }
            Runnable check = () -> {
                synchronized (this) {
                    if (!admitting.containsKey(session)) {
                        return;   // the stream ended while the check was queued
                    }
                }
                if (closing) {
                    then.accept(Admission.UNAVAILABLE);   // never reads the policy once close() began
                    return;
                }
                Admission verdict;
                try {
                    verdict = decide(sub.fields.get("stream"), peer.toBase58());
                } catch (RuntimeException e) {
                    logger.warn("cqels-p2p live-view policy check failed — refusing the subscription for now", e);
                    verdict = Admission.UNAVAILABLE;
                }
                then.accept(verdict);
            };
            try {
                admitting.put(session, new Pending(admission.submit(check), check));   // the check waits for the lock
                return null;
            } catch (RejectedExecutionException e) {
                // closing: refuse below, outside the lock
            }
        }
        then.accept(Admission.UNAVAILABLE);
        return null;
    }

    /** Exporter thread: the admission verdict, building or reconciling the role's scope on the way. */
    private Admission decide(String stream, String role) {
        Taken policy = policy(true);
        StatementVisibility view = policy.view;
        if (!policy.active) {
            return Admission.OPEN;
        }
        if (view == null) {
            return Admission.DENIED;
        }
        ExportHandle h;
        synchronized (this) {
            h = exports.get(stream);
        }
        if (h == null) {
            return new Admission(null, role);   // subscribe() answers unknown-stream
        }
        Map<Set<String>, Boolean> verdicts = h.verdicts(view, role);
        synchronized (this) {
            Scope s = h.scopes.get(role);
            if (s != null && h.reconcile(s, verdicts) != null) {
                s = null;   // the policy moved under it: its sessions were told, the next scope is fresh
            }
            if (s == null) {
                h.newScope(role, verdicts);
            }
            return new Admission(null, role);
        }
    }

    /**
     * Exporter thread, every {@code heartbeatMs}: end every session whose role no longer sees exactly its
     * scope. When no policy is in force any more, every role scope ends with {@code GAP scope}, so its sessions
     * resync into the unrestricted scope instead of being starved by writes they can no longer be judged for. A
     * failing re-check ends every session it could not re-check (fail closed) with the retryable
     * {@code GAP unavailable}, not {@code revoked}, and never escapes, since an exception out of a periodic task
     * would cancel every later re-check. With no session it only keeps {@code enforcing} current (at most one
     * policy read per heartbeat).
     */
    private void recheck() {
        List<ExportHandle> handles;
        synchronized (this) {
            handles = sessions.isEmpty() ? null : List.copyOf(exports.values());
        }
        if (handles == null) {
            try {
                policy(false);
            } catch (Throwable e) {
                logger.debug("cqels-p2p live-view idle policy read failed — advertising as enforcing", e);
            }
            return;
        }
        try {
            Taken policy = policy(true);   // one snapshot per tick, shared by every role
            StatementVisibility view = policy.view;
            if (!policy.active) {
                synchronized (this) {
                    for (ExportHandle h : handles) {
                        h.scopes.values().forEach(s -> s.end("scope"));
                        h.scopes.clear();
                    }
                }
                return;
            }
            for (ExportHandle h : handles) {
                Set<String> roles = new LinkedHashSet<>();
                synchronized (this) {
                    roles.addAll(h.scopes.keySet());
                    for (ExporterSession s : h.all.sessions) {
                        roles.add(s.peer().toBase58());
                    }
                }
                Map<String, Map<Set<String>, Boolean>> verdicts = new HashMap<>();
                if (view != null) {
                    for (String role : roles) {
                        verdicts.put(role, h.verdicts(view, role));
                    }
                }
                synchronized (this) {
                    for (Iterator<Scope> it = h.scopes.values().iterator(); it.hasNext(); ) {
                        Scope s = it.next();
                        Map<Set<String>, Boolean> v = verdicts.get(s.role);
                        if (v != null && h.reconcile(s, v) != null) {
                            it.remove();
                        }
                    }
                    // admitted while no policy was active: never visible-checked, so never kept
                    for (ExporterSession x : List.copyOf(h.all.sessions)) {
                        Map<Set<String>, Boolean> v = verdicts.get(x.peer().toBase58());
                        boolean seesAll = v != null && h.all.current.values().stream().allMatch(r -> r.visible(v));
                        h.all.sessions.remove(x);
                        x.revoke(seesAll ? "scope" : "revoked", h.all.rev);
                    }
                }
            }
        } catch (Throwable e) {
            logger.warn("cqels-p2p live-view policy re-check failed — ending every subscription", e);
            try {
                synchronized (this) {
                    for (ExportHandle h : exports.values()) {
                        h.all.end("unavailable");
                        h.scopes.values().forEach(s -> s.end("unavailable"));
                        h.scopes.clear();
                    }
                }
            } catch (Throwable again) {
                logger.warn("cqels-p2p live-view could not end the subscriptions after a failed re-check", again);
            }
        }
    }

    /**
     * Decide a SUBSCRIBE (on {@code session}'s event loop, after {@link #admit}). On acceptance the session is
     * registered for live frames of its scope and handed its snapshot, or its resume replay, in the same
     * critical section, so no revision falls between the snapshot and the live stream.
     *
     * @return the ACCEPT or REJECT frame to send first
     */
    synchronized LvFrame subscribe(ExporterSession session, LvFrame sub, PeerId peer, Admission admitted)
            throws LvFrame.LvProtocolException {
        admitting.remove(session);   // the slot passes to the session below, or is freed by a REJECT
        if (closing) {
            // a check that passed its closing test before close() began: close() lists the sessions to shut down
            // under this lock, so registering one now would leave it without CLOSE shutdown
            return reject("unavailable");
        }
        ExportHandle h = exports.get(sub.get("stream"));
        if (h == null || !h.src.source().equals(sub.get("source"))) {
            return reject("unknown-stream");
        }
        if (!"ALL".equals(sub.get("filter"))) {
            return reject("unsupported-filter");
        }
        if (admitted.refusal() != null) {
            return reject(admitted.refusal());
        }
        if (sessions.size() >= limits.maxSubscriptions()
                || sessions.stream().filter(s -> peer.equals(s.peer())).count() >= limits.maxSubscriptionsPerPeer()) {
            return reject("limit");
        }
        Scope scope = admitted.role() == null ? h.all : h.scopes.get(admitted.role());
        if (scope == null) {
            return reject("limit");   // the scope was re-checked away since admission: retry, re-admitted afresh
        }
        String resumeGen = sub.fields.get("resumeGen");
        if (resumeGen != null) {
            long resumeRev = sub.getLong("resumeRev");
            if (!resumeGen.equals(h.gen) || !scope.hash.equals(sub.get("resumeScope"))
                    || resumeRev < scope.retainedFrom() || resumeRev > scope.rev) {
                return reject("history-unavailable");
            }
            register(session, scope);
            for (Retained f : scope.ring) {
                if (f.frame.getLong("rev") > resumeRev) {
                    session.enqueue(f.frame, f.bytes);
                }
            }
            return scope.accept("resume", resumeRev, session.window());
        }
        if (scope.current.size() > Math.min(limits.maxSnapshotRecords(), sub.getLong("maxRecords"))
                || scope.bytes > Math.min(limits.maxSnapshotBytes(), sub.getLong("maxBytes"))) {
            return reject("limit");
        }
        register(session, scope);
        List<LvFrame> snapshot = new ArrayList<>(scope.current.size());
        for (Stored s : scope.current.values()) {
            snapshot.add(LvFrame.withBody(Type.SNAP, s.statements, "obs", s.obs, "rev", s.rev, "t", s.t));
        }
        session.beginSnapshot(snapshot, scope.rev, scope.tmax);
        return scope.accept("snapshot", scope.rev, session.window());
    }

    private void register(ExporterSession session, Scope scope) {
        sessions.add(session);
        scope.sessions.add(session);
        session.accepted(scope);
    }

    private LvFrame reject(String reason) {
        counters.merge("rejected:" + reason, 1L, Long::sum);
        return LvFrame.of(Type.REJECT, "reason", reason);
    }

    /** Enqueue a FRONTIER heartbeat for {@code session} at its scope's current revision, in revision order. */
    synchronized void heartbeat(ExporterSession session, Scope scope) {
        if (scope.sessions.contains(session)) {
            session.enqueue(scope.frontierFrame(), 0);
        }
    }

    /** For tests: the tasks waiting on the exporter thread (queued checks and the re-check tick). */
    int queuedTasks() {
        return admission.getQueue().size();
    }

    /** For tests: SUBSCRIBEs holding a subscription slot while their policy check is pending. */
    synchronized int pendingAdmissions() {
        return admitting.size();
    }

    synchronized void remove(ExporterSession session) {
        Pending check = admitting.remove(session);
        if (check != null) {
            check.queued.cancel(false);   // leaves the queue; one already running finds no slot and does nothing
        }
        sessions.remove(session);
        for (ExportHandle h : exports.values()) {
            h.all.sessions.remove(session);
            h.scopes.values().forEach(s -> s.sessions.remove(session));
        }
    }

    /**
     * Send every session {@code CLOSE shutdown}, wait (bounded) for the streams to close, and stop the admission
     * thread.
     *
     * @throws IllegalStateException if the admission thread did not stop in time (close stays retryable)
     */
    public void close() throws Exception {
        closing = true;
        // shutdown, not shutdownNow: interrupting a policy check inside the store (e.g. a NIO-backed NativeStore)
        // can close its FileChannel. A running check finishes; queued ones are drained and answered here.
        admission.shutdown();
        List<Runnable> drained = new ArrayList<>();
        admission.getQueue().drainTo(drained);
        List<Runnable> unanswered = new ArrayList<>();
        synchronized (this) {
            admitting.values().stream().filter(p -> drained.contains(p.queued)).forEach(p -> unanswered.add(p.check));
        }
        // a check that never ran answers unavailable (closing), without reading the policy; the drained task itself
        // would only cancel, as the executor is shut down
        unanswered.forEach(Runnable::run);
        List<CompletableFuture<?>> ending = new ArrayList<>();
        synchronized (this) {
            for (ExporterSession s : sessions) {
                ending.add(s.shutdown());
            }
        }
        CompletableFuture.allOf(ending.toArray(CompletableFuture[]::new))
                .get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!admission.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            throw new IllegalStateException("cqels-p2p-lv-exporter did not stop within " + CLOSE_TIMEOUT_SECONDS + " s");
        }
    }

    /**
     * One record as a scope holds it. {@code original} is the statement set as handed to the handle, which a scope
     * re-skolemises at its own revision; {@code labels} is the distinct label set of each statement, or
     * {@code null} when it was written while no policy was enforced.
     */
    private record Stored(String obs, long rev, long t, List<Statement> statements, int bytes,
                          List<Statement> original, Set<Set<String>> labels) {

        boolean visible(Map<Set<String>, Boolean> verdicts) {
            return LiveViewExporter.visible(labels, verdicts);
        }
    }

    /** Whole-observation rule: visible only if every statement's label set is (unknown counts as hidden). */
    private static boolean visible(Set<Set<String>> labels, Map<Set<String>, Boolean> verdicts) {
        return labels != null && labels.stream().allMatch(l -> Boolean.TRUE.equals(verdicts.get(l)));
    }

    /** A record frame kept for resume, with its body bytes as framed and its body's label sets (none for a WDR). */
    private record Retained(LvFrame frame, int bytes, Set<Set<String>> labels) {
    }

    /**
     * A revision sequence of one export as one audience sees it: the unrestricted scope ({@code role} null)
     * holds every record at the handle's own revisions; a role's scope holds only the records visible to it, at
     * revisions of its own. Each keeps the current-record map a snapshot is read from (copy-on-read under the
     * exporter lock — not the RDF4J store) and a ring of its last {@code retainRevs} record frames (at most
     * {@code retainBytes} of bodies) for resume.
     */
    final class Scope {
        private final ExportHandle handle;
        private final String role;
        private final String hash;
        private final LinkedHashMap<String, Stored> current = new LinkedHashMap<>();
        private final ArrayDeque<Retained> ring = new ArrayDeque<>();
        private long ringBytes;
        private final Set<ExporterSession> sessions = new LinkedHashSet<>();
        private long rev;
        private long bytes;
        /** Event-time high-watermark: max t over every insert/replace/withdraw and explicit frontier it saw. */
        private long tmax = Long.MIN_VALUE;

        private Scope(ExportHandle handle, String role, String hash) {
            this.handle = handle;
            this.role = role;
            this.hash = hash;
        }

        private long retainedFrom() {
            return ring.isEmpty() ? rev : Long.parseLong(ring.peekFirst().frame.fields.get("rev")) - 1;
        }

        /** Write {@code original} as the next revision; validates before a revision is consumed. */
        private long put(Type type, String obs, long eventTime, List<Statement> original, Set<Set<String>> labels) {
            return prepare(type, obs, eventTime, original, labels).getAsLong();
        }

        /**
         * Validate {@code original} as the next revision without consuming it; the returned commit writes it. Only
         * one prepared write of a scope may be committed, and nothing else may write the scope in between.
         */
        private LongSupplier prepare(Type type, String obs, long eventTime, List<Statement> original,
                                     Set<Set<String>> labels) {
            long next = rev + 1;
            // a role scope restarts its revisions at 1: its scope hash keeps its skolem IRIs apart from every other
            List<Statement> skolemised = LvFrame.skolemise(handle.skolemNs,
                    role == null ? handle.gen : handle.gen + "-" + hash, next, original);
            LvFrame frame = LvFrame.withBody(type, skolemised, "obs", obs, "rev", next, "t", eventTime);
            int size = LvFrame.bodyBytes(skolemised);
            if (size > limits.maxBodyBytes()) {
                throw new IllegalArgumentException("record body exceeds " + limits.maxBodyBytes() + " bytes");
            }
            // validates the header tokens (obs) before a revision is consumed, for every frame this record
            // can ever travel in: SNAP is the widest type with the same obs/rev/t fields as INS, REP and the
            // later WDR, and the WDR goes out at a later revision, so the check reserves the widest rev
            LvFrame.withBody(Type.SNAP, skolemised, "obs", obs, "rev", Long.MAX_VALUE, "t", eventTime).encode();
            Stored prior = current.get(obs);
            if (role == null) {   // the unrestricted scope holds every record: the export's own bounds
                if (prior == null && current.size() >= limits.maxExportRecords()) {
                    throw new IllegalArgumentException("export holds " + limits.maxExportRecords()
                            + " records (" + LiveViewLimits.PREFIX + "MAX_EXPORT_RECORDS)");
                }
                if (bytes + size - (prior == null ? 0 : prior.bytes) > limits.maxExportBytes()) {
                    throw new IllegalArgumentException("export would exceed " + limits.maxExportBytes()
                            + " body bytes (" + LiveViewLimits.PREFIX + "MAX_EXPORT_BYTES)");
                }
            }
            return () -> {
                rev = next;
                Stored old = current.put(obs, new Stored(obs, rev, eventTime, skolemised, size, original, labels));
                bytes += size - (old == null ? 0 : old.bytes);
                tmax = Math.max(tmax, eventTime);
                return publish(frame, size, labels);
            };
        }

        private long withdraw(String obs) {
            Stored old = current.remove(obs);
            bytes -= old.bytes;
            tmax = Math.max(tmax, old.t);
            return publish(LvFrame.of(Type.WDR, "obs", obs, "rev", ++rev, "t", old.t), 0, Set.of());
        }

        private long publish(LvFrame frame, int size, Set<Set<String>> labels) {
            ring.addLast(new Retained(frame, size, labels == null ? Set.of() : labels));
            ringBytes += size;
            while (ring.size() > limits.retainRevs() || ringBytes > limits.retainBytes()) {
                ringBytes -= ring.removeFirst().bytes;
            }
            for (ExporterSession s : sessions) {
                s.enqueue(frame, size);
            }
            return rev;
        }

        /** Tell every session {@code GAP reason} and close it; the scope keeps no session. */
        private void end(String reason) {
            for (ExporterSession s : List.copyOf(sessions)) {
                s.revoke(reason, rev);
            }
            sessions.clear();
        }

        private LvFrame accept(String mode, long upperRev, long credit) {
            return LvFrame.of(Type.ACCEPT, "source", handle.src.source(), "gen", handle.gen, "mode", mode,
                    "snapshotUpperRev", upperRev, "retainedFrom", retainedFrom(), "scopeHash", hash,
                    "credit", credit);
        }

        LvFrame frontierFrame() {
            // the high-watermark too: a withdrawn latest record must not pull a consumer's frontier back
            return LvFrame.of(Type.FRONTIER, "rev", rev, "t", Math.max(handle.frontier, tmax));
        }
    }

    /**
     * One exported stream: assigns revisions to its unrestricted scope, which holds every record, and keeps one
     * further scope per governed role (bounded by {@code maxSubscriptions}; the oldest idle one is evicted, and
     * a resume cursor for it then falls back to a fresh snapshot). Every method is atomic with respect to the
     * exporter lock.
     */
    public final class ExportHandle {
        private final SourceRef src;
        private final String gen;
        private final String skolemNs;
        private final Scope all;
        private final LinkedHashMap<String, Scope> scopes = new LinkedHashMap<>();
        /** Explicit frontier; MIN_VALUE until set, like tmax, so a heartbeat never invents a time-zero watermark. */
        private long frontier = Long.MIN_VALUE;
        private long scopeEpoch;

        private ExportHandle(SourceRef src, String gen) {
            this.src = src;
            this.gen = gen;
            this.skolemNs = LvFrame.skolemNamespace(src);
            this.all = new Scope(this, null, scopeHash("ALL|" + src.source() + "|" + src.stream()));
        }

        public SourceRef source() {
            return src;
        }

        public String gen() {
            return gen;
        }

        public long rev() {
            synchronized (LiveViewExporter.this) {
                return all.rev;
            }
        }

        public int records() {
            synchronized (LiveViewExporter.this) {
                return all.current.size();
            }
        }

        /** The oldest revision a resume cursor may name (everything after it is retained). */
        public long retainedFrom() {
            synchronized (LiveViewExporter.this) {
                return all.retainedFrom();
            }
        }

        /**
         * The {@code retainedFrom} to gossip: {@code 0} while a policy is (or may be) in force, since the
         * unrestricted scope's value follows every write, hidden ones included, and would show their volume and
         * rate to every peer. Never reads the policy (the discovery thread must not block on a slow seam): it uses
         * the last policy read of the exporter thread, and advertises {@code 0} before the first and after a
         * failed one.
         */
        public long advertisedRetainedFrom() {
            return enforcing ? 0 : retainedFrom();
        }

        /** The body bytes the unrestricted scope holds now (what {@code CQELS_P2P_LV_MAX_EXPORT_BYTES} caps). */
        public long bytes() {
            synchronized (LiveViewExporter.this) {
                return all.bytes;
            }
        }

        /**
         * An upper bound of the body bytes {@code statements} would add to {@link #bytes()} if inserted now: the
         * body skolemised at the widest revision. A feed uses it to withdraw before an insert would pass the cap.
         */
        public int bodyBytesBound(Collection<Statement> statements) {
            return LvFrame.bodyBytes(LvFrame.skolemise(skolemNs, gen, Long.MAX_VALUE, statements));
        }

        /**
         * Tell every subscriber of this export {@code GAP <reason>} and close its session, as a policy change does
         * ({@code revoked}, {@code scope}): each reconnects and takes a fresh snapshot. Each session sent the GAP
         * counts {@code reason} in the exporter's counters.
         *
         * @param reason a frame-header token: printable ASCII without spaces
         */
        public void gap(String reason) {
            synchronized (LiveViewExporter.this) {
                for (Scope s : allScopes()) {
                    s.end(reason);
                }
            }
        }

        public int subscribers() {
            synchronized (LiveViewExporter.this) {
                return all.sessions.size() + scopes.values().stream().mapToInt(s -> s.sessions.size()).sum();
            }
        }

        /**
         * @param obs the observation id, a frame-header token: printable ASCII without spaces (no character at
         *            or below 0x20 or above 0x7E, so a non-ASCII IRI is refused), short enough that its frame
         *            header fits the 1 KiB cap at a 19-digit revision
         * @return the revision assigned; {@code statements} are skolemised at it
         * @throws IllegalArgumentException for such an id, or a record outside the limits (no revision consumed)
         */
        public long insert(String obs, long eventTime, Collection<Statement> statements) {
            return write(Type.INS, obs, eventTime, statements);
        }

        /** Whole-record replace (a changed event time is a replace too, not WDR+INS). */
        public long replace(String obs, long eventTime, Collection<Statement> statements) {
            return write(Type.REP, obs, eventTime, statements);
        }

        public long withdraw(String obs) {
            synchronized (LiveViewExporter.this) {
                if (!all.current.containsKey(obs)) {
                    throw new IllegalArgumentException("not exported: " + obs);
                }
                long r = all.withdraw(obs);
                for (Scope s : scopes.values()) {
                    if (s.current.containsKey(obs)) {
                        s.withdraw(obs);
                    }
                }
                return r;
            }
        }

        /** Assert "no observation with event time below {@code t} will follow" and tell every subscriber. */
        public void frontier(long t) {
            synchronized (LiveViewExporter.this) {
                frontier = Math.max(frontier, t);
                for (Scope s : allScopes()) {
                    s.tmax = Math.max(s.tmax, t);
                    for (ExporterSession x : s.sessions) {
                        x.enqueue(s.frontierFrame(), 0);
                    }
                }
            }
        }

        private List<Scope> allScopes() {
            List<Scope> list = new ArrayList<>(scopes.size() + 1);
            list.add(all);
            list.addAll(scopes.values());
            return list;
        }

        /**
         * Whether {@code statements} could be inserted into an empty export now, without writing anything: the
         * checks {@link #insert} makes before it takes a revision (statement count, reserved IRIs and graphs, a role
         * scope's longer skolem IRIs), then the body against {@code CQELS_P2P_LV_MAX_BODY_BYTES} and
         * {@code CQELS_P2P_LV_MAX_EXPORT_BYTES}, both at the widest revision ({@link #bodyBytesBound}), so a record
         * it accepts never fails them. It does not look at what the export holds: the record cap and the bytes
         * already held are the caller's to make room for.
         *
         * @return the {@link #bodyBytesBound} of {@code statements} it computed, for the caller to make room with
         * @throws IllegalArgumentException for a record {@code insert} would refuse whatever the export holds
         */
        public int checkInsertable(Collection<Statement> statements) {
            checkRecord(statements);
            int bound = bodyBytesBound(statements);
            if (bound > limits.maxBodyBytes()) {
                throw new IllegalArgumentException("record body exceeds " + limits.maxBodyBytes() + " bytes");
            }
            if (bound > limits.maxExportBytes()) {
                throw new IllegalArgumentException("record body exceeds the export's " + limits.maxExportBytes()
                        + " body bytes (" + LiveViewLimits.PREFIX + "MAX_EXPORT_BYTES)");
            }
            return bound;
        }

        /** The record-shape checks of {@link #write}, which take no lock and consume no revision. */
        private void checkRecord(Collection<Statement> statements) {
            if (statements.isEmpty() || statements.size() > limits.maxStatements()) {
                throw new IllegalArgumentException("a record has 1.." + limits.maxStatements() + " statements");
            }
            if (LvFrame.usesSkolemNamespace(statements)) {
                throw new IllegalArgumentException("a record may not use " + LvFrame.SKOLEM_PREFIX
                        + " IRIs: the exporter mints them for its own blank nodes");
            }
            if (LvFrame.usesTripleTerm(statements)) {
                throw new IllegalArgumentException("a record may not hold a triple term: consumers reject it");
            }
            if (LvFrame.usesBaseDirection(statements)) {
                throw new IllegalArgumentException("a record may not hold a language tag with a base direction (--): "
                        + "consumers reject it");
            }
            if (LvFrame.usesReservedContext(statements)) {
                throw new IllegalArgumentException("a record may not use a " + LvFrame.RESERVED_CONTEXT_PREFIX
                        + " graph: consumers reject it");
            }
            if (visibility != null) {
                // a role scope built later holds this record too, with longer skolem IRIs (scope hash, and a
                // revision of up to 19 digits): it must fit there, or that scope could never be built
                int roleBytes = LvFrame.bodyBytes(LvFrame.skolemise(skolemNs, gen + "-" + "0".repeat(16),
                        Long.MAX_VALUE, List.copyOf(statements)));
                if (roleBytes > limits.maxBodyBytes()) {
                    throw new IllegalArgumentException("record body exceeds " + limits.maxBodyBytes()
                            + " bytes in a role scope");
                }
            }
        }

        private long write(Type type, String obs, long eventTime, Collection<Statement> statements) {
            checkRecord(statements);
            List<Statement> original = List.copyOf(statements);
            // judged before the lock against the latest snapshot (at most a heartbeat old): labels (null while no
            // policy is enforced) and each role's verdicts
            Taken policy = visibility == null ? null : policy(false);
            StatementVisibility view = policy == null ? null : policy.view;
            Set<Set<String>> labels = policy != null && policy.active ? labelsOf(view, original) : null;
            Map<String, Map<Set<String>, Boolean>> verdicts = new HashMap<>();
            if (labels != null) {
                List<String> roles;
                synchronized (LiveViewExporter.this) {
                    roles = List.copyOf(scopes.keySet());
                }
                for (String role : roles) {
                    Map<Set<String>, Boolean> v = new HashMap<>();
                    labels.forEach(l -> v.put(l, view.visible(l, role)));
                    verdicts.put(role, v);
                }
            }
            synchronized (LiveViewExporter.this) {
                boolean present = all.current.containsKey(obs);
                if (present != (type == Type.REP)) {
                    throw new IllegalArgumentException((present ? "already exported: " : "not exported: ") + obs);
                }
                // every scope's body is validated before any scope is written: a role scope's skolem IRIs are
                // longer, so its body may exceed the limit where the unrestricted one does not
                LongSupplier writeAll = all.prepare(type, obs, eventTime, original, labels);
                Map<Scope, LongSupplier> puts = new HashMap<>();
                for (Scope s : scopes.values()) {
                    // a role created after the reads above has no verdict: withheld, and the re-check widens it
                    if (visible(labels, verdicts.getOrDefault(s.role, Map.of()))) {
                        puts.put(s, s.prepare(s.current.containsKey(obs) ? Type.REP : Type.INS, obs, eventTime,
                                original, labels));
                    }
                }
                long r = writeAll.getAsLong();
                for (Scope s : scopes.values()) {
                    boolean held = s.current.containsKey(obs);
                    if (puts.containsKey(s)) {
                        puts.get(s).getAsLong();
                    } else {
                        count("withheld");
                        if (held) {
                            s.withdraw(obs);   // it was visible: the subscriber must not keep the old version
                        }
                    }
                }
                return r;
            }
        }

        /** Exporter thread: label the records written without labels, then each label set's verdict for {@code role}. */
        private Map<Set<String>, Boolean> verdicts(StatementVisibility view, String role) {
            Map<String, Stored> unlabelled = new LinkedHashMap<>();
            synchronized (LiveViewExporter.this) {
                all.current.values().stream().filter(s -> s.labels == null).forEach(s -> unlabelled.put(s.obs, s));
            }
            Map<String, Set<Set<String>>> labelled = new HashMap<>();
            unlabelled.forEach((obs, s) -> labelled.put(obs, labelsOf(view, s.original)));
            Set<Set<String>> distinct = new LinkedHashSet<>();
            synchronized (LiveViewExporter.this) {
                labelled.forEach((obs, l) -> {
                    Stored s = all.current.get(obs);
                    if (s == unlabelled.get(obs)) {
                        all.current.put(obs, new Stored(s.obs, s.rev, s.t, s.statements, s.bytes, s.original, l));
                    }
                });
                all.current.values().stream().filter(s -> s.labels != null).forEach(s -> distinct.addAll(s.labels));
                Scope scoped = scopes.get(role);
                if (scoped != null) {
                    scoped.ring.forEach(f -> distinct.addAll(f.labels));   // retained bodies, judged for resume
                }
            }
            Map<Set<String>, Boolean> verdicts = new HashMap<>();
            distinct.forEach(l -> verdicts.put(l, view.visible(l, role)));
            return verdicts;
        }

        /** Under the lock: a new scope of {@code role} holding the records visible under {@code verdicts}. */
        private Scope newScope(String role, Map<Set<String>, Boolean> verdicts) {
            if (scopes.size() >= limits.maxSubscriptions()) {
                scopes.values().stream().filter(s -> s.sessions.isEmpty()).findFirst()
                        .ifPresent(idle -> scopes.remove(idle.role));
            }
            Scope s = new Scope(this, role,
                    scopeHash("ROLE|" + src.source() + "|" + src.stream() + "|" + role + "|" + ++scopeEpoch));
            for (Stored r : all.current.values()) {
                if (r.visible(verdicts)) {
                    s.put(Type.INS, r.obs, r.t, r.original, r.labels);
                } else {
                    count("withheld");
                }
            }
            s.tmax = Math.max(s.tmax, frontier);
            s.ring.clear();   // a fresh scope has no history to resume from
            s.ringBytes = 0;
            scopes.put(role, s);
            return s;
        }

        /**
         * Under the lock: compare {@code s} with {@code verdicts} (records whose label sets were not judged are
         * skipped). A held record now hidden ends the scope with {@code GAP revoked}; a withheld record now visible
         * ends it with {@code GAP scope}. The caller removes an ended scope. A scope that still matches but retains
         * a body now hidden (a record withdrawn or replaced since) drops its resume history, so a cursor into it
         * gets {@code REJECT history-unavailable} and a fresh snapshot instead of a replay of that body.
         *
         * @return the reason the scope ended, or {@code null} if it still matches
         */
        private String reconcile(Scope s, Map<Set<String>, Boolean> verdicts) {
            boolean narrowed = false;
            boolean widened = false;
            for (Stored r : all.current.values()) {
                if (r.labels == null || !verdicts.keySet().containsAll(r.labels)) {
                    continue;
                }
                boolean visible = r.visible(verdicts);
                boolean held = s.current.containsKey(r.obs);
                narrowed |= held && !visible;
                widened |= !held && visible;
            }
            String reason = narrowed ? "revoked" : widened ? "scope" : null;
            if (reason != null) {
                s.end(reason);
            } else if (s.ring.stream().anyMatch(f -> f.labels.stream()
                    .anyMatch(l -> Boolean.FALSE.equals(verdicts.get(l))))) {
                s.ring.clear();
                s.ringBytes = 0;
            }
            return reason;
        }

        private Set<Set<String>> labelsOf(StatementVisibility view, List<Statement> statements) {
            Set<Set<String>> labels = new LinkedHashSet<>();
            for (Statement st : statements) {
                labels.add(Set.copyOf(view.labelsOf(st)));
            }
            return labels;
        }
    }

    /** A stable digest of a scope, bound into every cursor of it. */
    private static String scopeHash(String scope) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256").digest(scope.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is mandatory on every JVM", e);
        }
    }
}
