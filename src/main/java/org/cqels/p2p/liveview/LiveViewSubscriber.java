package org.cqels.p2p.liveview;

import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.StreamPromise;
import io.libp2p.core.multiformats.Multiaddr;
import org.cqels.p2p.relay.HubRelayTransport;
import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The consumer side: keeps each configured subscription connected (dial, bounded exponential backoff, resume
 * from the view's cursor) and runs the STALE check, on one daemon scheduler thread
 * {@code cqels-p2p-lv-subscriber}. Never blocks an event loop: dials complete asynchronously and sessions
 * report back through {@link #live} / {@link #ended}.
 *
 * <p><b>Resync pacing.</b> A session that ends asking for an immediate resync (gap, overflow,
 * {@code history-unavailable}) gets one; the next such request backs off like a failed dial, so a cause that
 * persists (a provider that GAPs after every ACCEPT, a live buffer that overflows during every large snapshot)
 * costs one snapshot per backoff step, not back-to-back snapshots. The backoff and the immediate resync are
 * restored only when a session that stayed LIVE for at least one {@code heartbeatMs} period ends.
 */
public final class LiveViewSubscriber implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(LiveViewSubscriber.class);

    private static final long BACKOFF_BASE_MS = 100;
    private static final long BACKOFF_MAX_MS = 5_000;
    private static final long CLOSE_TIMEOUT_SECONDS = 10;

    /** @param address the provider's multiaddr including {@code /p2p/<PeerID>} */
    public record Target(String address, SourceRef src) {
        /** The PeerID (base58) the address reaches: the target, not the hub, of a relay address. */
        String peer() {
            return HubRelayTransport.peerOf(Multiaddr.fromString(address)).toBase58();
        }
    }

    private final Host host;
    private final LiveViewProtocol binding;
    private final LiveView view;
    private final LiveViewLimits limits;
    private final ScheduledExecutorService scheduler;
    private final Set<Target> targets = ConcurrentHashMap.newKeySet();
    private final Map<Target, SubscriberSession> active = new ConcurrentHashMap<>();
    private final Map<Target, Integer> failures = new ConcurrentHashMap<>();
    /** Targets that used their immediate resync since their last stable LIVE period. */
    private final Set<Target> resynced = ConcurrentHashMap.newKeySet();
    /** When the target's current session reached LIVE ({@link System#nanoTime}). */
    private final Map<Target, Long> liveSince = new ConcurrentHashMap<>();
    /**
     * Per-target dial generation: only the latest attempt may bind (an unsubscribe/re-subscribe races a dial).
     * Drawn from one sequence, so an unsubscribe can drop the entry without a re-subscription reusing a number.
     */
    private final Map<Target, Long> attempts = new ConcurrentHashMap<>();
    private final AtomicLong attemptSeq = new AtomicLong();
    private final Set<CompletableFuture<?>> dialing = ConcurrentHashMap.newKeySet();
    /** The target each discovered source dials (one owner per source). */
    private final Map<SourceRef, Target> discovered = new ConcurrentHashMap<>();
    private volatile boolean closed;
    /** Orders a dial's currency check and bind against {@link #unsubscribe}; never held across I/O or a wait. */
    private final Object lifecycle = new Object();
    /** Test probe: runs in a dial's completion between its currency check and its bind ({@code null} = none). */
    volatile Runnable bindProbe;
    /** Test probe: runs in {@link #unsubscribe} once the target is removed, before its session is shut down. */
    volatile Runnable unsubscribeProbe;

    public LiveViewSubscriber(Host host, LiveViewProtocol binding, LiveView view, LiveViewLimits limits) {
        this.host = host;
        this.binding = binding;
        this.view = view;
        this.limits = limits;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "cqels-p2p-lv-subscriber");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleWithFixedDelay(() -> {
            view.checkStale(System.nanoTime());
            reclaim();
        }, limits.heartbeatMs(), limits.heartbeatMs(), TimeUnit.MILLISECONDS);
    }

    public LiveView view() {
        return view;
    }

    /** The subscriptions, by source, with the address each one dials. */
    public Map<SourceRef, String> targets() {
        Map<SourceRef, String> out = new LinkedHashMap<>();
        targets.forEach(t -> out.put(t.src(), t.address()));
        return out;
    }

    /**
     * An operator subscription: subscribe {@code src} at {@code address}; the same subscription again is a no-op,
     * and so is the same source at another address of the same provider (PeerID): the first address is kept, with
     * a warning. It also takes over a discovered source at the same address, which is the only way to dial a
     * source discovery left REVOKED by that provider again.
     *
     * @throws IllegalArgumentException if {@code address} is not a multiaddr ending in {@code /p2p/<PeerID>}, or
     *                                  if {@code src} is already subscribed at another provider (the view keeps
     *                                  one cursor and generation per source, so two providers would clobber it),
     *                                  or if {@code src} cannot be framed ({@link LiveView#requireFramable})
     */
    public void subscribe(String address, SourceRef src) {
        if (HubRelayTransport.targetOf(Multiaddr.fromString(address)) == null) {
            throw new IllegalArgumentException("live-view subscription address lacks /p2p/<PeerID> (after /p2p-circuit "
                    + "for a relay address): " + address);
        }
        LvFrame.requireFramable(src);
        Target t = new Target(address, src);
        Target refused = null;
        synchronized (lifecycle) {
            for (Target other : targets) {
                if (other.src().equals(src) && !other.equals(t)) {
                    if (other.equals(discovered.get(src)) && view.revokedBy(src, other.peer())) {
                        refused = other;   // a discovered target its provider refused: this address replaces it
                        continue;
                    }
                    if (HubRelayTransport.targetOf(Multiaddr.fromString(other.address()))
                            .equals(HubRelayTransport.targetOf(Multiaddr.fromString(address)))) {
                        logger.warn("cqels-p2p live-view source {} {} is already subscribed at {} (same peer): "
                                + "keeping that address, ignoring {}", src.source(), src.stream(), other.address(),
                                address);
                        return;
                    }
                    throw new IllegalArgumentException("live-view source " + src.source() + " " + src.stream()
                            + " is already subscribed at another provider, " + other.address());
                }
            }
            if (refused != null) {
                discovered.remove(src, refused);
                targets.remove(refused);
            }
            boolean takenOver = discovered.remove(src, t) && view.coverage(src) == LiveView.Coverage.REVOKED;
            if (!targets.add(t) && !takenOver) {
                return;
            }
        }
        if (refused != null) {
            failures.remove(refused);
            resynced.remove(refused);
            liveSince.remove(refused);
            attempts.remove(refused);
        }
        scheduler.execute(() -> connect(t));
    }

    private void dial(Target t) {
        synchronized (lifecycle) {
            if (!targets.add(t)) {
                return;
            }
        }
        scheduler.execute(() -> connect(t));
    }

    /**
     * Stop a subscription: {@code CLOSE unsubscribe}; its records stay in the view (connection CLOSED). A target
     * that is not subscribed is a no-op. The backoff state goes with it, so a re-subscription starts afresh.
     */
    public void unsubscribe(String address, SourceRef src) {
        unsubscribe(address, src, null);
    }

    /** @param coverage set now, and again once the session (if any) handled its last frame; never over REVOKED */
    private void unsubscribe(String address, SourceRef src, LiveView.Coverage coverage) {
        Target t = new Target(address, src);
        SubscriberSession s;
        synchronized (lifecycle) {   // atomic with a dial's currency check and bind (see connect)
            if (!targets.remove(t)) {
                return;
            }
            s = active.get(t);
            // before the lock is released: a re-subscription racing this one must never lose its new state
            failures.remove(t);
            resynced.remove(t);
            liveSince.remove(t);
            attempts.remove(t);
        }
        Runnable probe = unsubscribeProbe;
        if (probe != null) {
            probe.run();
        }
        if (coverage != null) {
            view.coverageUnlessRevoked(src, coverage);
        }
        if (s != null) {
            s.shutdown("unsubscribe", coverage);   // again after its last frame: one read meanwhile may mark it FRESH
        } else {
            view.connection(src, Connection.CLOSED);
        }
    }

    /**
     * Discovery took {@code src} up from an advert by the provider at {@code address}: a dial
     * candidate, nothing more — the SUBSCRIBE goes through that exporter's own admission. Idempotent for an
     * unchanged advert. A generation other than the installed one is a RESYNC: the cursor is dropped (coverage
     * GEN_CHANGED) so the next SUBSCRIBE takes a fresh snapshot. A new address replaces the old target. A source
     * subscribed by configuration, or one no SUBSCRIBE can carry ({@link #subscribable}), is left alone. A
     * discovered source is projection-only: it is never pushed to the engine bridge (it bypassed the configured
     * engine-stream collision check). A source a provider refused or revoked stays REVOKED for that provider: no
     * advert of it from the same PeerID re-dials it (whatever its address or generation), only an operator
     * {@link #subscribe}. An advert from another owner is dialed again, so a peer that takes over an advert and
     * refuses cannot block the source for good.
     */
    public synchronized void discovered(String address, SourceRef src, String gen) {
        if (closed || !subscribable(src) || targets.stream().anyMatch(t -> t.src().equals(src) && !t.equals(discovered.get(src)))
                || view.revokedBy(src, new Target(address, src).peer())) {
            return;
        }
        LiveView.Cursor cursor = view.cursor(src);
        if (cursor != null && !cursor.gen().equals(gen)) {
            view.clearCursor(src);
            view.count(src, LiveView.RESYNCS);
            view.coverage(src, LiveView.Coverage.GEN_CHANGED);
        }
        Target old = discovered.get(src);
        if (old != null && old.address().equals(address)) {
            return;
        }
        if (old != null) {
            unsubscribe(old.address(), src);
        }
        view.projectionOnly(src);
        discovered.put(src, new Target(address, src));
        view.count(src, LiveView.DISCOVERED);
        view.connection(src, Connection.DISCOVERED);
        dial(discovered.get(src));
    }

    /** Whether a SUBSCRIBE for {@code src} can be encoded (printable-ASCII identifiers within the header cap). */
    public boolean subscribable(SourceRef src) {
        return SubscriberSession.subscribable(src, limits);
    }

    /**
     * The provider of discovered {@code src} let its lease pass, or stopped advertising it: stop
     * dialing it and report coverage EXPIRED; its records stay in the view. A later advert takes it up again,
     * resuming from the cursor where the provider still retains it. A REVOKED source stays REVOKED.
     */
    public synchronized void expire(SourceRef src) {
        Target t = discovered.remove(src);
        if (t == null) {
            return;
        }
        view.count(src, LiveView.LEASE_EXPIRED);
        unsubscribe(t.address(), src, LiveView.Coverage.EXPIRED);   // never over REVOKED, however late
    }

    private void connect(Target t) {
        if (closed || !targets.contains(t)) {
            return;
        }
        synchronized (lifecycle) {   // atomic with an operator subscribe() taking the target over
            if (t.equals(discovered.get(t.src())) && view.revokedBy(t.src(), t.peer())) {
                targets.remove(t);   // a discovered source this provider refused or revoked is not re-dialed
                return;
            }
        }
        if (active.containsKey(t)) {
            schedule(t, false);   // re-subscribed while the previous stream is still ending
            return;
        }
        long attempt = attemptSeq.incrementAndGet();
        synchronized (lifecycle) {   // never records an attempt for a target an unsubscribe just removed
            if (closed || !targets.contains(t)) {
                return;
            }
            attempts.put(t, attempt);
        }
        Multiaddr addr = Multiaddr.fromString(t.address());
        PeerId peer = HubRelayTransport.peerOf(addr);   // the target, also behind a relay hub
        StreamPromise<?> promise;
        try {
            promise = binding.dial(host, peer, addr);
        } catch (RuntimeException e) {
            // A dial that throws synchronously (e.g. the host is stopping) is a failed attempt like any other.
            retry(t, Connection.DISCONNECTED, e);
            return;
        }
        CompletableFuture<?> dial = promise.getController().orTimeout(limits.handshakeTimeoutMs(), TimeUnit.MILLISECONDS)
                .handle((controller, err) -> {
                    if (err != null) {
                        promise.getStream().thenAccept(s -> s.close());
                        if (attempts.getOrDefault(t, 0L) == attempt) {   // a superseded attempt does not retry
                            retry(t, Connection.DISCONNECTED, err);
                        }
                        return CompletableFuture.<Void>completedFuture(null);
                    }
                    SubscriberSession session = (SubscriberSession) controller;
                    synchronized (lifecycle) {   // an unsubscribe sees either no target or this bound session
                        boolean current = !closed && targets.contains(t)
                                && attempts.getOrDefault(t, 0L) == attempt;
                        Runnable probe = bindProbe;
                        if (probe != null) {
                            probe.run();
                        }
                        if (current && active.putIfAbsent(t, session) == null) {
                            session.bind(this, t, view);
                            return CompletableFuture.<Void>completedFuture(null);
                        }
                    }
                    // cancelled or superseded: never bound and never in `active`, so nothing waits on its ended();
                    // the dial future covers the shutdown so close() still awaits it
                    return session.shutdown(closed ? "shutdown" : "unsubscribe");
                })
                .thenCompose(f -> f);
        dialing.add(dial);
        dial.whenComplete((v, e) -> dialing.remove(dial));
    }

    private void retry(Target t, Connection connection, Throwable cause) {
        if (closed || !targets.contains(t)) {
            return;
        }
        logger.debug("cqels-p2p live-view dial to {} failed — retrying", t.address(), cause);
        view.connection(t.src(), connection);
        schedule(t, false);
    }

    private void schedule(Target t, boolean now) {
        if (!targets.contains(t)) {
            return;   // unsubscribed meanwhile: no backoff state for a target that is gone
        }
        long delay = 0;
        if (!now || !resynced.add(t)) {   // at most one immediate resync per stable LIVE period
            int n = failures.merge(t, 1, Integer::sum);
            delay = Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS << Math.min(n - 1, 16));
        }
        try {
            scheduler.schedule(() -> connect(t), delay, TimeUnit.MILLISECONDS);
        } catch (RejectedExecutionException e) {
            // closing: nothing more to schedule
        }
    }

    /**
     * Forget discovered sources that are no longer dialed and hold no records: a peer advertising
     * and withdrawing ever new sources must not grow the view. Synchronized with {@link #discovered}, which marks
     * a source projection-only and makes it a target in one step; a source with a session still ending is kept.
     */
    private synchronized void reclaim() {
        Set<SourceRef> keep = new HashSet<>(discovered.keySet());
        targets.forEach(t -> keep.add(t.src()));
        active.keySet().forEach(t -> keep.add(t.src()));
        view.reclaim(keep);
    }

    /** For tests: the per-target entries the subscriber holds (targets, sessions, backoff and dial state). */
    int targetEntries() {
        return targets.size() + active.size() + failures.size() + resynced.size() + liveSince.size()
                + attempts.size() + discovered.size();
    }

    /** For tests: the current dial attempt of the target, or 0 if none is recorded. */
    long attempt(String address, SourceRef src) {
        return attempts.getOrDefault(new Target(address, src), 0L);
    }

    /** For tests: the bound sessions, and dials not yet bound or shut down. */
    Map<Target, SubscriberSession> activeSessions() {
        return Map.copyOf(active);
    }

    int dialsInFlight() {
        return dialing.size();
    }

    /** A session reached LIVE: its backoff resets when it ends, if it stayed LIVE for a heartbeat period. */
    void live(Target t) {
        liveSince.put(t, System.nanoTime());
    }

    /** A session ended (on its event loop): reconnect as it asked, unless closed or unsubscribed. */
    void ended(Target t, SubscriberSession session, SubscriberSession.Next next) {
        active.remove(t, session);
        Long since = liveSince.remove(t);
        if (since != null && System.nanoTime() - since >= TimeUnit.MILLISECONDS.toNanos(limits.heartbeatMs())) {
            failures.remove(t);
            resynced.remove(t);
        }
        if (closed || !targets.contains(t) || next == SubscriberSession.Next.STOP) {
            return;
        }
        schedule(t, next == SubscriberSession.Next.NOW);
    }

    /**
     * Stop the scheduler, wait for dials in flight, then unsubscribe everything ({@code CLOSE shutdown}) — all
     * bounded.
     *
     * @throws IllegalStateException if the scheduler did not terminate in time (close stays retryable)
     */
    @Override
    public void close() throws Exception {
        closed = true;
        scheduler.shutdownNow();   // no new dial starts after this
        boolean stopped = scheduler.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        // A dial completing after `closed` shuts its own session down; wait for it so it is awaited below.
        CompletableFuture.allOf(dialing.toArray(CompletableFuture[]::new))
                .get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        List<CompletableFuture<Void>> closing = new ArrayList<>();
        for (SubscriberSession s : active.values()) {
            closing.add(s.shutdown("shutdown"));
        }
        CompletableFuture.allOf(closing.toArray(CompletableFuture[]::new))
                .get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!stopped) {
            throw new IllegalStateException("cqels-p2p-lv-subscriber did not stop within "
                    + CLOSE_TIMEOUT_SECONDS + " s");
        }
    }
}
