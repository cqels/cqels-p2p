package org.cqels.p2p.liveview.discovery;

import io.libp2p.core.Connection;
import io.libp2p.core.ConnectionHandler;
import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.StreamPromise;
import io.libp2p.core.pubsub.MessageApi;
import io.libp2p.core.pubsub.PubsubApi;
import io.libp2p.core.pubsub.PubsubPublisherApi;
import io.libp2p.core.pubsub.PubsubSubscription;
import io.libp2p.core.pubsub.Topic;
import io.libp2p.core.pubsub.ValidationResult;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewSubscriber;
import org.cqels.p2p.liveview.discovery.LvAdvert.Capability;
import org.cqels.p2p.liveview.discovery.LvAdvert.FilterKind;
import org.cqels.p2p.liveview.discovery.LvAdvert.Op;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Live-view discovery on the existing host: capability adverts on the gossipsub topic
 * {@code cqels/p2p/lv/adverts/<community>}, payloads only ever on the direct {@code /cqels/lv/1.0} stream.
 *
 * <p><b>Provider side</b>: while this node exports anything, it publishes its {@link LvAdvert} (fresh
 * {@code advertSeq} — never below the wall clock in ms, so a restart with a persisted key stays monotonic — and a
 * lease of {@code leaseMs}) and re-advertises at half the lease; {@link #current} answers the
 * {@link AdvertProtocol} repair request with the same advert.
 *
 * <p><b>Consumer side</b> (with a subscriber and standing interest): every advert passes the
 * {@link AdvertTracker} rules; an accepted capability matching an interest (profile, a shared filter kind, op
 * Subscribe) makes its peer a dial candidate — {@link LiveViewSubscriber#discovered} — and nothing more: the
 * SUBSCRIBE still goes through the exporter's own admission. A lease passing, or a capability leaving its owner's
 * advert, is {@link LiveViewSubscriber#expire}. On every new connection the consumer asks the remote for its
 * current adverts, which repairs gossip it missed (static bootstrap peers are dialed after this starts, so they
 * are asked too). That repair reaches only the remote itself; behind a relay hub the providers are the hub's other
 * nodes, so the consumer also publishes a solicit on {@code cqels/p2p/lv/solicit/<community>} {@value
 * #SOLICIT_DELAY_MS} ms after the connection, and every provider that receives one re-advertises on its next tick,
 * at most once per {@value #SOLICIT_INTERVAL_MS} ms (a solicit inside that window is answered when it ends). The
 * advert stays gossip-signed by its provider: a hub never answers for another node.
 *
 * <p>Runs on one daemon thread {@code cqels-p2p-lv-discovery}. The gossip validators decode, count and record: the
 * advert validator hands an accepted advert to that thread, and the solicit validator updates the solicit state
 * under its own lock for the next tick to answer.
 */
public final class LiveViewDiscovery implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(LiveViewDiscovery.class);

    public static final String TOPIC_PREFIX = "cqels/p2p/lv/adverts/";
    /** Gossip topic of solicits: "re-advertise now", one per consumer connection, answered by every provider. */
    public static final String SOLICIT_PREFIX = "cqels/p2p/lv/solicit/";
    /** After a new connection, how long a consumer waits for the gossip subscriptions to be exchanged. */
    static final long SOLICIT_DELAY_MS = 2_000;
    /** Publication attempts of one solicit (one a second) before it is given up. */
    static final int SOLICIT_ATTEMPTS = 5;
    /**
     * A provider re-advertises at most once per this interval for solicits (at most 6 answers a minute), and a node
     * relays at most one solicit per signer per interval. With the default 300 s lease's renewal and one repair answer
     * (2 adverts a minute) that stays inside the default {@code advertsPerPeerPerMinute} floor of 12. A receiver
     * configured with a lower floor may drop some answers as rate-limited: that is an {@code Ignore}, which costs the
     * provider no peer score, and the consumer then waits for the next answer or renewal.
     */
    static final long SOLICIT_INTERVAL_MS = 10_000;
    private static final long REPAIR_TIMEOUT_MS = 10_000;
    private static final long CLOSE_TIMEOUT_SECONDS = 10;

    /** A consumer's standing interest: every advertised stream of {@code profile} sharing a filter kind. */
    public record StandingInterest(String community, String profile, Set<FilterKind> filterKinds) {
        public StandingInterest {
            filterKinds = Set.copyOf(filterKinds);
        }

        boolean matches(String advertCommunity, Capability c) {
            return community.equals(advertCommunity) && profile.equals(c.profile()) && c.ops().contains(Op.SUBSCRIBE)
                    && !Collections.disjoint(filterKinds, c.filters());
        }
    }

    public static final String PUBLISHED = "published";
    public static final String PUBLISH_FAILED = "publishFailed";
    public static final String REPAIRS = "repairs";
    public static final String REPAIR_FAILED = "repairFailed";
    public static final String REPAIR_EMPTY = "repairEmpty";
    public static final String UNDIALABLE = "undialable";
    public static final String STALE_SKIPPED = "staleSkipped";
    public static final String UNSUBSCRIBABLE = "unsubscribable";
    public static final String SOLICITS_SENT = "solicitsSent";
    public static final String SOLICIT_FAILED = "solicitFailed";
    public static final String SOLICITS_ANSWERED = "solicitsAnswered";
    public static final String SOLICITS_DROPPED = "solicitsDropped";

    private final Host host;
    private final PubsubApi pubsub;
    private final String community;
    /** A solicit's whole payload: the community, UTF-8. */
    private final byte[] solicitPayload;
    private final Topic topic;
    private final Topic solicitTopic;
    private final DiscoveryLimits limits;
    private final LongSupplier clockMs;
    private final Supplier<List<Capability>> exports;
    private final Supplier<List<String>> addrs;
    private final LiveViewSubscriber subscriber;
    private final List<StandingInterest> interests;
    private final AdvertTracker tracker;
    private final ScheduledExecutorService scheduler;
    private final ConnectionHandler onConnection = this::onConnection;
    private final Map<String, Long> counters = new LinkedHashMap<>();
    /** Per owner peer: the sources this node took up from its adverts. */
    private final Map<String, Set<SourceRef>> discovered = new LinkedHashMap<>();

    private final PubsubPublisherApi publisher;
    private PubsubSubscription subscription;
    private PubsubSubscription solicitSubscription;
    /** Guards the solicit state below: taken on the gossip event loop, so never held while minting. */
    private final Object solicitLock = new Object();
    /** When this consumer's next solicit is due (0: none), the attempts left for it, and its scheduling round. */
    private long solicitDueMs;
    private int solicitAttempts;
    private long solicitRound;
    /** A solicit arrived that this provider has not answered yet, and when it last answered one. */
    private boolean solicited;
    private long solicitAnsweredMs = Long.MIN_VALUE / 2;
    /** Per signer, when its last relayed solicit arrived (bounded at {@code maxTrackedPeers}, eldest first out). */
    private final Map<String, Long> solicitsSeen = new LinkedHashMap<>();
    /** Counted on the gossip event loop, so not in {@link #counters} (whose lock minting holds). */
    private final AtomicLong solicitsDropped = new AtomicLong();
    private LvAdvert current;
    private byte[] currentBytes;
    /** A repair minted {@link #current} since the last publication: the next tick publishes it, not a newer one. */
    private boolean repairMinted;
    private long nextAdvertMs;

    /**
     * @param publisher  the node's one signing publisher (shared, so gossip seqnos — message ids — never collide)
     * @param exports    this node's capabilities, read at each advert (empty: advertise nothing)
     * @param addrs      this node's dialable multiaddrs with {@code /p2p/<PeerID>}; empty while it has none (no advert then)
     * @param subscriber the consumer, or {@code null} for a provider-only node
     */
    public LiveViewDiscovery(Host host, PubsubApi pubsub, PubsubPublisherApi publisher, String community, DiscoveryLimits limits,
                             LongSupplier clockMs, Supplier<List<Capability>> exports, Supplier<List<String>> addrs,
                             LiveViewSubscriber subscriber, List<StandingInterest> interests) {
        this.host = host;
        this.pubsub = pubsub;
        this.publisher = publisher;
        this.community = community;
        this.solicitPayload = community.getBytes(StandardCharsets.UTF_8);
        this.topic = new Topic(TOPIC_PREFIX + community);
        this.solicitTopic = new Topic(SOLICIT_PREFIX + community);
        this.limits = limits;
        this.clockMs = clockMs;
        this.exports = exports;
        this.addrs = addrs;
        this.subscriber = subscriber;
        this.interests = List.copyOf(interests);
        this.tracker = new AdvertTracker(limits);
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "cqels-p2p-lv-discovery");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Join the advert topic, start advertising and lease checks, and (as a consumer) repair on connect — and from
     * the peers already connected.
     */
    public void start() {
        subscription = pubsub.subscribe((Function<MessageApi, CompletableFuture<ValidationResult>>) this::validate, topic);
        // every node joins, so a hub relays solicits between the nodes behind it
        solicitSubscription = pubsub.subscribe(
                (Function<MessageApi, CompletableFuture<ValidationResult>>) this::validateSolicit, solicitTopic);
        if (wantsAdverts()) {
            host.addConnectionHandler(onConnection);
            host.getNetwork().getConnections().forEach(this::onConnection);
        }
        long tick = Math.max(10, Math.min(1_000, limits.leaseMs() / 10));
        scheduler.scheduleWithFixedDelay(this::tick, 0, tick, TimeUnit.MILLISECONDS);
    }

    public String community() {
        return community;
    }

    public AdvertTracker tracker() {
        return tracker;
    }

    /** The tracker's counters with this node's own (published, repairs, …). */
    public Map<String, Long> counters() {
        Map<String, Long> all = new LinkedHashMap<>(tracker.counters());
        synchronized (this) {
            all.putAll(counters);
        }
        long dropped = solicitsDropped.get();
        if (dropped > 0) {
            all.put(SOLICITS_DROPPED, dropped);
        }
        return all;
    }

    private boolean wantsAdverts() {
        return subscriber != null && !interests.isEmpty();
    }

    private synchronized void count(String counter) {
        counters.merge(counter, 1L, Long::sum);
    }

    /**
     * {@link #current} on the discovery thread, never the caller's (the repair listener's event loop): minting reads
     * the exports, which may read the policy. Completes with {@code null} once discovery is closed.
     */
    public CompletableFuture<byte[]> currentAsync(String requested) {
        try {
            return CompletableFuture.supplyAsync(() -> current(requested), scheduler);
        } catch (RejectedExecutionException e) {
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * This node's current advert for {@code requested} (the repair answer), minting a new one when none is held
     * or half its lease has passed; {@code null} if it exports nothing in that community.
     */
    public synchronized byte[] current(String requested) {
        if (!community.equals(requested)) {
            return null;
        }
        long now = clockMs.getAsLong();
        if (current == null || current.lease().toEpochMilli() - now < limits.leaseMs() / 2) {
            mint(now);
            repairMinted = current != null;
        }
        return currentBytes;
    }

    private synchronized byte[] mint(long now) {
        List<Capability> caps = exports.get();
        List<String> where = caps.isEmpty() ? List.of() : addrs.get();
        if (where.isEmpty()) {   // nothing exported, or no dialable address yet: the next tick tries again
            current = null;
            currentBytes = null;
            return null;
        }
        long seq = current == null ? now : Math.max(current.advertSeq() + 1, now);
        current = new LvAdvert(host.getPeerId().toBase58(), seq, Instant.ofEpochMilli(now + limits.leaseMs()),
                where, caps);
        currentBytes = current.encode();
        if (currentBytes.length > limits.maxAdvertBytes()) {
            logger.warn("cqels-p2p live-view advert of {} bytes exceeds {} — not advertised",
                    currentBytes.length, limits.maxAdvertBytes());
            count(AdvertTracker.OVERSIZED);
            current = null;
            currentBytes = null;
        }
        return currentBytes;
    }

    void tick() {
        long now = clockMs.getAsLong();
        try {
            byte[] advert = null;
            boolean answer;
            synchronized (solicitLock) {
                answer = solicited && now - solicitAnsweredMs >= SOLICIT_INTERVAL_MS;
                if (answer) {
                    solicited = false;
                    solicitAnsweredMs = now;
                }
            }
            synchronized (this) {
                // a solicit asks for a fresh advert: a new advertSeq, which the nodes that saw the last one relay too
                if (now >= nextAdvertMs || answer) {
                    // a repair's fresh advert is published as is: minting again would spend another of the
                    // consumers' advertsPerPeerPerMinute on the same renewal
                    advert = repairMinted ? currentBytes : mint(now);
                    repairMinted = false;
                    nextAdvertMs = now + Math.min(1_000, limits.leaseMs() / 2);   // retry soon unless published
                }
            }
            if (advert != null) {
                publisher.publish(Unpooled.wrappedBuffer(advert), topic).whenComplete((v, e) -> {
                    if (e == null) {
                        count(PUBLISHED);
                        if (answer) {
                            count(SOLICITS_ANSWERED);
                        }
                        synchronized (this) {
                            nextAdvertMs = Math.max(nextAdvertMs, now + limits.leaseMs() / 2);
                        }
                    } else {
                        count(PUBLISH_FAILED);   // no mesh peer yet: retried; repair covers late joiners
                    }
                });
            }
        } catch (RuntimeException e) {
            logger.warn("cqels-p2p live-view advert failed — continuing", e);
        }
        try {
            solicitIfDue(now);
        } catch (RuntimeException e) {
            logger.warn("cqels-p2p live-view solicit failed — continuing", e);
        }
        try {
            checkLeases(now);   // apart from advertising: a failing advert never stops the consumer's lease checks
        } catch (RuntimeException e) {
            logger.warn("cqels-p2p live-view lease check failed — continuing", e);
        }
    }

    /**
     * Expire the sources this node took up from every peer whose lease passed by {@code now} — what was
     * subscribed, not the tracker's latest ownerships: a withdrawing advert whose act went stale still left its
     * withdrawn sources subscribed. A source another peer's adverts supply meanwhile is kept.
     */
    void checkLeases(long now) {
        List<SourceRef> evicted = new ArrayList<>();
        synchronized (this) {
            releaseEvicted(evicted);
        }
        evicted.forEach(src -> subscriber.expire(src));
        for (String peer : tracker.expire(now).keySet()) {
            List<SourceRef> gone = new ArrayList<>();
            synchronized (this) {
                Set<SourceRef> held = discovered.remove(peer);
                if (held != null) {
                    for (SourceRef src : held) {
                        if (discovered.values().stream().noneMatch(s -> s.contains(src))) {
                            gone.add(src);
                        }
                    }
                }
            }
            gone.forEach(src -> subscriber.expire(src));   // a provider-only node never holds any
        }
    }

    /**
     * Forget the peers the tracker evicted, adding to {@code gone} their sources no other peer holds: a peer whose
     * lease deadline passed can be evicted at the peer cap before a lease check marked it expired. Holds this.
     */
    private void releaseEvicted(List<SourceRef> gone) {
        List<SourceRef> held = new ArrayList<>();
        for (Iterator<Map.Entry<String, Set<SourceRef>>> it = discovered.entrySet().iterator(); it.hasNext(); ) {
            Map.Entry<String, Set<SourceRef>> e = it.next();
            if (!tracker.tracks(e.getKey())) {
                held.addAll(e.getValue());
                it.remove();
            }
        }
        for (SourceRef src : held) {
            if (!gone.contains(src) && discovered.values().stream().noneMatch(s -> s.contains(src))) {
                gone.add(src);
            }
        }
    }

    /** For tests: apply one advert and act on it on the calling thread. */
    void offerNow(String signer, byte[] bytes) {
        AdvertTracker.Result r = tracker.offer(signer, bytes, clockMs.getAsLong());
        if (r.outcome() == AdvertTracker.Outcome.ACCEPTED && wantsAdverts()) {
            act(r);
        }
    }

    /** Peers this node holds discovered sources of (bounded by the tracker: emptied and evicted peers leave). */
    synchronized int discoveredPeers() {
        return discovered.size();
    }

    private CompletableFuture<ValidationResult> validate(MessageApi m) {
        byte[] from = m.getFrom();
        if (from == null) {
            return CompletableFuture.completedFuture(ValidationResult.Invalid);
        }
        String signer = new PeerId(from).toBase58();
        if (signer.equals(host.getPeerId().toBase58())) {
            return CompletableFuture.completedFuture(ValidationResult.Valid);
        }
        ByteBuf data = m.getData();
        byte[] bytes = new byte[data.readableBytes()];
        data.getBytes(data.readerIndex(), bytes);
        return CompletableFuture.completedFuture(offer(signer, bytes));
    }

    private ValidationResult offer(String signer, byte[] bytes) {
        AdvertTracker.Result r = tracker.offer(signer, bytes, clockMs.getAsLong());
        switch (r.outcome()) {
            case ACCEPTED -> {
                if (wantsAdverts()) {
                    execute(() -> act(r));
                }
                return ValidationResult.Valid;
            }
            case MALFORMED, OVERSIZED, FORGED -> {
                return ValidationResult.Invalid;
            }
            default -> {
                return ValidationResult.Ignore;
            }
        }
    }

    /** Act on an accepted advert — on the discovery thread, like lease checks, unless it went stale meanwhile. */
    void act(AdvertTracker.Result r) {
        String peer = r.advert().peer();
        if (!tracker.current(peer, r.advert().advertSeq(), clockMs.getAsLong())) {
            count(STALE_SKIPPED);   // its lease passed (the lease check drops it) or a newer advert's act follows
            return;
        }
        Set<SourceRef> now = new HashSet<>();
        for (Capability c : r.owned()) {
            if (interests.stream().noneMatch(i -> i.matches(community, c))) {
                continue;
            }
            if (r.advert().addrs().isEmpty()) {
                count(UNDIALABLE);
                continue;
            }
            SourceRef src = new SourceRef(c.source(), c.stream());
            if (!subscriber.subscribable(src)) {
                count(UNSUBSCRIBABLE);   // non-ASCII or over the SUBSCRIBE header cap: never dialed
                continue;
            }
            now.add(src);
            subscriber.discovered(r.advert().addrs().get(0), src, c.gen());
        }
        List<SourceRef> gone = new ArrayList<>();
        synchronized (this) {
            Set<SourceRef> before = now.isEmpty() ? discovered.remove(peer) : discovered.put(peer, now);
            releaseEvicted(gone);
            if (before != null) {
                for (SourceRef src : before) {
                    // no longer in its owner's advert — unless another peer took it over and was acted on first
                    if (!now.contains(src) && discovered.values().stream().noneMatch(s -> s.contains(src))) {
                        gone.add(src);
                    }
                }
            }
        }
        gone.forEach(subscriber::expire);
    }

    private void onConnection(Connection conn) {
        execute(() -> {
            ask(conn);
            // the repair asks only this remote; a solicit reaches the providers behind it (a hub's other nodes)
            scheduleSolicit();
        });
    }

    /** Schedule this consumer's solicit {@link #SOLICIT_DELAY_MS} from now, superseding one still pending. */
    void scheduleSolicit() {
        synchronized (solicitLock) {
            solicitDueMs = clockMs.getAsLong() + SOLICIT_DELAY_MS;
            solicitAttempts = SOLICIT_ATTEMPTS;
            solicitRound++;
        }
    }

    /** Publish this consumer's solicit once due, retried each second until published or out of attempts. */
    private void solicitIfDue(long now) {
        long round;
        synchronized (solicitLock) {
            if (solicitDueMs == 0 || now < solicitDueMs) {
                return;
            }
            solicitDueMs = --solicitAttempts > 0 ? now + 1_000 : 0;
            round = solicitRound;
        }
        publisher.publish(Unpooled.wrappedBuffer(solicitPayload), solicitTopic)
                .whenComplete((v, e) -> {
                    if (e == null) {
                        count(SOLICITS_SENT);
                        synchronized (solicitLock) {
                            if (solicitRound == round) {   // a connection since then scheduled its own
                                solicitDueMs = 0;
                            }
                        }
                    } else {
                        count(SOLICIT_FAILED);   // no peer on the topic yet: retried while attempts last
                    }
                });
    }

    /**
     * A solicit is its community, gossip-signed. A provider marks it for {@link #tick} to answer; one signer's
     * solicits within {@link #SOLICIT_INTERVAL_MS} of the last are not relayed ({@code Ignore}). Only an unsigned
     * message is {@code Invalid}: any other payload is not relayed or answered, but scored {@code Ignore}, so that a
     * later build may extend the payload without its peers being penalised in a mixed-version community.
     */
    CompletableFuture<ValidationResult> validateSolicit(MessageApi m) {
        byte[] from = m.getFrom();
        if (from == null) {
            return CompletableFuture.completedFuture(ValidationResult.Invalid);
        }
        ByteBuf data = m.getData();
        if (data.readableBytes() != solicitPayload.length
                || !ByteBufUtil.equals(data, data.readerIndex(), Unpooled.wrappedBuffer(solicitPayload), 0,
                        solicitPayload.length)) {
            solicitsDropped.incrementAndGet();
            return CompletableFuture.completedFuture(ValidationResult.Ignore);
        }
        String signer = new PeerId(from).toBase58();
        if (signer.equals(host.getPeerId().toBase58())) {
            return CompletableFuture.completedFuture(ValidationResult.Valid);
        }
        long now = clockMs.getAsLong();
        synchronized (solicitLock) {
            Long last = solicitsSeen.remove(signer);
            if (last != null && now - last < SOLICIT_INTERVAL_MS) {
                solicitsSeen.put(signer, last);
            } else {
                solicitsSeen.put(signer, now);
                if (solicitsSeen.size() > limits.maxTrackedPeers()) {
                    Iterator<String> eldest = solicitsSeen.keySet().iterator();
                    eldest.next();
                    eldest.remove();
                }
                solicited = true;
                return CompletableFuture.completedFuture(ValidationResult.Valid);
            }
        }
        solicitsDropped.incrementAndGet();
        return CompletableFuture.completedFuture(ValidationResult.Ignore);
    }

    /** Ask the remote of {@code conn} for its current adverts (bounded); the answer passes the same rules. */
    private void ask(Connection conn) {
        String remote = conn.secureSession().getRemoteId().toBase58();
        StreamPromise<CompletableFuture<byte[]>> p;
        try {
            p = host.newStream(List.of(AdvertProtocol.PROTOCOL_ID), conn);
        } catch (RuntimeException e) {
            count(REPAIR_FAILED);
            return;
        }
        p.getController().thenCompose(f -> f).orTimeout(REPAIR_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .whenComplete((bytes, err) -> {
                    if (err != null) {
                        logger.debug("cqels-p2p live-view advert repair from {} failed", remote, err);
                        count(REPAIR_FAILED);
                        p.getStream().thenAccept(s -> s.close());
                    } else if (bytes.length > 0) {
                        count(REPAIRS);
                        offer(remote, bytes);
                    } else {
                        count(REPAIR_EMPTY);   // the remote advertises nothing in this community
                    }
                });
    }

    private void execute(Runnable task) {
        try {
            scheduler.execute(task);
        } catch (RejectedExecutionException e) {
            // closing
        }
    }

    /**
     * Leave the topic, stop repairing and advertising — bounded.
     *
     * @throws IllegalStateException if the discovery thread did not stop in time (close stays retryable)
     */
    @Override
    public void close() throws Exception {
        host.removeConnectionHandler(onConnection);
        scheduler.shutdownNow();
        if (subscription != null) {
            subscription.unsubscribe();
            subscription = null;
        }
        if (solicitSubscription != null) {
            solicitSubscription.unsubscribe();
            solicitSubscription = null;
        }
        if (!scheduler.awaitTermination(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
            throw new IllegalStateException("cqels-p2p-lv-discovery did not stop within " + CLOSE_TIMEOUT_SECONDS + " s");
        }
    }
}
