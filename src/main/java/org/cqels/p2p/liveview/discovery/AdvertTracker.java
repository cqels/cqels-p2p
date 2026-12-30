package org.cqels.p2p.liveview.discovery;

import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.discovery.LvAdvert.AdvertException;
import org.cqels.p2p.liveview.discovery.LvAdvert.Capability;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The consumer's discovery rules, deterministic and clock-injected; every drop is counted.
 * <ul>
 *   <li>an advert must be signed by the peer it describes ({@code forged} otherwise);</li>
 *   <li>a lease already past is dropped even if its {@code advertSeq} is newer ({@code leaseDropped}), and so is
 *       one ending more than {@link DiscoveryLimits#MAX_LEASE_AHEAD_MS} ahead ({@code leaseTooLong}) — a protocol
 *       bound, not this node's {@code leaseMs}, so a provider with a longer lease than this consumer's is still
 *       accepted;</li>
 *   <li>an {@code advertSeq} at or below the last one accepted from that peer is a replay ({@code replayDropped});</li>
 *   <li>at most {@link DiscoveryLimits#ratePerMinute} per peer in any 60 s ({@code rateLimited}), sized from the
 *       advert's own remaining lease so a provider renewing faster than this node's floor is not throttled, and
 *       {@code maxTrackedPeers} peers — at the cap a peer whose lease passed is evicted first ({@code evicted}), and only
 *       without one is the advert refused ({@code peerOverflow}); oversized/malformed adverts are counted too;</li>
 *   <li>a peer whose lease passes is EXPIRED ({@link #expire}), its records kept by the view — not deleted;</li>
 *   <li>one owner per {@code (source, stream)}: another peer's claim is ignored ({@code conflicts}) until the
 *       owner's lease deadline passes (at the claim's arrival, marked EXPIRED yet or not). This is a dial-candidate rule only — not authentication, not authorisation.</li>
 * </ul>
 * Thread-safe (one monitor).
 */
public final class AdvertTracker {

    public enum Outcome {
        ACCEPTED, OVERSIZED, MALFORMED, FORGED, LEASE_PAST, LEASE_TOO_LONG, REPLAY, RATE_LIMITED, PEER_OVERFLOW
    }

    /**
     * @param advert the decoded advert ({@code null} unless it decoded)
     * @param owned  the capabilities this peer owns after the advert (empty unless ACCEPTED)
     */
    public record Result(Outcome outcome, LvAdvert advert, List<Capability> owned) {
    }

    public static final String ADVERTS_SEEN = "advertsSeen";
    public static final String REPLAY_DROPPED = "replayDropped";
    public static final String LEASE_DROPPED = "leaseDropped";
    public static final String LEASE_TOO_LONG = "leaseTooLong";
    public static final String EVICTED = "evicted";
    public static final String RATE_LIMITED = "rateLimited";
    public static final String PEER_OVERFLOW = "peerOverflow";
    public static final String OVERSIZED = "oversized";
    public static final String MALFORMED = "malformed";
    public static final String FORGED = "forged";
    public static final String CONFLICTS = "conflicts";
    public static final String LEASES_EXPIRED = "leasesExpired";

    private static final long MINUTE_MS = 60_000;

    private static final class Peer {
        long lastSeq = Long.MIN_VALUE;
        long leaseUntil;
        boolean expired;
        LvAdvert advert;
        final ArrayDeque<Long> recent = new ArrayDeque<>();
    }

    private final DiscoveryLimits limits;
    private final Map<String, Peer> peers = new LinkedHashMap<>();
    private final Map<SourceRef, String> owners = new LinkedHashMap<>();
    private final Map<String, Long> counters = new LinkedHashMap<>();

    public AdvertTracker(DiscoveryLimits limits) {
        this.limits = limits;
    }

    /**
     * Apply the rules to one advert.
     *
     * @param signer the PeerID (base58) that signed it — the gossip {@code from}, or the remote of the
     *               Noise-authenticated repair stream
     */
    public synchronized Result offer(String signer, byte[] bytes, long nowMs) {
        LvAdvert a;
        try {
            a = LvAdvert.decode(bytes, limits.maxAdvertBytes());
        } catch (AdvertException e) {
            boolean oversized = "oversized".equals(e.reason());
            count(oversized ? OVERSIZED : MALFORMED);
            return new Result(oversized ? Outcome.OVERSIZED : Outcome.MALFORMED, null, List.of());
        }
        if (!a.peer().equals(signer)) {
            count(FORGED);
            return new Result(Outcome.FORGED, a, List.of());
        }
        if (a.lease().toEpochMilli() <= nowMs) {
            count(LEASE_DROPPED);
            return new Result(Outcome.LEASE_PAST, a, List.of());
        }
        if (a.lease().toEpochMilli() - nowMs > DiscoveryLimits.MAX_LEASE_AHEAD_MS) {
            count(LEASE_TOO_LONG);
            return new Result(Outcome.LEASE_TOO_LONG, a, List.of());
        }
        Peer p = peers.get(signer);
        if (p != null && a.advertSeq() <= p.lastSeq) {
            count(REPLAY_DROPPED);
            return new Result(Outcome.REPLAY, a, List.of());
        }
        if (p == null && peers.size() >= limits.maxTrackedPeers() && !evictExpired(nowMs)) {
            count(PEER_OVERFLOW);
            return new Result(Outcome.PEER_OVERFLOW, a, List.of());
        }
        if (p != null) {
            while (!p.recent.isEmpty() && p.recent.peekFirst() <= nowMs - MINUTE_MS) {
                p.recent.removeFirst();
            }
            if (p.recent.size() >= limits.ratePerMinute(a.lease().toEpochMilli() - nowMs)) {
                count(RATE_LIMITED);
                return new Result(Outcome.RATE_LIMITED, a, List.of());
            }
        } else {
            p = new Peer();
            peers.put(signer, p);
        }
        p.recent.addLast(nowMs);
        p.lastSeq = a.advertSeq();
        p.leaseUntil = a.lease().toEpochMilli();
        p.expired = false;
        p.advert = a;
        count(ADVERTS_SEEN);
        owners.values().removeIf(signer::equals);   // a capability dropped from the advert is no longer this peer's
        List<Capability> owned = new ArrayList<>();
        for (Capability c : a.capabilities()) {
            SourceRef src = new SourceRef(c.source(), c.stream());
            String owner = owners.get(src);
            Peer o = owner == null ? null : peers.get(owner);
            // an owner past its lease deadline yields, whether or not a lease check has marked it expired yet
            if (o == null || owner.equals(signer) || o.expired || o.leaseUntil <= nowMs) {
                owners.put(src, signer);
                owned.add(c);
            } else {
                count(CONFLICTS);
            }
        }
        return new Result(Outcome.ACCEPTED, a, owned);
    }

    /**
     * Mark every peer whose lease has passed EXPIRED (once), returning the sources each owned. Expired peers
     * stay tracked (their replay guard too) until a fresh advert renews them.
     */
    public synchronized Map<String, List<SourceRef>> expire(long nowMs) {
        Map<String, List<SourceRef>> out = new LinkedHashMap<>();
        peers.forEach((peer, p) -> {
            if (!p.expired && p.leaseUntil <= nowMs) {
                p.expired = true;
                count(LEASES_EXPIRED);
                List<SourceRef> srcs = new ArrayList<>();
                owners.forEach((src, owner) -> {
                    if (owner.equals(peer)) {
                        srcs.add(src);
                    }
                });
                out.put(peer, srcs);
            }
        });
        return out;
    }

    /**
     * Drop the expired peer whose lease ended first, with its replay guard and ownerships; false if none. A peer
     * whose lease deadline passed by {@code nowMs} counts as expired before a lease check marks it.
     */
    private boolean evictExpired(long nowMs) {
        String oldest = null;
        for (Map.Entry<String, Peer> e : peers.entrySet()) {
            boolean expired = e.getValue().expired || e.getValue().leaseUntil <= nowMs;
            if (expired && (oldest == null || e.getValue().leaseUntil < peers.get(oldest).leaseUntil)) {
                oldest = e.getKey();
            }
        }
        if (oldest == null) {
            return false;
        }
        peers.remove(oldest);
        owners.values().removeIf(oldest::equals);
        count(EVICTED);
        return true;
    }

    /**
     * Whether {@code peer}'s advert {@code seq} is still its current, unexpired one: an accepted result acted on
     * later (queued) is stale once its lease deadline passed by {@code nowMs} (marked expired or not) or a newer
     * advert replaced it.
     */
    public synchronized boolean current(String peer, long seq, long nowMs) {
        Peer p = peers.get(peer);
        return p != null && !p.expired && p.leaseUntil > nowMs && p.lastSeq == seq;
    }

    /** Whether {@code peer} is tracked (not yet evicted). */
    public synchronized boolean tracks(String peer) {
        return peers.containsKey(peer);
    }

    public synchronized int peersTracked() {
        return peers.size();
    }

    /** Tracked peers currently past their lease. */
    public synchronized int expired() {
        return (int) peers.values().stream().filter(p -> p.expired).count();
    }

    public synchronized Map<String, Long> counters() {
        return Map.copyOf(counters);
    }

    private void count(String counter) {
        counters.merge(counter, 1L, Long::sum);
    }
}
