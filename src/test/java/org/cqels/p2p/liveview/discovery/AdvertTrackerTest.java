package org.cqels.p2p.liveview.discovery;

import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.cqels.p2p.liveview.discovery.AdvertTracker.Outcome;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The advert rules on a fake clock, against the {@link ReferenceChecker}'s independent replay: a stale
 * replayed advert and one whose lease is already past (even with a newer sequence) are dropped and counted;
 * a lease ending more than the protocol's {@code MAX_LEASE_AHEAD_MS} ahead is dropped; a lease passing is EXPIRED
 * once; caps (rate, tracked peers, evicting an expired peer first) count their drops; a forged signer is refused;
 * another peer's claim on an owned source is a counted conflict until the owner expires; a configured lease outside
 * the protocol range is refused, and a provider and a consumer configured with different leases and rates accept
 * each other's renewals in both directions.
 */
class AdvertTrackerTest {

    private static final long T0 = 1_800_000_000_000L;

    private static DiscoveryLimits limits(int perMinute, int peers) {
        return new DiscoveryLimits(16 * 1024, perMinute, peers, 100_000);
    }

    private static Outcome offer(AdvertTracker t, ReferenceChecker checker, String peer, long seq, long leaseUntil,
                                 long at, String... streams) {
        LvAdvert a = LvAdvertCodecTest.advert(peer, seq, Instant.ofEpochMilli(leaseUntil), streams);
        for (LvAdvert.Capability c : a.capabilities()) {
            checker.record(new ReferenceChecker.Advert(peer, new SourceRef(c.source(), c.stream()), c.gen(), seq,
                    leaseUntil, at));
        }
        return t.offer(peer, a.encode(), at).outcome();
    }

    @Test
    void replayAndPastLeaseAreDroppedAndCounted() {
        AdvertTracker t = new AdvertTracker(limits(100, 10));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        String p = LvAdvertCodecTest.peer();
        assertEquals(Outcome.ACCEPTED, offer(t, checker, p, 10, T0 + 10_000, T0, "a"));
        assertEquals(Outcome.REPLAY, offer(t, checker, p, 10, T0 + 10_000, T0 + 1, "a"));
        assertEquals(Outcome.REPLAY, offer(t, checker, p, 9, T0 + 20_000, T0 + 2, "a"));
        assertEquals(Outcome.LEASE_PAST, offer(t, checker, p, 11, T0 + 3, T0 + 3, "a"));
        assertEquals(Outcome.ACCEPTED, offer(t, checker, p, 12, T0 + 20_000, T0 + 4, "a"));

        ReferenceChecker.AdvertOutcomes want = checker.expectedAdvertOutcomes();
        Map<String, Long> c = t.counters();
        assertEquals(want.accepted(), c.get(AdvertTracker.ADVERTS_SEEN));
        assertEquals(want.replay(), c.get(AdvertTracker.REPLAY_DROPPED));
        assertEquals(want.leasePast(), c.get(AdvertTracker.LEASE_DROPPED));
        assertEquals(1, t.peersTracked());
    }

    @Test
    void aLeaseFurtherAheadThanTheProtocolCeilingIsDropped() {
        AdvertTracker t = new AdvertTracker(limits(100, 10));   // this consumer's own lease is 100 s
        String p = LvAdvertCodecTest.peer();
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        long ahead = DiscoveryLimits.MAX_LEASE_AHEAD_MS;
        assertEquals(Outcome.LEASE_TOO_LONG, offer(t, checker, p, 1, T0 + ahead + 1, T0, "a"));
        assertEquals(Outcome.LEASE_TOO_LONG, offer(t, checker, p, 2, Instant.parse("9999-12-31T00:00:00Z").toEpochMilli(),
                T0, "a"));
        assertEquals(Outcome.ACCEPTED, offer(t, checker, p, 3, T0 + ahead, T0, "a"), "far above its own lease");
        assertEquals(2, t.counters().get(AdvertTracker.LEASE_TOO_LONG));
    }

    @Test
    void atTheCapAnExpiredPeerIsEvictedBeforeANewOneIsRefused() {
        AdvertTracker t = new AdvertTracker(limits(100, 2));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        String early = LvAdvertCodecTest.peer();
        String late = LvAdvertCodecTest.peer();
        String live = LvAdvertCodecTest.peer();
        offer(t, checker, early, 1, T0 + 1_000, T0, "a");
        offer(t, checker, late, 1, T0 + 2_000, T0, "b");
        assertEquals(Outcome.PEER_OVERFLOW, offer(t, checker, live, 1, T0 + 50_000, T0 + 500, "c"),
                "no expired peer to evict");
        t.expire(T0 + 3_000);
        assertEquals(Outcome.ACCEPTED, offer(t, checker, live, 2, T0 + 50_000, T0 + 3_001, "c"));
        assertEquals(2, t.peersTracked());
        assertEquals(1, t.expired(), "the expired peer whose lease ended first was evicted");
        assertEquals(Outcome.ACCEPTED, offer(t, checker, early, 1, T0 + 50_000, T0 + 3_002, "a"),
                "an evicted peer starts afresh (its replay guard went with it)");
        assertEquals(2, t.counters().get(AdvertTracker.EVICTED));
        assertEquals(1, t.counters().get(AdvertTracker.PEER_OVERFLOW));
    }

    @Test
    void atTheCapAPeerPastItsLeaseDeadlineIsEvictedBeforeALeaseCheckMarkedIt() {
        AdvertTracker t = new AdvertTracker(limits(100, 2));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        String early = LvAdvertCodecTest.peer();
        String late = LvAdvertCodecTest.peer();
        String fresh = LvAdvertCodecTest.peer();
        offer(t, checker, early, 1, T0 + 1_000, T0, "a");
        offer(t, checker, late, 1, T0 + 50_000, T0, "b");
        assertTrue(t.current(early, 1, T0 + 999));
        assertFalse(t.current(early, 1, T0 + 1_000), "past its deadline: not current, marked expired or not");
        assertEquals(0, t.expired(), "no lease check ran");
        assertEquals(Outcome.ACCEPTED, offer(t, checker, fresh, 1, T0 + 50_000, T0 + 1_000, "c"),
                "the peer past its deadline is evicted, not the new one refused");
        assertFalse(t.tracks(early));
        assertEquals(1, t.counters().get(AdvertTracker.EVICTED));
        assertEquals(null, t.counters().get(AdvertTracker.PEER_OVERFLOW));
    }

    @Test
    void aPassedLeaseExpiresOnceAndARenewalRevivesIt() {
        AdvertTracker t = new AdvertTracker(limits(100, 10));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        String p = LvAdvertCodecTest.peer();
        offer(t, checker, p, 1, T0 + 1_000, T0, "a", "b");
        assertTrue(t.expire(T0 + 999).isEmpty());
        Map<String, List<SourceRef>> expired = t.expire(T0 + 1_000);
        assertEquals(Map.of(p, List.of(new SourceRef("urn:src:a", "urn:src:a/hw"),
                new SourceRef("urn:src:b", "urn:src:b/hw"))), expired);
        assertTrue(t.expire(T0 + 5_000).isEmpty(), "expired once");
        assertEquals(1, t.expired());
        assertEquals(1, t.peersTracked(), "an expired peer stays tracked (and its replay guard)");
        assertEquals(Outcome.REPLAY, offer(t, checker, p, 1, T0 + 9_000, T0 + 5_000, "a"));
        assertEquals(1, t.expired());
        assertEquals(Outcome.ACCEPTED, offer(t, checker, p, 2, T0 + 9_000, T0 + 5_001, "a"));
        assertEquals(0, t.expired());
    }

    @Test
    void capsAreCountedNeverSilent() {
        AdvertTracker t = new AdvertTracker(limits(2, 1));
        String p = LvAdvertCodecTest.peer();
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        long lease = T0 + 3_000_000;   // so long that it earns no more than the floor of 2
        assertEquals(Outcome.ACCEPTED, offer(t, checker, p, 1, lease, T0, "a"));
        assertEquals(Outcome.ACCEPTED, offer(t, checker, p, 2, lease, T0 + 1, "a"));
        assertEquals(Outcome.RATE_LIMITED, offer(t, checker, p, 3, lease, T0 + 2, "a"));
        assertEquals(Outcome.ACCEPTED, offer(t, checker, p, 4, lease, T0 + 60_001, "a"), "the window slides");
        assertEquals(Outcome.PEER_OVERFLOW, offer(t, checker, LvAdvertCodecTest.peer(), 1, lease, T0, "b"));
        assertEquals(Outcome.FORGED, t.offer(LvAdvertCodecTest.peer(),
                LvAdvertCodecTest.advert(p, 9, Instant.ofEpochMilli(T0 + 99_000), "a").encode(), T0).outcome());
        assertEquals(Outcome.OVERSIZED, new AdvertTracker(new DiscoveryLimits(10, 1, 1, 1))
                .offer(p, LvAdvertCodecTest.advert(p, 1, Instant.ofEpochMilli(T0 + 1), "a").encode(), T0).outcome());
        Map<String, Long> c = t.counters();
        assertEquals(1, c.get(AdvertTracker.RATE_LIMITED));
        assertEquals(1, c.get(AdvertTracker.PEER_OVERFLOW));
        assertEquals(1, c.get(AdvertTracker.FORGED));
    }

    @Test
    void aConfiguredLeaseOutsideTheProtocolRangeIsRefused() {
        for (String bad : List.of("4999", "3600001")) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> DiscoveryLimits.fromEnv(Map.of("CQELS_P2P_LV_LEASE_MS", bad)::get));
            assertTrue(e.getMessage().contains("CQELS_P2P_LV_LEASE_MS must be in 5000..3600000"), e.getMessage());
        }
        assertEquals(5_000, DiscoveryLimits.fromEnv(Map.of("CQELS_P2P_LV_LEASE_MS", "5000",
                "CQELS_P2P_LV_ADVERTS_PER_PEER_PER_MIN", "1")::get).leaseMs(), "whatever the node's own rate");
        assertEquals(3_600_000, DiscoveryLimits.fromEnv(Map.of("CQELS_P2P_LV_LEASE_MS", "3600000")::get).leaseMs());
    }

    /**
     * A healthy provider's adverts for an hour, as a consumer whose clock is {@code skewMs} behind the provider's
     * sees them: a renewal every {@code leaseMs / 2} and, each minute, a repair answer minted just after it.
     * Returns the outcomes other than ACCEPTED.
     */
    private static Map<Outcome, Integer> renewals(DiscoveryLimits consumer, long leaseMs, long skewMs) {
        AdvertTracker t = new AdvertTracker(consumer);
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        String p = LvAdvertCodecTest.peer();
        Map<Outcome, Integer> refused = new EnumMap<>(Outcome.class);
        long seq = 1;
        for (long at = T0; at < T0 + 3_600_000; at += leaseMs / 2) {
            Outcome o = offer(t, checker, p, seq++, at + leaseMs, at - skewMs, "a");
            if (o != Outcome.ACCEPTED) {
                refused.merge(o, 1, Integer::sum);
            }
            if ((at - T0) % 60_000 < leaseMs / 2) {
                o = offer(t, checker, p, seq++, at + 1 + leaseMs, at + 1 - skewMs, "a");
                if (o != Outcome.ACCEPTED) {
                    refused.merge(o, 1, Integer::sum);
                }
            }
        }
        return refused;
    }

    private static DiscoveryLimits node(String leaseMs, String perMinute) {
        return DiscoveryLimits.fromEnv(Map.of("CQELS_P2P_LV_LEASE_MS", leaseMs,
                "CQELS_P2P_LV_ADVERTS_PER_PEER_PER_MIN", perMinute)::get);
    }

    @Test
    void providersAndConsumersWithDifferentLeasesAndRatesAcceptEachOther() {
        DiscoveryLimits dflt = DiscoveryLimits.defaults();
        // a provider's lease far longer than the consumer's own: 15 min and the 1 h maximum
        assertEquals(Map.of(), renewals(dflt, 900_000, 0), "a 15 min provider, a default consumer");
        assertEquals(Map.of(), renewals(node("10000", "12"), 300_000, 0), "a default provider, a 10 s consumer");
        assertEquals(Map.of(), renewals(node("5000", "12"), DiscoveryLimits.MAX_LEASE_MS, 0),
                "a 1 h provider, a 5 s consumer");
        // a provider renewing faster than the consumer's own rate: the shortest lease, against the default floor
        // and against a consumer that lowered its floor to 1
        assertEquals(Map.of(), renewals(dflt, DiscoveryLimits.MIN_LEASE_MS, 0), "a 5 s provider, a default consumer");
        assertEquals(Map.of(), renewals(node("300000", "1"), DiscoveryLimits.MIN_LEASE_MS, 0),
                "a 5 s provider, a consumer at 1 a minute");
        assertEquals(Map.of(), renewals(node("300000", "1"), 300_000, 0), "a default provider, a consumer at 1");
        // a consumer's clock behind the provider's lengthens the lease it sees, up to the lease itself
        assertEquals(Map.of(), renewals(dflt, DiscoveryLimits.MIN_LEASE_MS, DiscoveryLimits.MIN_LEASE_MS - 1),
                "a 5 s provider, a consumer 5 s behind");
    }

    @Test
    void aPeerAdvertisingFasterThanItsLeaseNeedsIsStillRateLimited() {
        AdvertTracker t = new AdvertTracker(DiscoveryLimits.defaults());
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        String p = LvAdvertCodecTest.peer();
        int accepted = 0;
        for (int i = 0; i < 100; i++) {   // a 300 s lease re-advertised every 100 ms
            if (offer(t, checker, p, i + 1, T0 + i * 100L + 300_000, T0 + i * 100L, "a") == Outcome.ACCEPTED) {
                accepted++;
            }
        }
        assertEquals(12, accepted, "the configured floor: a 300 s lease earns no more");
        // a peer claiming the shortest lease earns at most the protocol ceiling
        AdvertTracker fast = new AdvertTracker(DiscoveryLimits.defaults());
        String q = LvAdvertCodecTest.peer();
        accepted = 0;
        for (int i = 0; i < 200; i++) {
            if (offer(fast, checker, q, i + 1, T0 + i * 100L + 1, T0 + i * 100L, "a") == Outcome.ACCEPTED) {
                accepted++;
            }
        }
        assertEquals(DiscoveryLimits.MAX_RATE_PER_MIN, accepted);
    }

    @Test
    void anotherPeersClaimIsAConflictUntilTheOwnerExpires() {
        AdvertTracker t = new AdvertTracker(limits(100, 10));
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        String owner = LvAdvertCodecTest.peer();
        String other = LvAdvertCodecTest.peer();
        offer(t, checker, owner, 1, T0 + 1_000, T0, "a");
        assertEquals(Outcome.ACCEPTED, offer(t, checker, other, 1, T0 + 5_000, T0 + 1, "a"));
        assertEquals(List.of(), t.offer(other, LvAdvertCodecTest.advert(other, 2, Instant.ofEpochMilli(T0 + 5_000),
                "a").encode(), T0 + 2).owned());
        assertEquals(2, t.counters().get(AdvertTracker.CONFLICTS));
        // the owner's lease deadline has passed, but no lease check has marked it expired yet
        assertEquals(1, t.offer(other, LvAdvertCodecTest.advert(other, 3, Instant.ofEpochMilli(T0 + 5_000), "a")
                .encode(), T0 + 1_000).owned().size(), "the claim is taken over once the owner's lease passed");
        assertEquals(2, t.counters().get(AdvertTracker.CONFLICTS));
        assertEquals(Map.of(owner, List.of()), t.expire(T0 + 1_000), "the owner expires holding nothing");
        assertEquals(List.of(), t.offer(owner, LvAdvertCodecTest.advert(owner, 2, Instant.ofEpochMilli(T0 + 5_000),
                "a").encode(), T0 + 1_001).owned(), "a renewing former owner is now the conflicting claim");
    }
}
