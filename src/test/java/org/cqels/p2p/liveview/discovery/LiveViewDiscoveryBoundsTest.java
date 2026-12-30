package org.cqels.p2p.liveview.discovery;

import io.libp2p.core.Host;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.pubsub.PubsubPublisherApi;
import io.libp2p.core.pubsub.Topic;
import io.libp2p.pubsub.gossip.Gossip;
import io.netty.buffer.ByteBuf;
import kotlin.Unit;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveViewLimits;
import org.cqels.p2p.liveview.LiveViewProtocol;
import org.cqels.p2p.liveview.LiveViewSubscriber;
import org.cqels.p2p.liveview.discovery.LiveViewDiscovery.StandingInterest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The consumer's per-peer discovery state stays bounded: throwaway peers with short leases are
 * expired, then evicted by newer ones at the tracked-peer cap, and none leaves an entry behind; an accepted advert
 * that offers nothing of interest leaves none either; a result whose lease expired before it was acted on is skipped; identifiers no SUBSCRIBE can carry are never dialed; a source moving to another peer is not unsubscribed by its old owner's late withdrawal, and is taken over once its owner's lease deadline passed, marked expired or not. Fake clock, no gossip traffic (the advert is applied
 * directly), discovery not started.
 */
@Timeout(60)
class LiveViewDiscoveryBoundsTest {

    @Test
    void evictedAndEmptiedPeersLeaveNoDiscoveredEntry() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        LiveViewProtocol binding = new LiveViewProtocol(null, limits);
        Gossip gossip = new Gossip();
        Host host = new HostBuilder().keyType(KeyType.ED25519).protocol(gossip, binding)
                .listen("/ip4/127.0.0.1/tcp/0").build();
        host.start().get(30, TimeUnit.SECONDS);
        AtomicLong clock = new AtomicLong(1_800_000_000_000L);
        LiveViewSubscriber subscriber = new LiveViewSubscriber(host, binding, new LiveView(limits, null), limits);
        LiveViewDiscovery d = new LiveViewDiscovery(host, gossip, gossip.createPublisher(host.getPrivKey(), 1), "c",
                new DiscoveryLimits(16 * 1024, 100, 4, 10_000), clock::get, List::of, List::of, subscriber,
                List.of(new StandingInterest("c", "urn:profile:hw", Set.of(LvAdvert.FilterKind.ALL))));
        try {
            for (int i = 0; i < 40; i++) {
                String peer = LvAdvertCodecTest.peer();
                long now = clock.addAndGet(1_000);
                d.offerNow(peer, LvAdvertCodecTest.advert(peer, 1, Instant.ofEpochMilli(now + 500), "s" + i).encode());
                d.checkLeases(clock.addAndGet(600));
            }
            assertEquals(0, d.discoveredPeers(), "40 expired throwaway peers leave nothing behind");
            assertEquals(4, d.tracker().peersTracked(), "the tracker holds at most its cap");
            assertEquals(36, d.tracker().counters().get(AdvertTracker.EVICTED));

            String other = LvAdvertCodecTest.peer();
            LvAdvert uninteresting = new LvAdvert(other, 1, Instant.ofEpochMilli(clock.get() + 5_000),
                    List.of("/ip4/127.0.0.1/tcp/4001/p2p/" + other), List.of(new LvAdvert.Capability("urn:src:x",
                    "urn:src:x/hw", "g", "urn:profile:other", Set.of(LvAdvert.Op.SUBSCRIBE),
                    Set.of(LvAdvert.FilterKind.ALL), 0)));
            d.offerNow(other, uninteresting.encode());
            assertEquals(0, d.discoveredPeers(), "an advert of no interest leaves no entry");

            // accepted just before its lease ends, but the lease check runs before the queued act: never subscribed
            String late = LvAdvertCodecTest.peer();
            long at = clock.addAndGet(1_000);
            AdvertTracker.Result r = d.tracker().offer(late,
                    LvAdvertCodecTest.advert(late, 1, Instant.ofEpochMilli(at + 50), "late").encode(), at);
            assertEquals(AdvertTracker.Outcome.ACCEPTED, r.outcome());
            d.checkLeases(clock.addAndGet(100));
            d.act(r);
            assertEquals(0, d.discoveredPeers(), "a result whose lease expired before it was acted on is skipped");
            assertTrue(subscriber.targets().keySet().stream().noneMatch(src -> src.source().endsWith(":late")),
                    "no dial for an expired capability: " + subscriber.targets());
            assertEquals(1L, d.counters().get(LiveViewDiscovery.STALE_SKIPPED));

            // a peer supplies x; its advert withdrawing x is accepted, the lease check expires the peer before the
            // queued act runs: x is still unsubscribed (what was subscribed expires, not the latest ownerships)
            String withdrawer = LvAdvertCodecTest.peer();
            long w = clock.addAndGet(1_000);
            d.offerNow(withdrawer, LvAdvertCodecTest.advert(withdrawer, 1, Instant.ofEpochMilli(w + 5_000), "wx").encode());
            assertTrue(subscriber.targets().keySet().stream().anyMatch(src -> src.source().endsWith(":wx")),
                    "x taken up: " + subscriber.targets());
            AdvertTracker.Result withdraw = d.tracker().offer(withdrawer,
                    LvAdvertCodecTest.advert(withdrawer, 2, Instant.ofEpochMilli(w + 5_000)).encode(), w);
            assertEquals(AdvertTracker.Outcome.ACCEPTED, withdraw.outcome());
            d.checkLeases(clock.addAndGet(6_000));
            d.act(withdraw);
            assertEquals(2L, d.counters().get(LiveViewDiscovery.STALE_SKIPPED));
            assertEquals(0, d.discoveredPeers(), "the expired peer leaves no entry");
            assertTrue(subscriber.targets().keySet().stream().noneMatch(src -> src.source().endsWith(":wx")),
                    "x unsubscribed, not retried: " + subscriber.targets());

            // identifiers no SUBSCRIBE can carry (non-ASCII; past the 1 KiB header cap) are never dialed
            String odd = LvAdvertCodecTest.peer();
            LvAdvert unsubscribable = new LvAdvert(odd, 1, Instant.ofEpochMilli(clock.get() + 5_000),
                    List.of("/ip4/127.0.0.1/tcp/4001/p2p/" + odd), List.of(
                    new LvAdvert.Capability("urn:stream:café", "urn:stream:café/hw", "g", "urn:profile:hw",
                            Set.of(LvAdvert.Op.SUBSCRIBE), Set.of(LvAdvert.FilterKind.ALL), 0),
                    new LvAdvert.Capability("urn:src:long", "urn:src:long/" + "x".repeat(1_100), "g",
                            "urn:profile:hw", Set.of(LvAdvert.Op.SUBSCRIBE), Set.of(LvAdvert.FilterKind.ALL), 0)));
            d.offerNow(odd, unsubscribable.encode());
            assertEquals(2L, d.counters().get(LiveViewDiscovery.UNSUBSCRIBABLE));
            assertEquals(0, d.discoveredPeers(), "nothing dialable was taken up");
            assertTrue(subscriber.targets().isEmpty(), "never dialed: " + subscriber.targets());

            // x moves from peer a to peer b: a's withdrawal is accepted first, b's claim is accepted and acted on
            // before a's queued act runs — a's act must not unsubscribe b's subscription
            String a = LvAdvertCodecTest.peer();
            String b = LvAdvertCodecTest.peer();
            long m = clock.addAndGet(1_000);
            d.offerNow(a, LvAdvertCodecTest.advert(a, 1, Instant.ofEpochMilli(m + 5_000), "mv").encode());
            AdvertTracker.Result aWithdraws = d.tracker().offer(a,
                    LvAdvertCodecTest.advert(a, 2, Instant.ofEpochMilli(m + 5_000)).encode(), m);
            AdvertTracker.Result bClaims = d.tracker().offer(b,
                    LvAdvertCodecTest.advert(b, 1, Instant.ofEpochMilli(m + 5_000), "mv").encode(), m);
            assertEquals(AdvertTracker.Outcome.ACCEPTED, aWithdraws.outcome());
            assertEquals(1, bClaims.owned().size(), "b owns x once a released it");
            d.act(bClaims);
            d.act(aWithdraws);
            assertTrue(subscriber.targets().entrySet().stream().anyMatch(e -> e.getKey().source().endsWith(":mv")
                    && e.getValue().endsWith(b)), "x still subscribed, from b: " + subscriber.targets());

            // peer c supplies y; peer d claims y after c's lease deadline but before the lease check marks c
            // expired: d takes y over, and the lease check then leaves d's subscription alone
            d.checkLeases(clock.addAndGet(6_000));                // frees tracker slots for c and d
            String c = LvAdvertCodecTest.peer();
            String e = LvAdvertCodecTest.peer();
            long y = clock.addAndGet(1_000);
            d.offerNow(c, LvAdvertCodecTest.advert(c, 1, Instant.ofEpochMilli(y + 500), "dl").encode());
            clock.set(y + 500);
            d.offerNow(e, LvAdvertCodecTest.advert(e, 1, Instant.ofEpochMilli(y + 5_000), "dl").encode());
            d.checkLeases(clock.get());
            assertTrue(subscriber.targets().entrySet().stream().anyMatch(t -> t.getKey().source().endsWith(":dl")
                    && t.getValue().endsWith(e)), "y subscribed from d: " + subscriber.targets());
        } finally {
            d.close();
            subscriber.close();
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void aTickAfterARepairPublishesTheRepairsAdvertNotANewerOne() throws Exception {
        Gossip gossip = new Gossip();
        Host host = new HostBuilder().keyType(KeyType.ED25519).protocol(gossip).listen("/ip4/127.0.0.1/tcp/0").build();
        host.start().get(30, TimeUnit.SECONDS);
        List<LvAdvert> published = new CopyOnWriteArrayList<>();
        PubsubPublisherApi recording = new PubsubPublisherApi() {
            @Override
            public CompletableFuture<Unit> publish(ByteBuf data, Topic... topics) {
                return publishExt(data, null, null, topics);
            }

            @Override
            public CompletableFuture<Unit> publishExt(ByteBuf data, byte[] from, Long seqId, Topic... topics) {
                byte[] bytes = new byte[data.readableBytes()];
                data.readBytes(bytes);
                try {
                    published.add(LvAdvert.decode(bytes, 16 * 1024));
                } catch (LvAdvert.AdvertException e) {
                    throw new IllegalStateException(e);
                }
                return CompletableFuture.completedFuture(Unit.INSTANCE);
            }
        };
        List<LvAdvert.Capability> caps = List.of(new LvAdvert.Capability("urn:src:own", "urn:src:own/hw", "g",
                "urn:profile:hw", Set.of(LvAdvert.Op.SUBSCRIBE), Set.of(LvAdvert.FilterKind.ALL), 0));
        AtomicLong clock = new AtomicLong(1_800_000_000_000L);
        long t0 = clock.get();
        LiveViewDiscovery d = new LiveViewDiscovery(host, gossip, recording, "c",
                new DiscoveryLimits(16 * 1024, 100, 4, 10_000), clock::get, () -> caps,
                () -> List.of("/ip4/127.0.0.1/tcp/4001/p2p/" + host.getPeerId().toBase58()), null, List.of());
        try {
            d.start();
            awaitTrue(() -> published.size() == 1, "the first advert");
            // just past half the lease, before the next tick: a repair renews the advert ...
            clock.set(t0 + 5_001);
            LvAdvert repaired = LvAdvert.decode(d.current("c"), 16 * 1024);
            assertTrue(repaired.advertSeq() > published.get(0).advertSeq(), "the repair renewed the advert");
            // ... and the due tick publishes that renewal instead of minting (and spending) another
            awaitTrue(() -> published.size() == 2, "the renewal published");
            assertEquals(repaired.advertSeq(), published.get(1).advertSeq());
        } finally {
            d.close();
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }

    private static void awaitTrue(java.util.function.BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out waiting for " + what);
            Thread.sleep(10);
        }
    }

    @Test
    void aRepairAnswerIsMintedOnTheDiscoveryThreadNotTheCallers() throws Exception {
        Gossip gossip = new Gossip();
        Host host = new HostBuilder().keyType(KeyType.ED25519).protocol(gossip).listen("/ip4/127.0.0.1/tcp/0").build();
        host.start().get(30, TimeUnit.SECONDS);
        List<LvAdvert.Capability> caps = List.of(new LvAdvert.Capability("urn:src:own", "urn:src:own/hw", "g",
                "urn:profile:hw", Set.of(LvAdvert.Op.SUBSCRIBE), Set.of(LvAdvert.FilterKind.ALL), 0));
        List<String> mintedOn = new CopyOnWriteArrayList<>();
        // the exports may read the policy (a repository transaction): never on the repair listener's event loop
        LiveViewDiscovery d = new LiveViewDiscovery(host, gossip, gossip.createPublisher(host.getPrivKey(), 1), "c",
                new DiscoveryLimits(16 * 1024, 100, 4, 10_000), System::currentTimeMillis, () -> {
                    mintedOn.add(Thread.currentThread().getName());
                    return caps;
                }, () -> List.of("/ip4/127.0.0.1/tcp/4001/p2p/" + host.getPeerId().toBase58()), null, List.of());
        try {
            byte[] answer = d.currentAsync("c").get(10, TimeUnit.SECONDS);
            assertEquals(host.getPeerId().toBase58(), LvAdvert.decode(answer, 16 * 1024).peer());
            assertEquals(List.of("cqels-p2p-lv-discovery"), mintedOn);
            assertNull(d.currentAsync("other").get(10, TimeUnit.SECONDS), "nothing for another community");
        } finally {
            d.close();
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void anAdvertThatCannotBeEncodedNeverStopsTheLeaseChecks() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        LiveViewProtocol binding = new LiveViewProtocol(null, limits);
        Gossip gossip = new Gossip();
        Host host = new HostBuilder().keyType(KeyType.ED25519).protocol(gossip, binding)
                .listen("/ip4/127.0.0.1/tcp/0").build();
        host.start().get(30, TimeUnit.SECONDS);
        AtomicLong clock = new AtomicLong(1_800_000_000_000L);
        LiveViewSubscriber subscriber = new LiveViewSubscriber(host, binding, new LiveView(limits, null), limits);
        // this node's own export names a profile that is no IRI: every advert it mints throws
        List<LvAdvert.Capability> bad = List.of(new LvAdvert.Capability("urn:src:own", "urn:src:own/hw", "g",
                "myprofile", Set.of(LvAdvert.Op.SUBSCRIBE), Set.of(LvAdvert.FilterKind.ALL), 0));
        LiveViewDiscovery d = new LiveViewDiscovery(host, gossip, gossip.createPublisher(host.getPrivKey(), 1), "c",
                new DiscoveryLimits(16 * 1024, 100, 4, 1_000), clock::get, () -> bad, List::of, subscriber,
                List.of(new StandingInterest("c", "urn:profile:hw", Set.of(LvAdvert.FilterKind.ALL))));
        try {
            String peer = LvAdvertCodecTest.peer();
            d.offerNow(peer, LvAdvertCodecTest.advert(peer, 1, Instant.ofEpochMilli(clock.get() + 500), "p").encode());
            assertEquals(1, d.discoveredPeers());
            d.start();
            clock.addAndGet(1_000);   // the provider's lease passes; only the discovery thread's tick can see it
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            // checkLeases forgets the peer under its lock and unsubscribes after: wait for both
            while ((d.discoveredPeers() != 0 || !subscriber.targets().isEmpty()) && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertEquals(0, d.discoveredPeers(), "the lease was checked although every advert fails");
            assertTrue(subscriber.targets().isEmpty(), "expired: " + subscriber.targets());
        } finally {
            d.close();
            subscriber.close();
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void aPeerEvictedAtTheCapBeforeItsLeaseWasCheckedIsUnsubscribed() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        LiveViewProtocol binding = new LiveViewProtocol(null, limits);
        Gossip gossip = new Gossip();
        Host host = new HostBuilder().keyType(KeyType.ED25519).protocol(gossip, binding)
                .listen("/ip4/127.0.0.1/tcp/0").build();
        host.start().get(30, TimeUnit.SECONDS);
        AtomicLong clock = new AtomicLong(1_800_000_000_000L);
        LiveViewSubscriber subscriber = new LiveViewSubscriber(host, binding, new LiveView(limits, null), limits);
        LiveViewDiscovery d = new LiveViewDiscovery(host, gossip, gossip.createPublisher(host.getPrivKey(), 1), "c",
                new DiscoveryLimits(16 * 1024, 100, 1, 10_000), clock::get, List::of, List::of, subscriber,
                List.of(new StandingInterest("c", "urn:profile:hw", Set.of(LvAdvert.FilterKind.ALL))));
        try {
            String old = LvAdvertCodecTest.peer();
            String next = LvAdvertCodecTest.peer();
            d.offerNow(old, LvAdvertCodecTest.advert(old, 1, Instant.ofEpochMilli(clock.get() + 500), "ev").encode());
            clock.addAndGet(500);   // old's deadline passes; no lease check runs before next's advert
            d.offerNow(next, LvAdvertCodecTest.advert(next, 1, Instant.ofEpochMilli(clock.get() + 5_000), "ev2")
                    .encode());
            assertEquals(1, d.discoveredPeers());
            assertTrue(subscriber.targets().keySet().stream().noneMatch(src -> src.source().endsWith(":ev")),
                    "the evicted peer's source is unsubscribed: " + subscriber.targets());
            assertTrue(subscriber.targets().keySet().stream().anyMatch(src -> src.source().endsWith(":ev2")),
                    "the new provider is taken up, not refused at the cap: " + subscriber.targets());
        } finally {
            d.close();
            subscriber.close();
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }
}
