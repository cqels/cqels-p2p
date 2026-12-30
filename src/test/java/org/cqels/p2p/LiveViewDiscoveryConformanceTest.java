package org.cqels.p2p;

import io.libp2p.core.Connection;
import io.libp2p.core.Host;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multistream.ProtocolBinding;
import io.libp2p.core.pubsub.MessageApi;
import io.libp2p.core.pubsub.PubsubPublisherApi;
import io.libp2p.core.pubsub.Topic;
import io.libp2p.pubsub.gossip.Gossip;
import io.netty.buffer.Unpooled;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.p2p.liveview.LiveViewLimits;
import org.cqels.p2p.liveview.LiveViewProtocol;
import org.cqels.p2p.liveview.LiveViewSubscriber;
import org.cqels.p2p.liveview.check.Recorded;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.cqels.p2p.liveview.discovery.AdvertProtocol;
import org.cqels.p2p.liveview.discovery.AdvertTracker;
import org.cqels.p2p.liveview.discovery.DiscoveryLimits;
import org.cqels.p2p.liveview.discovery.LiveViewDiscovery;
import org.cqels.p2p.liveview.discovery.LiveViewDiscovery.StandingInterest;
import org.cqels.p2p.liveview.discovery.LvAdvert;
import org.cqels.p2p.liveview.discovery.LvAdvert.Capability;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The discovery rules on loopback hosts with a hand-driven advertiser: the provider's exporter and hosts are real, but
 * the test writes every advert (sequence, lease, capabilities) itself, so each rule is hit exactly once.
 * Capability change (a second stream appears) → discovered and LIVE; lease expiry → EXPIRED with records kept;
 * a stale replayed advert and a newer advert whose lease is already past → dropped, counted, still EXPIRED; an
 * advert lost from gossip → repaired by {@code /cqels/lv/adverts/1.0} on reconnect → resume → FRESH. The
 * {@link ReferenceChecker} replays the advert rules and the coverage independently.
 */
@Timeout(120)
class LiveViewDiscoveryConformanceTest {

    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final String COMMUNITY = "c2";
    private static final String PROFILE = "urn:profile:hw";
    private static final SourceRef A = new SourceRef("urn:src:a", "urn:src:a/hw");
    private static final SourceRef B = new SourceRef("urn:src:b", "urn:src:b/hw");
    private static final LiveViewLimits LIMITS = LiveViewLimits.fromEnv(Map.of(
            "CQELS_P2P_LV_HEARTBEAT_MS", "200", "CQELS_P2P_LV_STALE_MISSES", "25")::get);
    private static final DiscoveryLimits DISCOVERY = new DiscoveryLimits(16 * 1024, 100, 16, 30_000);

    static List<Statement> obs(String obs, int value) {
        return List.of(VF.createStatement(VF.createIRI(obs), VF.createIRI("urn:p:result"), VF.createLiteral(value),
                VF.createIRI("urn:g")));
    }

    static void await(BooleanSupplier condition, Supplier<String> what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out after 30 s waiting for " + what.get());
            }
            Thread.sleep(10);
        }
    }

    static Host host(ProtocolBinding<?>... bindings) throws Exception {
        Host h = new HostBuilder().keyType(KeyType.ED25519).protocol(bindings).listen("/ip4/127.0.0.1/tcp/0").build();
        h.start().get(30, TimeUnit.SECONDS);
        return h;
    }

    static String dialable(Host h) {
        String addr = h.listenAddresses().get(0).toString();
        return addr.contains("/p2p/") ? addr : addr + "/p2p/" + h.getPeerId().toBase58();
    }

    /** A provider whose adverts the test writes: real exporter and live-view binding, scripted advertising. */
    static final class ScriptedProvider implements AutoCloseable {
        final LiveViewExporter exporter = new LiveViewExporter(LIMITS, () -> false);
        final Gossip gossip = P2pService.newGossip();
        final Host host;
        final PubsubPublisherApi publisher;
        volatile byte[] current;

        ScriptedProvider() throws Exception {
            host = host(gossip, new LiveViewProtocol(exporter, LIMITS),
                    new AdvertProtocol(COMMUNITY, c -> CompletableFuture.completedFuture(COMMUNITY.equals(c) ? current : null),
                            DISCOVERY.maxAdvertBytes(), LIMITS.handshakeTimeoutMs()));
            gossip.subscribe((Consumer<MessageApi>) m -> { }, new Topic(LiveViewDiscovery.TOPIC_PREFIX + COMMUNITY));
            publisher = gossip.createPublisher(host.getPrivKey(), 1);
        }

        LvAdvert advert(long seq, long leaseUntilMs, LiveViewExporter.ExportHandle... handles) {
            List<Capability> caps = new ArrayList<>();
            for (LiveViewExporter.ExportHandle h : handles) {
                caps.add(new Capability(h.source().source(), h.source().stream(), h.gen(), PROFILE,
                        Set.of(LvAdvert.Op.SUBSCRIBE), Set.of(LvAdvert.FilterKind.ALL), h.retainedFrom()));
            }
            return new LvAdvert(host.getPeerId().toBase58(), seq, Instant.ofEpochMilli(leaseUntilMs),
                    List.of(dialable(host)), caps);
        }

        /** Publish on the advert topic, retrying (bounded) while no mesh peer is known yet. */
        void publish(byte[] advert) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (true) {
                try {
                    publisher.publish(Unpooled.wrappedBuffer(advert), new Topic(LiveViewDiscovery.TOPIC_PREFIX + COMMUNITY))
                            .get(2, TimeUnit.SECONDS);
                    return;
                } catch (Exception e) {
                    if (System.nanoTime() > deadline) {
                        fail("advert not published within 30 s: " + e);
                    }
                    Thread.sleep(100);
                }
            }
        }

        @Override
        public void close() throws Exception {
            try {
                exporter.close();
            } finally {
                host.stop().get(10, TimeUnit.SECONDS);
            }
        }
    }

    /** A consumer node: signature-verifying gossip, live-view subscriber and discovery with standing interest. */
    static final class DiscoveringConsumer implements AutoCloseable {
        final Gossip gossip = P2pService.newGossip();
        final LiveView view = new LiveView(LIMITS, null);
        final LiveViewProtocol binding = new LiveViewProtocol(null, LIMITS);
        final Host host;
        final LiveViewSubscriber subscriber;
        final LiveViewDiscovery discovery;

        DiscoveringConsumer(String community) throws Exception {
            host = host(gossip, binding, new AdvertProtocol(community, c -> CompletableFuture.completedFuture(null),
                    DISCOVERY.maxAdvertBytes(), LIMITS.handshakeTimeoutMs()));
            subscriber = new LiveViewSubscriber(host, binding, view, LIMITS);
            discovery = new LiveViewDiscovery(host, gossip, gossip.createPublisher(host.getPrivKey(), 1), community,
                    DISCOVERY, System::currentTimeMillis, List::of, List::of, subscriber,
                    List.of(new StandingInterest(community, PROFILE, Set.of(LvAdvert.FilterKind.ALL))));
            discovery.start();
        }

        LiveView.SourceState source(SourceRef src) {
            return view.state().sources().get(src);
        }

        long counter(String name) {
            return discovery.counters().getOrDefault(name, 0L);
        }

        void connect(String address) throws Exception {
            host.getNetwork().connect(Multiaddr.fromString(address)).get(10, TimeUnit.SECONDS);
        }

        void disconnectAll() throws Exception {
            for (Connection c : host.getNetwork().getConnections()) {
                c.close().get(10, TimeUnit.SECONDS);
            }
            await(() -> host.getNetwork().getConnections().isEmpty(), () -> "all connections closed");
        }

        @Override
        public void close() throws Exception {
            try {
                discovery.close();
                subscriber.close();
            } finally {
                host.stop().get(10, TimeUnit.SECONDS);
            }
        }
    }

    private static void record(ReferenceChecker checker, LvAdvert a, long atMs) {
        for (Capability c : a.capabilities()) {
            checker.record(new ReferenceChecker.Advert(a.peer(), new SourceRef(c.source(), c.stream()), c.gen(),
                    a.advertSeq(), a.lease().toEpochMilli(), atMs));
        }
    }

    private static boolean caughtUp(DiscoveringConsumer c, SourceRef src, LiveViewExporter.ExportHandle h) {
        LiveView.SourceState s = c.source(src);
        return s != null && s.coverage() == Coverage.FRESH && s.cursor() != null && s.cursor().rev() == h.rev()
                && s.connection() == LiveView.Connection.LIVE;
    }

    @Test
    void c2CapabilityChangeLeaseExpiryReplayAndRepair() throws Exception {
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        try (ScriptedProvider p = new ScriptedProvider(); DiscoveringConsumer c = new DiscoveringConsumer(COMMUNITY)) {
            Recorded a = new Recorded(p.exporter.export(A), checker);
            Recorded b = new Recorded(p.exporter.export(B), checker);
            a.insert("urn:obs:a1", 1_000, obs("urn:obs:a1", 1));
            b.insert("urn:obs:b1", 1_100, obs("urn:obs:b1", 2));

            // 1. the first advert reaches the consumer only by repair-on-connect: discovered → LIVE, FRESH
            long now = System.currentTimeMillis();
            LvAdvert a1 = p.advert(1, now + 50_000, a.handle());
            p.current = a1.encode();
            record(checker, a1, now);
            c.connect(dialable(p.host));
            await(() -> caughtUp(c, A, a.handle()), () -> "A discovered by repair and LIVE: " + c.source(A));
            assertEquals(1, c.source(A).counters().get(LiveView.DISCOVERED));
            assertEquals(1, c.counter(LiveViewDiscovery.REPAIRS));

            // 2. capability change: a second stream appears in the next advert (gossip)
            now = System.currentTimeMillis();
            LvAdvert a2 = p.advert(2, now + 50_000, a.handle(), b.handle());
            record(checker, a2, now);
            p.publish(a2.encode());
            await(() -> caughtUp(c, B, b.handle()), () -> "B discovered from gossip and LIVE: " + c.source(B));

            // 3. a short lease, never renewed: both sources EXPIRED, their records kept
            now = System.currentTimeMillis();
            LvAdvert a3 = p.advert(3, now + 1_500, a.handle(), b.handle());
            record(checker, a3, now);
            p.publish(a3.encode());
            await(() -> c.discovery.tracker().expired() == 1, () -> "lease expired: " + c.discovery.counters());
            checker.record(new ReferenceChecker.LeaseExpired(a3.peer()));
            await(() -> c.source(A).coverage() == Coverage.EXPIRED && c.source(B).coverage() == Coverage.EXPIRED,
                    () -> "EXPIRED: " + c.source(A) + " " + c.source(B));
            checker.assertCoverage(c.view.state());
            assertEquals(2, c.view.state().records().size(), "records kept, not deleted");

            a.insert("urn:obs:a2", 1_200, obs("urn:obs:a2", 3));   // written while the consumer is away

            // 4. a stale replayed advert (still within its lease) is dropped: still EXPIRED
            now = System.currentTimeMillis();
            record(checker, a1, now);
            p.publish(a1.encode());
            await(() -> c.counter(AdvertTracker.REPLAY_DROPPED) == 1, () -> "replay dropped: " + c.discovery.counters());

            // 5. a newer advert whose lease is already past is dropped too
            now = System.currentTimeMillis();
            LvAdvert a4 = p.advert(4, now - 1_000, a.handle(), b.handle());
            record(checker, a4, now);
            p.publish(a4.encode());
            await(() -> c.counter(AdvertTracker.LEASE_DROPPED) == 1, () -> "lease-past dropped: " + c.discovery.counters());
            assertEquals(Coverage.EXPIRED, c.source(A).coverage());
            assertEquals(Coverage.EXPIRED, c.source(B).coverage());

            // 6. the next advert is lost (never gossiped); reconnecting repairs it: resume → FRESH
            now = System.currentTimeMillis();
            LvAdvert a5 = p.advert(5, now + 50_000, a.handle(), b.handle());
            p.current = a5.encode();
            c.disconnectAll();
            record(checker, a5, System.currentTimeMillis());
            c.connect(dialable(p.host));
            await(() -> caughtUp(c, A, a.handle()) && caughtUp(c, B, b.handle()),
                    () -> "repaired and resumed: " + c.source(A) + " " + c.source(B));
            assertTrue(c.source(A).counters().getOrDefault(LiveView.RESUMES, 0L) >= 1,
                    "A resumed from its cursor (history retained): " + c.source(A));

            LiveView.State state = c.view.state();
            checker.assertCoverage(state);
            checker.assertInvariants(state);
            ReferenceChecker.AdvertOutcomes want = checker.expectedAdvertOutcomes();
            assertEquals(want.accepted(), c.counter(AdvertTracker.ADVERTS_SEEN), c.discovery.counters().toString());
            assertEquals(want.replay(), c.counter(AdvertTracker.REPLAY_DROPPED));
            assertEquals(want.leasePast(), c.counter(AdvertTracker.LEASE_DROPPED));
        }
    }

    @Test
    void aCapabilityLeavingItsOwnersAdvertIsExpiredWithItsRecordsKept() throws Exception {
        try (ScriptedProvider p = new ScriptedProvider(); DiscoveringConsumer c = new DiscoveringConsumer(COMMUNITY)) {
            LiveViewExporter.ExportHandle a = p.exporter.export(A);
            LiveViewExporter.ExportHandle b = p.exporter.export(B);
            a.insert("urn:obs:a1", 1_000, obs("urn:obs:a1", 1));
            b.insert("urn:obs:b1", 1_100, obs("urn:obs:b1", 2));
            long now = System.currentTimeMillis();
            p.current = p.advert(1, now + 50_000, a, b).encode();
            c.connect(dialable(p.host));
            await(() -> caughtUp(c, A, a) && caughtUp(c, B, b), () -> "both LIVE: " + c.source(A) + " " + c.source(B));

            p.publish(p.advert(2, System.currentTimeMillis() + 50_000, a).encode());   // B is no longer offered
            await(() -> c.source(B).coverage() == Coverage.EXPIRED, () -> "B EXPIRED: " + c.source(B));
            assertEquals(1, c.source(B).counters().get(LiveView.LEASE_EXPIRED));
            assertEquals(Coverage.FRESH, c.source(A).coverage());
            assertEquals(2, c.view.state().records().size(), "B's record kept, not deleted");
            await(() -> c.source(B).connection() == LiveView.Connection.CLOSED, () -> "B not dialed: " + c.source(B));
        }
    }

    @Test
    void aRepairAsksForThisCommunityOnly() throws Exception {
        try (ScriptedProvider p = new ScriptedProvider(); DiscoveringConsumer c = new DiscoveringConsumer("other")) {
            LiveViewExporter.ExportHandle h = p.exporter.export(A);
            p.current = p.advert(1, System.currentTimeMillis() + 60_000, h).encode();
            c.connect(dialable(p.host));
            await(() -> c.counter(LiveViewDiscovery.REPAIR_EMPTY) == 1, () -> "an empty repair answer for another "
                    + "community: " + c.discovery.counters());
            assertEquals(0, c.counter(AdvertTracker.ADVERTS_SEEN), c.discovery.counters().toString());
            assertTrue(c.view.state().sources().isEmpty());
        }
    }
}
