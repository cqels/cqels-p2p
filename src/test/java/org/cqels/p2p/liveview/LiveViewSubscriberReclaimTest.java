package org.cqels.p2p.liveview;

import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One peer advertising ever new sources and withdrawing them leaves nothing behind. Each
 * discovered source dials an unreachable provider until it expires; afterwards the subscriber holds no per-target
 * entry (targets, backoff, dial generation) and the view no source entry, once the heartbeat sweep has run.
 */
@Timeout(60)
class LiveViewSubscriberReclaimTest {

    private static final int SOURCES = 25;

    @Test
    void expiredDiscoveredSourcesLeaveNoSubscriberOrViewEntry() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "50"));
        LiveViewProtocol binding = new LiveViewProtocol(null, limits);
        Host host = LvTestHosts.startHost(binding);
        LiveView view = new LiveView(limits, null);
        LiveViewSubscriber subscriber = new LiveViewSubscriber(host, binding, view, limits);
        try {
            String unreachable = "/ip4/127.0.0.1/tcp/1/p2p/" + PeerId.random().toBase58();
            for (int i = 0; i < SOURCES; i++) {
                subscriber.discovered(unreachable, new SourceRef("urn:churn:" + i, "urn:churn:" + i + "/hw"), "g");
            }
            // targets, discovered, a dial generation and a failure count each
            LvTestHosts.await(() -> subscriber.targetEntries() >= 4 * SOURCES, 30_000,
                    () -> "failed dials: " + subscriber.targetEntries());
            for (int i = 0; i < SOURCES; i++) {
                subscriber.expire(new SourceRef("urn:churn:" + i, "urn:churn:" + i + "/hw"));
            }
            LvTestHosts.await(() -> subscriber.targetEntries() == 0 && view.state().sources().isEmpty(), 30_000,
                    () -> "reclaimed: " + subscriber.targetEntries() + " entries, " + view.state().sources());
        } finally {
            subscriber.close();
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void aPeerRefusingEverNewSourcesKeepsOnlyItsMostRecentRevocations() {
        LiveViewLimits limits = LvTestHosts.limits(Map.of());
        LiveView view = new LiveView(limits, null);
        for (int i = 0; i < SOURCES; i++) {
            SourceRef ref = new SourceRef("urn:refused:" + i, "urn:refused:" + i + "/hw");
            view.projectionOnly(ref);
            view.revoke(ref, "peer-X");
        }
        SourceRef other = new SourceRef("urn:other", "urn:other/hw");
        view.projectionOnly(other);
        view.revoke(other, "peer-Y");

        view.reclaim(Set.of());
        Set<SourceRef> kept = view.state().sources().keySet();
        assertEquals(limits.maxSubscriptionsPerPeer() + 1, kept.size(), "bounded per provider: " + kept);
        assertTrue(kept.contains(other), "another provider's revocation is its own budget");
        for (int i = SOURCES - limits.maxSubscriptionsPerPeer(); i < SOURCES; i++) {
            SourceRef ref = new SourceRef("urn:refused:" + i, "urn:refused:" + i + "/hw");
            assertTrue(view.revokedBy(ref, "peer-X"), "the most recent revocations stay REVOKED: " + ref);
        }
    }

    @Test
    void everNewPeersRefusingSourcesKeepOnlyTheMostRecentRevocationsOverall() {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_MAX_SUBSCRIPTIONS", "4"));
        LiveView view = new LiveView(limits, null);
        for (int i = 0; i < SOURCES; i++) {
            SourceRef ref = new SourceRef("urn:refused:" + i, "urn:refused:" + i + "/hw");
            view.projectionOnly(ref);
            view.revoke(ref, "peer-" + i);   // a new provider each time, one tombstone each
        }
        view.reclaim(Set.of());
        Set<SourceRef> kept = view.state().sources().keySet();
        assertEquals(4, kept.size(), "bounded across providers: " + kept);
        for (int i = SOURCES - 4; i < SOURCES; i++) {
            assertTrue(view.revokedBy(new SourceRef("urn:refused:" + i, "urn:refused:" + i + "/hw"), "peer-" + i));
        }
    }
}
