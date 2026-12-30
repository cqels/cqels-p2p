package org.cqels.p2p.liveview;

import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The one-address-per-source rule: discovery never trips it. A provider moving to a new address,
 * a source taken up again after it expired, and a source already subscribed by configuration each leave exactly
 * one target for the source, without an exception.
 */
@Timeout(60)
class LiveViewDiscoveredTargetTest {

    private static String unreachable() {
        return "/ip4/127.0.0.1/tcp/1/p2p/" + PeerId.random().toBase58();
    }

    @Test
    void discoveryKeepsOneTargetPerSourceAcrossMovesExpiryAndConfiguration() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of());
        LiveViewProtocol binding = new LiveViewProtocol(null, limits);
        Host host = LvTestHosts.startHost(binding);
        LiveViewSubscriber subscriber = new LiveViewSubscriber(host, binding, new LiveView(limits, null), limits);
        try {
            SourceRef src = new SourceRef("urn:src:moving", "urn:src:moving/hw");
            String a = unreachable();
            String b = unreachable();
            subscriber.discovered(a, src, "g");
            subscriber.discovered(b, src, "g");   // the provider advertises a new address
            assertEquals(Map.of(src, b), subscriber.targets());
            subscriber.expire(src);
            assertTrue(subscriber.targets().isEmpty());
            subscriber.discovered(a, src, "g");   // taken up again after its lease passed
            assertEquals(Map.of(src, a), subscriber.targets());
            subscriber.expire(src);

            SourceRef configured = new SourceRef("urn:src:configured", "urn:src:configured/hw");
            String c = unreachable();
            subscriber.subscribe(c, configured);
            subscriber.discovered(b, configured, "g");   // discovery leaves a configured source alone
            assertEquals(Map.of(configured, c), subscriber.targets());
        } finally {
            subscriber.close();
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }
}
