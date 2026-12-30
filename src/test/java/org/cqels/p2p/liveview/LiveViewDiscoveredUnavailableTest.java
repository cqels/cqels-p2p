package org.cqels.p2p.liveview;

import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Discovery with the retryable {@code REJECT unavailable}: a discovered source refused as unavailable (the
 * provider's policy read fails) backs off and stays a target — not REVOKED, not dropped from discovery — and goes
 * LIVE once the provider admits it.
 */
@Timeout(60)
class LiveViewDiscoveredUnavailableTest {

    static final SourceRef SRC = LiveViewBoundsTest.SRC;

    @Test
    void aDiscoveredSourceRefusedAsUnavailableBacksOffAndStaysATarget() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of());
        AtomicBoolean policyFails = new AtomicBoolean(true);
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits, () -> {
                 if (policyFails.get()) {
                     throw new IllegalStateException("policy store unreachable");
                 }
                 return false;
             });
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            LiveViewExporter.ExportHandle h = p.exporter.export(SRC);
            c.subscriber.discovered(p.address(), SRC, h.gen());
            LvTestHosts.await(() -> c.source(SRC) != null
                            && c.source(SRC).counters().getOrDefault(LiveView.REJECTS, 0L) >= 1,
                    30_000, () -> "refused: " + c.source(SRC));
            assertEquals(Map.of(SRC, p.address()), c.subscriber.targets(), "still a target");
            assertNotEquals(Coverage.REVOKED, c.source(SRC).coverage());

            policyFails.set(false);
            LvTestHosts.await(() -> c.source(SRC).connection() == Connection.LIVE, 30_000,
                    () -> "LIVE after the backoff: " + c.source(SRC));
            assertEquals(Map.of(SRC, p.address()), c.subscriber.targets());
        }
    }
}
