package org.cqels.p2p.liveview;

import org.cqels.p2p.liveview.LiveView.Connection;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Expiring a discovered source on the discovery thread only queues its session's shutdown on the
 * session's event loop; a FRONTIER that session handles in between marks the source FRESH. EXPIRED is applied
 * again by the shutdown task itself, after the last frame, so the closed source does not stay FRESH and hold the
 * view frontier back.
 */
@Timeout(60)
class LiveViewExpireRaceTest {

    static final SourceRef SRC = LiveViewBoundsTest.SRC;

    @Test
    void aFrontierHandledAfterExpireDoesNotLeaveTheSourceFresh() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of());
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            LiveViewExporter.ExportHandle h = p.exporter.export(SRC);
            c.subscriber.discovered(p.address(), SRC, h.gen());
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "LIVE: " + c.source(SRC));
            SubscriberSession session = c.subscriber.activeSessions().values().iterator().next();

            // hold the session's event loop, so expire's shutdown task queues behind a FRONTIER it then handles
            CountDownLatch expired = new CountDownLatch(1);
            CountDownLatch handled = new CountDownLatch(1);
            session.executor().execute(() -> {
                try {
                    expired.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                c.view.frontier(SRC, 1_000);   // what the session does for a FRONTIER read before its shutdown
                handled.countDown();
            });
            c.subscriber.expire(SRC);
            assertEquals(Coverage.EXPIRED, c.source(SRC).coverage());
            expired.countDown();
            handled.await(10, TimeUnit.SECONDS);

            LvTestHosts.await(() -> c.subscriber.activeSessions().isEmpty(), 30_000,
                    () -> "session ended: " + c.subscriber.activeSessions());
            assertEquals(Coverage.EXPIRED, c.source(SRC).coverage(), "the closed source is not left FRESH");
            assertEquals(Connection.CLOSED, c.source(SRC).connection());
        }
    }

    @Test
    void aRevocationHandledAfterExpireIsNotOverwrittenByExpired() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "100"));
        try (LvTestHosts.Provider p = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer c = new LvTestHosts.Consumer(limits)) {
            LiveViewExporter.ExportHandle h = p.exporter.export(SRC);
            c.subscriber.discovered(p.address(), SRC, h.gen());
            LvTestHosts.await(() -> c.source(SRC) != null && c.source(SRC).connection() == Connection.LIVE,
                    30_000, () -> "LIVE: " + c.source(SRC));
            SubscriberSession session = c.subscriber.activeSessions().values().iterator().next();
            String provider = p.host.getPeerId().toBase58();

            // hold the session's event loop: a GAP revoked is handled after expire() decided, before its shutdown task
            CountDownLatch expired = new CountDownLatch(1);
            CountDownLatch handled = new CountDownLatch(1);
            session.executor().execute(() -> {
                try {
                    expired.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                c.view.revoke(SRC, provider);   // what the session does for a GAP revoked read before its shutdown
                handled.countDown();
            });
            c.subscriber.expire(SRC);
            assertEquals(Coverage.EXPIRED, c.source(SRC).coverage());
            expired.countDown();
            handled.await(10, TimeUnit.SECONDS);

            LvTestHosts.await(() -> c.subscriber.activeSessions().isEmpty(), 30_000,
                    () -> "session ended: " + c.subscriber.activeSessions());
            assertEquals(Coverage.REVOKED, c.source(SRC).coverage(), "the shutdown task's EXPIRED did not overwrite it");
            assertTrue(c.view.revokedBy(SRC, provider));

            c.subscriber.discovered(p.address(), SRC, h.gen());   // the refusing provider advertises again
            Thread.sleep(10 * limits.heartbeatMs());
            assertTrue(c.subscriber.targets().isEmpty(), "not re-dialed: " + c.subscriber.targets());
            assertTrue(c.subscriber.activeSessions().isEmpty());
            assertEquals(Coverage.REVOKED, c.source(SRC).coverage());
        }
    }
}
