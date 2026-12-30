package org.cqels.p2p.liveview;

import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * A subscribe racing an unsubscribe of the same target keeps its new dial. The unsubscribe clears
 * the target's dial attempt while it still holds the lifecycle lock, so the re-subscription's attempt — recorded
 * right after — is never deleted; when that dial fails it retries instead of leaving the target registered but
 * never dialed again.
 */
@Timeout(60)
class LiveViewResubscribeRaceTest {

    static final SourceRef SRC = LiveViewBoundsTest.SRC;

    @Test
    void aSubscribeRacingAnUnsubscribeKeepsRetrying() throws Exception {
        // dials hang on a listener that accepts TCP and never speaks, until the handshake timeout fails them
        LiveViewLimits limits = LvTestHosts.limits(Map.of("CQELS_P2P_LV_HANDSHAKE_TIMEOUT_MS", "500"));
        LiveViewProtocol binding = new LiveViewProtocol(null, limits);
        Host host = LvTestHosts.startHost(binding);
        LiveViewSubscriber subscriber = new LiveViewSubscriber(host, binding, new LiveView(limits, null), limits);
        try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            String address = "/ip4/127.0.0.1/tcp/" + silent.getLocalPort() + "/p2p/" + PeerId.random().toBase58();
            subscriber.subscribe(address, SRC);
            LvTestHosts.await(() -> subscriber.attempt(address, SRC) != 0, 10_000, () -> "first dial");

            long first = subscriber.attempt(address, SRC);
            long[] raced = new long[1];
            subscriber.unsubscribeProbe = () -> {   // the window the old code left open: target removed, lock free
                subscriber.unsubscribeProbe = null;
                subscriber.subscribe(address, SRC);
                try {
                    LvTestHosts.await(() -> subscriber.attempt(address, SRC) > first, 10_000,
                            () -> "the re-subscription dials");
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                raced[0] = subscriber.attempt(address, SRC);
            };
            subscriber.unsubscribe(address, SRC);

            assertEquals(Map.of(SRC, address), subscriber.targets(), "the re-subscription stays a target");
            assertNotEquals(0, raced[0]);
            // its dial times out and is retried: a later attempt, never a target left without one
            LvTestHosts.await(() -> subscriber.attempt(address, SRC) > raced[0], 20_000,
                    () -> "retried after " + raced[0] + ": attempt " + subscriber.attempt(address, SRC));
        } finally {
            subscriber.close();
            host.stop().get(10, TimeUnit.SECONDS);
        }
    }
}
