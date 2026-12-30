package org.cqels.p2p;

import org.cqels.p2p.liveview.LiveViewLimits;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The {@code CQELS_P2P_LV_*} configuration: defaults, overrides, fail-fast parsing. */
@Timeout(60)
class LiveViewLimitsTest {

    @Test
    void defaultsMatchTheBrief() {
        LiveViewLimits d = LiveViewLimits.defaults();
        assertEquals(64, d.maxSubscriptions());
        assertEquals(8, d.maxSubscriptionsPerPeer());
        assertEquals(256 * 1024, d.maxBodyBytes());
        assertEquals(1_000, d.maxStatements());
        assertEquals(100_000, d.maxSnapshotRecords());
        assertEquals(64L * 1024 * 1024, d.maxSnapshotBytes());
        assertEquals(100_000, d.maxExportRecords());
        assertEquals(64L * 1024 * 1024, d.maxExportBytes());
        assertEquals(10_000, d.liveBufferFrames());
        assertEquals(64L * 1024 * 1024, d.liveBufferBytes());
        assertEquals(256, d.creditWindow());
        assertEquals(10_000, d.handshakeTimeoutMs());
        assertEquals(5_000, d.heartbeatMs());
        assertEquals(3, d.staleMisses());
        assertEquals(30_000, d.slowConsumerMs());
        assertEquals(5_000, d.retainRevs());
        assertEquals(8L * 1024 * 1024, d.retainBytes());
        assertEquals(10_000, d.sendQueueFrames());
        assertEquals(16L * 1024 * 1024, d.sendQueueBytes());
        assertEquals(100_000, d.maxViewRecords());
        assertEquals(0, d.rangeMs());
        assertEquals(0, d.latenessMs());
    }

    @Test
    void envOverridesAndRejectsBadValues() {
        LiveViewLimits l = LiveViewLimits.fromEnv(Map.of(
                "CQELS_P2P_LV_CREDIT_WINDOW", " 4 ", "CQELS_P2P_LV_RANGE_MS", "10000")::get);
        assertEquals(4, l.creditWindow());
        assertEquals(10_000, l.rangeMs());
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "0")::get));
        assertTrue(e.getMessage().contains("CQELS_P2P_LV_HEARTBEAT_MS"), e.getMessage());
        assertThrows(IllegalArgumentException.class,
                () -> LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_LATENESS_MS", "-1")::get));
        assertThrows(IllegalArgumentException.class,
                () -> LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_MAX_STATEMENTS", "many")::get));
    }

    @Test
    void p2pConfigCarriesTheLiveViewKeysAndStaysInertWhenDisabled() {
        P2pConfig c = P2pConfig.fromEnv(Map.of(
                P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LV_EXPORTS, "urn:s:a|urn:s:a/w, ,",
                P2pConfig.ENV_LV_SUBSCRIBE, "/ip4/127.0.0.1/tcp/1/p2p/X|urn:s:a|urn:s:a/w",
                P2pConfig.ENV_LV_POLICY_ACTIVE, "TRUE",
                P2pConfig.ENV_LV_ENGINE_BRIDGE, "true")::get);
        assertEquals(List.of("urn:s:a|urn:s:a/w"), c.lvExports());
        assertEquals(List.of("/ip4/127.0.0.1/tcp/1/p2p/X|urn:s:a|urn:s:a/w"), c.lvSubscribe());
        assertTrue(c.lvPolicyActive());
        assertTrue(c.lvEngineBridge());

        P2pConfig off = P2pConfig.fromEnv(Map.of("CQELS_P2P_LV_HEARTBEAT_MS", "garbage")::get);
        assertFalse(off.enabled());
        assertFalse(off.lvEngineBridge(), "the engine bridge is off by default");
        assertEquals(LiveViewLimits.defaults(), off.lvLimits(),
                "a disabled plugin never parses (or fails on) the live-view bounds");
    }

    @Test
    void theResumeRingLeavesHalfTheSendQueueAsHeadroom() {
        LiveViewLimits d = LiveViewLimits.defaults();
        assertTrue(d.retainBytes() <= d.sendQueueBytes() / 2, "a full resume replay takes at most half (bytes)");
        assertTrue(d.retainRevs() <= d.sendQueueFrames() / 2, "a full resume replay takes at most half (frames)");

        // lowering only the queue starts and clamps the derived ring
        LiveViewLimits q = LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_SEND_QUEUE_BYTES", "1048576",
                "CQELS_P2P_LV_SEND_QUEUE_FRAMES", "100")::get);
        assertEquals(512L * 1024, q.retainBytes());
        assertEquals(50, q.retainRevs());

        // an explicit ring within half the queue is kept; one beyond it fails start, naming both variables
        assertEquals(500, LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_RETAIN_BYTES", "500",
                "CQELS_P2P_LV_SEND_QUEUE_BYTES", "1000")::get).retainBytes());
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_RETAIN_BYTES", "501",
                        "CQELS_P2P_LV_SEND_QUEUE_BYTES", "1000")::get));
        assertTrue(e.getMessage().contains("CQELS_P2P_LV_RETAIN_BYTES")
                && e.getMessage().contains("CQELS_P2P_LV_SEND_QUEUE_BYTES"), e.getMessage());
        assertThrows(IllegalArgumentException.class,
                () -> LiveViewLimits.fromEnv(Map.of("CQELS_P2P_LV_RETAIN_REVS", "6",
                        "CQELS_P2P_LV_SEND_QUEUE_FRAMES", "10")::get));
    }

    @Test
    void theThreeComponentConstructorKeepsTheLiveViewDefaults() {
        assertEquals(P2pConfig.fromEnv(Map.of("CQELS_P2P_LISTEN", "/ip4/127.0.0.1/tcp/0")::get),
                new P2pConfig(false, "/ip4/127.0.0.1/tcp/0", List.of()));
    }
}
