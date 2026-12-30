package org.cqels.p2p;

import org.cqels.engine.CQELSEngine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end gossipsub exchange between two in-process {@link P2pPlugin} nodes on 127.0.0.1 ephemeral ports.
 * Node A dials node B via
 * {@code CQELS_P2P_PEERS}; A publishes on the internal smoke topic in a retry loop, because until the
 * gossipsub mesh forms every publish fails with {@code NoPeersForOutboundMessageException} (verified
 * behavior); B's latch must fire within the retry budget. Runs against the real resolved classpath,
 * which also makes it the regression guard for the parent's guava override (jvm-libp2p's 33.3.1-jre -> 33.7.2-jre).
 */
@Timeout(60)
class P2pGossipsubTwoNodeTest {

    private static final String PAYLOAD = "hello-swarm";
    private static final long RETRY_BUDGET_SECONDS = 30;

    private CQELSEngine engine;

    @BeforeEach
    void setUp() {
        engine = CQELSEngine.builder().id("test-p2p-two-node").withMemoryStore().build();
        engine.start();
    }

    @AfterEach
    void tearDown() {
        if (engine != null) {
            engine.close();
        }
    }

    @Test
    void twoNodesExchangeGossipMessage() throws Exception {
        Map<String, String> envB = Map.of(
                P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0");
        P2pPlugin nodeB = new P2pPlugin(envB::get);
        P2pPlugin nodeA = null;
        try {
            nodeB.initialize(engine, Map.of());

            Map<String, String> envA = Map.of(
                    P2pConfig.ENV_ENABLED, "true",
                    P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0",
                    P2pConfig.ENV_PEERS, nodeB.service().dialableAddress());
            nodeA = new P2pPlugin(envA::get);
            nodeA.initialize(engine, Map.of());

            CountDownLatch delivered = new CountDownLatch(1);
            nodeB.service().addSmokeListener(payload -> {
                if (PAYLOAD.equals(new String(payload, StandardCharsets.UTF_8))) {
                    delivered.countDown();
                }
            });

            // Publish-retry loop: each attempt is bounded (P2pService's 2s publish timeout) and expected to
            // throw NoPeersForOutboundMessageException until the mesh forms — retry, never sleep-and-hope.
            Exception lastPublishFailure = null;
            boolean received = false;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(RETRY_BUDGET_SECONDS);
            while (!received && System.nanoTime() < deadline) {
                try {
                    nodeA.service().publishSmoke(PAYLOAD.getBytes(StandardCharsets.UTF_8));
                } catch (Exception e) {
                    lastPublishFailure = e;
                }
                received = delivered.await(1, TimeUnit.SECONDS);
            }
            assertTrue(received, "node B must receive node A's gossip message within " + RETRY_BUDGET_SECONDS
                    + "s" + (lastPublishFailure == null ? "" : "; last publish failure: " + lastPublishFailure));
        } finally {
            // Independent per-node cleanup: an exception (incl. a @Timeout interrupt) in A's shutdown must
            // never skip B's close and leak its host + Netty threads.
            closeQuietly(nodeA);
            closeQuietly(nodeB);
        }
    }

    private static void closeQuietly(P2pPlugin node) {
        if (node == null) {
            return;
        }
        try {
            node.close();
        } catch (Exception e) {
            // Best-effort cleanup: surface it, but never mask the test result or the other node's close.
            System.err.println("P2pGossipsubTwoNodeTest: node cleanup failed: " + e);
        }
    }
}
