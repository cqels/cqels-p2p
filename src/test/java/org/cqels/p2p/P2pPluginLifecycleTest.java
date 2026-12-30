package org.cqels.p2p;

import org.cqels.engine.CQELSEngine;
import org.cqels.plugin.spi.PluginTool;
import org.cqels.plugin.spi.PluginToolResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The {@link P2pPlugin} lifecycle contract: disabled means byte-identical no-op (no host, no
 * threads, zero tools); enabled means a clean start on an ephemeral loopback port, a working {@code status}
 * tool, and an idempotent close. Engine fixture mirrors {@code PluginManagerServiceLoaderTest}.
 */
@Timeout(60)
class P2pPluginLifecycleTest {

    private static final Map<String, String> ENABLED_ENV = Map.of(
            P2pConfig.ENV_ENABLED, "true",
            P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0");

    private CQELSEngine engine;
    private List<PluginTool> captured;

    @BeforeEach
    void setUp() {
        engine = CQELSEngine.builder().id("test-p2p-lifecycle").withMemoryStore().build();
        engine.start();
        captured = new ArrayList<>();
    }

    @AfterEach
    void tearDown() {
        if (engine != null) {
            engine.close();
        }
    }

    @Test
    void disabledByDefaultIsInert() throws Exception {
        P2pPlugin plugin = new P2pPlugin(name -> null);
        plugin.initialize(engine, Map.of());
        plugin.registerTools(captured::add);
        assertNull(plugin.service(), "with CQELS_P2P_ENABLED unset, no service (host/threads) may be created");
        assertTrue(captured.isEmpty(),
                "inert plugin must register ZERO tools — the MCP surface stays byte-identical: " + captured);
        plugin.close();   // must complete normally with nothing to release
    }

    @Test
    void enabledStartsHostAndServesStatus() throws Exception {
        P2pPlugin plugin = new P2pPlugin(toEnv(ENABLED_ENV));
        try {
            plugin.initialize(engine, Map.of());
            plugin.registerTools(captured::add);
            assertEquals(1, captured.size(), "enabled plugin must register exactly one tool: " + captured);
            PluginTool tool = captured.get(0);
            assertEquals("status", tool.name(), "the host advertises this as p2p_status after prefixing");

            PluginToolResult result = tool.handler().handle(Map.of());
            assertFalse(result.isError(), "status must not be an error result: " + result.text());
            String status = result.text();
            assertTrue(status.contains(plugin.service().peerId()),
                    "status must contain the host PeerID: " + status);
            assertTrue(status.contains("/ip4/127.0.0.1/tcp/"),
                    "status must contain the loopback listen address: " + status);
            // tcp/0 was the requested EPHEMERAL port; the reported address must carry the resolved bound port.
            assertFalse(status.contains("/tcp/0\"") || status.contains("/tcp/0/"),
                    "the listen address must report a concrete non-zero port: " + status);
        } finally {
            plugin.close();
        }
    }

    @Test
    void failedStartupIsTransactionalAndLeavesPluginInert() {
        P2pPlugin plugin = new P2pPlugin(toEnv(Map.of(
                P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "not-a-multiaddr")));
        assertThrows(Exception.class, () -> plugin.initialize(engine, Map.of()),
                "an unparseable listen multiaddr must fail initialize()");
        assertNull(plugin.service(),
                "startup is transactional: the service field is assigned only after start() fully succeeds");
        plugin.registerTools(captured::add);
        assertTrue(captured.isEmpty(),
                "a plugin whose start failed must register zero tools: " + captured);
        assertDoesNotThrow(plugin::close, "close() after a failed start has nothing left to release");
    }

    @Test
    void closeStopsCleanlyAndIsIdempotent() throws Exception {
        Set<String> before = liveThreadNames();
        P2pPlugin plugin = new P2pPlugin(toEnv(ENABLED_ENV));
        plugin.initialize(engine, Map.of());
        plugin.close();
        plugin.close();   // idempotent: the second close is a no-op

        // Best-effort thread hygiene: netty event loops may take a moment to die after host.stop(); poll up
        // to 5s that no NEW libp2p/netty event-loop threads (relative to the pre-init snapshot) linger.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        Set<String> lingering = lingeringP2pThreads(before);
        while (!lingering.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(100);
            lingering = lingeringP2pThreads(before);
        }
        assertTrue(lingering.isEmpty(),
                "no new libp2p/nioEventLoop threads may linger 5s after close: " + lingering);
    }

    @Test
    void liveViewThreadsStopOnCloseAndCloseStaysIdempotent() throws Exception {
        Set<String> before = liveThreadNames();
        P2pPlugin provider = new P2pPlugin(toEnv(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LV_EXPORTS, "urn:s:a|urn:s:a/hw")));
        provider.initialize(engine, Map.of());
        P2pPlugin consumer = new P2pPlugin(toEnv(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LV_SUBSCRIBE, provider.service().dialableAddress() + "|urn:s:a|urn:s:a/hw")));
        try {
            consumer.initialize(engine, Map.of());
            assertTrue(liveThreadNames().contains("cqels-p2p-lv-subscriber"), "the subscriber thread runs");
        } finally {
            consumer.close();
            consumer.close();   // idempotent
            provider.close();
            provider.close();
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        Set<String> lingering = lingeringP2pThreads(before);
        while (!lingering.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(100);
            lingering = lingeringP2pThreads(before);
        }
        assertTrue(lingering.isEmpty(), "no live-view/libp2p threads may linger 5s after close: " + lingering);
    }

    private static Function<String, String> toEnv(Map<String, String> env) {
        return env::get;
    }

    private static Set<String> liveThreadNames() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(Thread::isAlive)
                .map(Thread::getName)
                .collect(Collectors.toSet());
    }

    private static Set<String> lingeringP2pThreads(Set<String> before) {
        return liveThreadNames().stream()
                .filter(name -> !before.contains(name))
                .filter(name -> name.contains("libp2p") || name.contains("nioEventLoop")
                        || name.startsWith("cqels-p2p-lv"))
                .collect(Collectors.toSet());
    }
}
