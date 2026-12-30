package org.cqels.p2p;

import io.libp2p.core.PeerId;
import org.cqels.engine.CQELSEngine;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.Coverage;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.p2p.liveview.check.Recorded;
import org.cqels.p2p.liveview.check.ReferenceChecker;
import org.cqels.p2p.liveview.discovery.LiveViewDiscovery;
import org.cqels.p2p.liveview.discovery.LvAdvert;
import org.cqels.plugin.spi.PluginTool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Discovery through real {@link P2pPlugin}s: a late-joining provider is discovered by a consumer's
 * standing interest (DISCOVERED → LIVE, FRESH); a provider restarted with its persisted key
 * ({@code CQELS_P2P_KEY_FILE}) keeps its PeerID but, holding no history, exports a new generation — the consumer
 * resyncs to a fresh snapshot of it; the key file is created 0600, reloaded, and refused when it is not a key;
 * {@code p2p_status} reports discovery (with its bounds) and the key file, and the stopped shape after close;
 * a discovered source is never bridged to the engine; the plugin stays inert with the env unset.
 */
@Timeout(180)
class P2pLiveViewDiscoveryTest {

    private static final String PROFILE = "urn:profile:hw";
    private static final SourceRef SRC = new SourceRef("urn:example:source:yard-A", "urn:example:source:yard-A/hw");

    private final List<CQELSEngine> engines = new ArrayList<>();
    private final List<P2pPlugin> plugins = new ArrayList<>();

    @TempDir
    Path dir;

    @AfterEach
    void tearDown() throws Exception {
        for (P2pPlugin p : plugins) {
            p.close();
        }
        engines.forEach(CQELSEngine::close);
    }

    private P2pPlugin plugin(String id, Map<String, String> extra) throws Exception {
        CQELSEngine e = CQELSEngine.builder().id(id).withMemoryStore().build();
        e.start();
        engines.add(e);
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0", "CQELS_P2P_LV_HEARTBEAT_MS", "200",
                "CQELS_P2P_LV_STALE_MISSES", "25"));
        env.putAll(extra);
        P2pPlugin p = new P2pPlugin(env::get);
        p.initialize(e, Map.of());
        plugins.add(p);
        return p;
    }

    private P2pPlugin consumer() throws Exception {
        return plugin("lv-consumer-" + plugins.size(), Map.of(P2pConfig.ENV_LV_INTEREST, PROFILE));
    }

    private P2pPlugin provider(P2pPlugin consumer, Map<String, String> extra) throws Exception {
        Map<String, String> env = new HashMap<>(Map.of(
                P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream() + "|" + PROFILE,
                P2pConfig.ENV_PEERS, consumer.service().dialableAddress()));
        env.putAll(extra);
        return plugin("lv-provider-" + plugins.size(), env);
    }

    private static String status(P2pPlugin p) throws Exception {
        List<PluginTool> tools = new ArrayList<>();
        p.registerTools(tools::add);
        return tools.get(0).handler().handle(Map.of()).text();
    }

    private static boolean caughtUp(LiveView view, LiveViewExporter.ExportHandle h) {
        LiveView.SourceState s = view.state().sources().get(SRC);
        return s != null && s.connection() == LiveView.Connection.LIVE && s.coverage() == Coverage.FRESH
                && s.cursor() != null && s.cursor().gen().equals(h.gen()) && s.cursor().rev() == h.rev();
    }

    /** The advert the node hands out now (the repair answer, re-minted at half its lease). */
    private static LvAdvert advert(P2pPlugin p) {
        LiveViewDiscovery d = p.service().discovery();
        try {
            return LvAdvert.decode(d.current(d.community()), Integer.MAX_VALUE);
        } catch (LvAdvert.AdvertException e) {
            throw new IllegalStateException(e);
        }
    }

    private static long advertisedRetainedFrom(P2pPlugin p) {
        return advert(p).capabilities().get(0).retainedFrom();
    }

    @Test
    void underAnActivePolicyTheAdvertCarriesNoRetainedHistory() throws Exception {
        Map<String, String> env = Map.of(P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream() + "|" + PROFILE,
                "CQELS_P2P_LV_RETAIN_REVS", "4", "CQELS_P2P_LV_LEASE_MS", "5000",
                "CQELS_P2P_LV_ADVERTS_PER_PEER_PER_MIN", "100");
        Map<String, String> governed = new HashMap<>(env);
        governed.put(P2pConfig.ENV_LV_POLICY_ACTIVE, "true");
        P2pPlugin open = plugin("lv-advert-open", env);
        P2pPlugin policed = plugin("lv-advert-policy", governed);
        for (P2pPlugin p : List.of(open, policed)) {
            LiveViewExporter.ExportHandle h = p.service().exporter().exports().get(0);
            for (int i = 1; i <= 20; i++) {
                h.insert("urn:obs:" + i, i, LiveViewDiscoveryConformanceTest.obs("urn:obs:" + i, i));
            }
            assertEquals(16L, h.retainedFrom(), "the ring trimmed: the unrestricted value is non-zero");
        }
        long written = System.currentTimeMillis();   // the discovery clock: an advert's lease is its mint time + 5 s
        // an advert minted after the writes: the lease is 5 s (the protocol minimum), so a fresh one at most ~2.5 s later
        LiveViewDiscoveryConformanceTest.await(() -> advertisedRetainedFrom(open) == 16L,
                () -> "without a policy the advert carries the real value");
        // the governed node's advert re-minted after the writes too (within half a lease), not one minted before them
        LiveViewDiscoveryConformanceTest.await(() -> advert(policed).lease().toEpochMilli() - 5_000 >= written,
                () -> "an advert minted after the writes: " + advert(policed));
        assertEquals(0L, advertisedRetainedFrom(policed), "under a policy the gossiped advert hides the hidden writes");
    }

    @Test
    void c1ALateJoiningProviderIsDiscoveredAndGoesLive() throws Exception {
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        P2pPlugin consumer = plugin("lv-consumer-bridge", Map.of(P2pConfig.ENV_LV_INTEREST, PROFILE,
                P2pConfig.ENV_LV_ENGINE_BRIDGE, "true"));
        LiveView view = consumer.service().subscriber().view();
        assertTrue(view.state().sources().isEmpty(), "nothing before a provider exists");

        P2pPlugin provider = provider(consumer, Map.of());
        Recorded h = new Recorded(provider.service().exporter().exports().get(0), checker);
        h.insert("urn:obs:1", 1_000, LiveViewDiscoveryConformanceTest.obs("urn:obs:1", 1));
        h.insert("urn:obs:2", 2_000, LiveViewDiscoveryConformanceTest.obs("urn:obs:2", 2));
        LiveViewDiscoveryConformanceTest.await(() -> caughtUp(view, h.handle()),
                () -> "late joiner LIVE: " + view.state().sources().get(SRC));
        assertEquals(1, view.state().sources().get(SRC).counters().get(LiveView.DISCOVERED), "DISCOVERED → LIVE");
        checker.assertInvariants(view.state());
        assertFalse(engines.get(0).getStreamNames().contains("lv_hw"), "a discovered source is projection-only: "
                + engines.get(0).getStreamNames());
        assertFalse(view.bridged(SRC));

        String cs = status(consumer);
        assertTrue(cs.contains("\"engineStream\":null"), cs);
        assertTrue(cs.contains("\"limits\":{\"maxAdvertBytes\":16384,\"advertsPerPeerPerMinute\":12,"
                + "\"maxTrackedPeers\":256,\"leaseMs\":300000}"), cs);
        assertTrue(cs.contains("\"discovery\":{\"community\":\"default\",\"advertsSeen\":"), cs);
        assertTrue(cs.contains("\"peersTracked\":1,\"expired\":0,\"replayDropped\":"), cs);
        assertTrue(cs.contains("\"keyFile\":{\"configured\":false,\"loaded\":false}"), cs);
        assertTrue(cs.contains("\"cqels/p2p/lv/adverts/default\""), cs);
        assertFalse(cs.contains("\"discovery\",") || cs.contains("\"identity persistence"), "limitations updated: " + cs);
        String ps = status(provider);
        assertTrue(ps.contains("\"subscribers\":1"), ps);
    }

    @Test
    void c9AProviderRestartedWithItsKeyKeepsItsPeerIdAndResyncsANewGeneration() throws Exception {
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        Path key = dir.resolve("keys/node.key");
        P2pPlugin consumer = consumer();
        LiveView view = consumer.service().subscriber().view();

        P2pPlugin first = provider(consumer, Map.of(P2pConfig.ENV_KEY_FILE, key.toString()));
        assertTrue(Files.exists(key));
        if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
            assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(key)));
        }
        assertTrue(status(first).contains("\"keyFile\":{\"configured\":true,\"loaded\":false}"), status(first));
        String peerId = first.service().peerId();
        Recorded g1 = new Recorded(first.service().exporter().exports().get(0), checker);
        g1.insert("urn:obs:1", 1_000, LiveViewDiscoveryConformanceTest.obs("urn:obs:1", 1));
        g1.insert("urn:obs:2", 2_000, LiveViewDiscoveryConformanceTest.obs("urn:obs:2", 2));
        LiveViewDiscoveryConformanceTest.await(() -> caughtUp(view, g1.handle()), () -> "LIVE on the first generation");
        first.close();
        assertEquals("{\"stopped\":true}", status(first), "status after close");

        P2pPlugin second = provider(consumer, Map.of(P2pConfig.ENV_KEY_FILE, key.toString()));
        assertEquals(peerId, second.service().peerId(), "the persisted key keeps the PeerID");
        assertTrue(status(second).contains("\"keyFile\":{\"configured\":true,\"loaded\":true}"), status(second));
        Recorded g2 = new Recorded(second.service().exporter().exports().get(0), checker);
        assertNotEquals(g1.handle().gen(), g2.handle().gen(), "no retained history: a new generation");
        g2.insert("urn:obs:3", 3_000, LiveViewDiscoveryConformanceTest.obs("urn:obs:3", 3));
        LiveViewDiscoveryConformanceTest.await(() -> caughtUp(view, g2.handle()),
                () -> "fresh snapshot of the new generation: " + view.state().sources().get(SRC));
        assertTrue(view.state().sources().get(SRC).counters().getOrDefault("resyncs", 0L) >= 1,
                view.state().sources().get(SRC).toString());
        checker.assertInvariants(view.state());   // only the new generation's records remain
    }

    @Test
    void aConfiguredSubscriptionIsRegisteredBeforeDiscoveryCanTakeItsSourceUp() throws Exception {
        ReferenceChecker checker = new ReferenceChecker(0, 0);
        P2pPlugin provider = plugin("lv-provider-first", Map.of(
                P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream() + "|" + PROFILE));
        String address = provider.service().dialableAddress();
        // a static peer that accepts TCP and never speaks holds the dial loop for its full bound, so a repair
        // answer from the first static peer (the provider) lands while start() is still dialing
        try (ServerSocket silent = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            P2pPlugin consumer = plugin("lv-consumer-configured", Map.of(P2pConfig.ENV_LV_INTEREST, PROFILE,
                    P2pConfig.ENV_LV_ENGINE_BRIDGE, "true",
                    P2pConfig.ENV_LV_SUBSCRIBE, address + "|" + SRC.source() + "|" + SRC.stream(),
                    P2pConfig.ENV_PEERS, address + ",/ip4/127.0.0.1/tcp/" + silent.getLocalPort() + "/p2p/"
                            + PeerId.random().toBase58()));
            LiveView view = consumer.service().subscriber().view();
            Recorded h = new Recorded(provider.service().exporter().exports().get(0), checker);
            h.insert("urn:obs:1", 1_000, LiveViewDiscoveryConformanceTest.obs("urn:obs:1", 1));
            LiveViewDiscoveryConformanceTest.await(() -> caughtUp(view, h.handle()),
                    () -> "configured subscription LIVE: " + view.state().sources().get(SRC));
            assertTrue(view.bridged(SRC), "the configured source stays bridged: " + view.state().sources().get(SRC));
            assertNull(view.state().sources().get(SRC).counters().get(LiveView.DISCOVERED),
                    "discovery left the configured source alone");
            assertEquals(Map.of(SRC, address), consumer.service().subscriber().targets());
            String cs = status(consumer);
            assertTrue(cs.matches("(?s).*\"repairs\":[1-9].*"), "the provider's connection is still repaired: " + cs);
        }
    }

    @Test
    void aKeyFileThatIsNotAKeyFailsInitializeAndDisabledNeverTouchesIt() throws Exception {
        Path bad = dir.resolve("bad.key");
        Files.writeString(bad, "not a key");
        CQELSEngine e = CQELSEngine.builder().id("lv-badkey").withMemoryStore().build();
        e.start();
        engines.add(e);
        P2pPlugin p = new P2pPlugin(Map.of(P2pConfig.ENV_ENABLED, "true", P2pConfig.ENV_KEY_FILE, bad.toString())::get);
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class, () -> p.initialize(e, Map.of()));
        assertTrue(ex.getMessage().contains(P2pConfig.ENV_KEY_FILE), ex.getMessage());
        assertNull(p.service());

        Path absent = dir.resolve("absent.key");
        P2pPlugin off = new P2pPlugin(Map.of(P2pConfig.ENV_KEY_FILE, absent.toString(),
                P2pConfig.ENV_LV_COMMUNITY, "bad community!", P2pConfig.ENV_LV_INTEREST, "x")::get);
        off.initialize(e, Map.of());
        List<PluginTool> tools = new ArrayList<>();
        off.registerTools(tools::add);
        assertNull(off.service());
        assertTrue(tools.isEmpty());
        assertFalse(Files.exists(absent), "disabled: no key file written");
        off.close();

        P2pPlugin community = new P2pPlugin(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LV_COMMUNITY, "bad community!")::get);
        assertThrows(IllegalArgumentException.class, () -> community.initialize(e, Map.of()));
    }
}
