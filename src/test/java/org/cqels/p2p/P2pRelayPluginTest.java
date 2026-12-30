package org.cqels.p2p;

import io.libp2p.core.PeerId;
import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;
import org.cqels.engine.QueryResultListener;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.p2p.relay.RelayHub;
import org.cqels.plugin.spi.PluginTool;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Live view between two nodes that reach each other only through a {@code CQELS_P2P_RELAY_HUB} node: each
 * reserves with {@code CQELS_P2P_RELAY_VIA}, advertises its relay address, and the subscription — configured or
 * discovered — runs over the hub, carrying far more than the 2 KiB stock circuit relay v2 allows.
 */
@Timeout(120)
class P2pRelayPluginTest {

    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final String PROFILE = "urn:cqels:p2p:lv:profile:hw";
    private static final SourceRef SRC = new SourceRef("urn:example:source:yard-A", "urn:example:source:yard-A/hw");
    private static final int RECORDS = 300;   // ~100 bytes each on the wire: well past 2 KiB

    private final List<CQELSEngine> engines = new ArrayList<>();
    private final List<P2pPlugin> plugins = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int i = plugins.size() - 1; i >= 0; i--) {
            plugins.get(i).close();
        }
        engines.forEach(CQELSEngine::close);
    }

    private P2pPlugin plugin(String id, Map<String, String> extra) throws Exception {
        CQELSEngine e = CQELSEngine.builder().id(id).withMemoryStore().build();
        e.start();
        engines.add(e);
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0"));
        env.putAll(extra);
        P2pPlugin p = new P2pPlugin(env::get);
        p.initialize(e, Map.of());
        plugins.add(p);
        return p;
    }

    /** The engine {@link #plugin} built for {@code p}: both lists grow together. */
    private CQELSEngine engineOf(P2pPlugin p) {
        return engines.get(plugins.indexOf(p));
    }

    private static String status(P2pPlugin p) throws Exception {
        List<PluginTool> tools = new ArrayList<>();
        p.registerTools(tools::add);
        return tools.get(0).handler().handle(Map.of()).text();
    }

    private static List<Statement> obs(String obs, int value) {
        IRI o = VF.createIRI(obs);
        return List.of(VF.createStatement(o, VF.createIRI("urn:p:result"), VF.createLiteral(value), VF.createIRI("urn:g")));
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    private static boolean caughtUp(LiveView view, LiveViewExporter.ExportHandle h) {
        LiveView.SourceState s = view.state().sources().get(SRC);
        return s != null && s.connection() == LiveView.Connection.LIVE && s.cursor() != null
                && s.cursor().gen().equals(h.gen()) && s.cursor().rev() == h.rev();
    }

    private static void feed(LiveViewExporter.ExportHandle h, int from, int to) {
        for (int i = from; i < to; i++) {
            h.insert("urn:obs:" + i, 1_000L + i, obs("urn:obs:" + i, i));
        }
    }

    @Test
    void configuredSubscriptionRunsThroughTheHub() throws Exception {
        P2pPlugin hub = plugin("relay-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true"));
        String via = hub.service().dialableAddress();
        P2pPlugin provider = plugin("relay-provider", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream()));
        String providerAddr = provider.service().dialableAddress();
        assertEquals(via + "/p2p-circuit/p2p/" + provider.service().peerId(), providerAddr);
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        feed(h, 0, RECORDS);

        P2pPlugin consumer = plugin("relay-consumer", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_SUBSCRIBE, providerAddr + "|" + SRC.source() + "|" + SRC.stream()));
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "snapshot through the hub");
        feed(h, RECORDS, 2 * RECORDS);
        await(() -> caughtUp(view, h), "live records through the hub");
        assertEquals(2 * RECORDS, view.state().records().size());

        String hs = status(hub);
        assertTrue(hs.contains("\"relay\":{\"hub\":true,\"hubReservations\":2,\"hubCircuits\":1,\"via\":0}"), hs);
        String cs = status(consumer);
        assertTrue(cs.contains("\"relay\":{\"hub\":false,\"hubReservations\":0,\"hubCircuits\":0,\"via\":1}"), cs);
        // live-view traffic stays below the mark: nothing closed for buffering; the figures sit beside "relay"
        assertTrue(hs.matches("(?s).*\"via\":0},\"relayBuffer\":\\{\"bytes\":\\d+,\"peakBytes\":\\d+,"
                + "\"circuitsClosed\":0,\"connectionsClosed\":0}.*"), hs);
        assertTrue(cs.contains("\"via\":1},\"relayBuffer\":{\"bytes\":0,\"peakBytes\":0,\"circuitsClosed\":0,"
                + "\"connectionsClosed\":0}"), cs);
        assertTrue(cs.contains(via + "/p2p-circuit/p2p/" + consumer.service().peerId()), cs);
    }

    @Test
    void theStatusShowsTheCreditWindowInEffectAndEachNodesOwnLimits() throws Exception {
        P2pPlugin hub = plugin("relay-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true"));
        String via = hub.service().dialableAddress();
        P2pPlugin provider = plugin("relay-provider", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream(), "CQELS_P2P_LV_CREDIT_WINDOW", "64"));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        feed(h, 0, RECORDS);
        P2pPlugin consumer = plugin("relay-consumer", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_SUBSCRIBE, provider.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream()));
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "LIVE through the hub");

        String cs = status(consumer);
        assertTrue(cs.contains("\"creditWindow\":64,\"counters\":"),
                "the subscription shows the window in effect, the smaller end's: " + cs);
        assertTrue(cs.contains(
                "\"limits\":{\"creditWindow\":256,\"sendQueueFrames\":10000,\"sendQueueBytes\":16777216}"),
                "the subscriber's own configured limits: " + cs);
        String ps = status(provider);
        assertTrue(ps.contains(
                "\"limits\":{\"creditWindow\":64,\"sendQueueFrames\":10000,\"sendQueueBytes\":16777216}"),
                "the provider's own configured limits: " + ps);
    }

    /** The provider's engine stream that feeds the export. */
    private static final String FED = "yardObs";

    /**
     * Registers {@code SELECT ?o ?v} over {@code stream} per element ([NOW]) as query {@code sel_<stream>} and
     * collects its rows. Unregister it before the plugin stops if {@code stream} is an engine-bridge stream: stop
     * removes that stream, which a registered query pins.
     */
    static List<String> selectEvery(CQELSEngine engine, String stream) {
        List<String> rows = new CopyOnWriteArrayList<>();
        engine.registerCqelsQuery("REGISTER QUERY sel_" + stream + " AS SELECT ?o ?v FROM STREAM " + stream + " [NOW] WHERE { STREAM " + stream
                + " { ?o <urn:p:result> ?v . } }", new QueryResultListener<>() {
                    @Override public void onResult(Map<String, Object> r) { rows.add(r.get("o") + "=" + r.get("v")); }
                    @Override public void onError(Throwable t) { rows.add("error: " + t); }
                    @Override public void onComplete() { }
                });
        return rows;
    }

    @Test
    void aFedExportReachesTheConsumersBridgeStreamThroughTheHubWithTheProvidersEventTimes() throws Exception {
        P2pPlugin hub = plugin("relay-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true"));
        String via = hub.service().dialableAddress();
        P2pPlugin provider = plugin("relay-provider", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream() + "|" + PROFILE + "|stream:" + FED));
        CQELSEngine providerEngine = engineOf(provider);
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        assertTrue(providerEngine.getStreamNames().contains(FED), "the feed declares its stream at attach");

        P2pPlugin consumer = plugin("relay-consumer", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_ENGINE_BRIDGE, "true",
                P2pConfig.ENV_LV_SUBSCRIBE, provider.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream()));
        CQELSEngine consumerEngine = engineOf(consumer);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "the (empty) snapshot through the hub");

        String bridge = LiveView.engineStreamName(SRC.stream());
        List<Long> bridgedTimes = new CopyOnWriteArrayList<>();
        consumerEngine.getStream(bridge).subscribe(el -> bridgedTimes.add(el.getTimestamp()));
        List<String> onProvider = selectEvery(providerEngine, FED);
        List<String> onConsumer = selectEvery(consumerEngine, bridge);

        DataStream source = providerEngine.getStream(FED);
        List<Long> pushedTimes = new ArrayList<>();
        for (int i = 0; i < RECORDS; i++) {
            long t = 5_000L + 7L * i;   // the provider's own event times, never re-stamped on the way
            Statement st = VF.createStatement(VF.createIRI("urn:obs:" + i), VF.createIRI("urn:p:result"),
                    VF.createLiteral(i));
            if (i % 2 == 0) {
                source.push(List.of(st), t);   // a GraphStreamElement
            } else {
                source.push(st, t);            // an RDFStreamElement
            }
            pushedTimes.add(t);
        }
        await(() -> bridgedTimes.size() == RECORDS, "every pushed element in the consumer's " + bridge);
        assertEquals(pushedTimes, bridgedTimes, "the provider's event times, in push order");
        await(() -> onProvider.size() == RECORDS && onConsumer.size() == RECORDS, "both queries answered");
        assertEquals(new ArrayList<>(onProvider), new ArrayList<>(onConsumer),
                "the same query over lv_ on the consumer answers as over the source stream, in the same order");
        assertEquals(RECORDS, h.records());
        String ps = status(provider);
        assertTrue(ps.contains("\"feed\":{\"stream\":\"" + FED + "\",\"state\":\"attached\",\"fed\":" + RECORDS
                + ",\"dropped\":0,\"rejected\":0,\"withdrawn\":0}"), ps);
        String hs = status(hub);
        assertTrue(hs.contains("\"relay\":{\"hub\":true,\"hubReservations\":2,\"hubCircuits\":1,\"via\":0}"), hs);
        assertTrue(consumerEngine.unregisterQuery("sel_" + bridge), "so that stop can remove " + bridge);
    }

    @Test
    void discoveredProviderIsSubscribedThroughTheHub() throws Exception {
        P2pPlugin hub = plugin("relay-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true"));
        String via = hub.service().dialableAddress();
        P2pPlugin consumer = plugin("relay-consumer", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_INTEREST, PROFILE));
        // Gossip is the consumer's only path to the advert: its repair-on-connect asks the hub, which holds none.
        // The hub can accept the provider's first advert before its mesh with the consumer has formed and never
        // forward it, so the provider renews every 5 s here, not at the default 150 s (half the 300 s lease).
        P2pPlugin provider = plugin("relay-provider", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream() + "|" + PROFILE,
                "CQELS_P2P_LV_LEASE_MS", "10000"));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        feed(h, 0, RECORDS);

        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "the advert (gossiped via the hub) to lead to a relayed subscription");
        assertEquals(RECORDS, view.state().records().size());
        assertTrue(status(hub).contains("\"hubCircuits\":1"), status(hub));
    }

    @Test
    void consumerJoiningAfterTheAdvertSolicitsItThroughTheHub() throws Exception {
        P2pPlugin hub = plugin("relay-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true"));
        String via = hub.service().dialableAddress();
        P2pPlugin provider = plugin("relay-provider", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream() + "|" + PROFILE));
        // the provider's advert is gossiped before the consumer exists; its next renewal is 150 s away (lease 300 s)
        await(() -> statusOf(hub).contains("\"advertsSeen\":1"), "the hub to see the provider's advert");
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        feed(h, 0, 3);

        long joined = System.nanoTime();
        P2pPlugin consumer = plugin("relay-consumer", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_LV_INTEREST, PROFILE));
        LiveView view = consumer.service().subscriber().view();
        // the consumer's repair asks only the hub, which exports nothing; its solicit makes the provider re-advertise
        await(() -> caughtUp(view, h), "the solicited advert to lead to a relayed subscription");
        assertTrue(System.nanoTime() - joined < TimeUnit.SECONDS.toNanos(30), "well before the provider's renewal");
        assertTrue(statusOf(consumer).contains("\"solicitsSent\""), statusOf(consumer));
        assertTrue(statusOf(provider).contains("\"solicitsAnswered\""), statusOf(provider));
    }

    @Test
    void staticPeerRelayAddressDialsTheTargetNotTheHub() throws Exception {
        P2pPlugin hub = plugin("relay-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true"));
        String via = hub.service().dialableAddress();
        P2pPlugin target = plugin("relay-target", Map.of(P2pConfig.ENV_RELAY_VIA, via));
        // the relay address names the hub first: dialing that first PeerID would just reuse the hub connection
        P2pPlugin dialer = plugin("relay-dialer", Map.of(P2pConfig.ENV_PEERS, target.service().dialableAddress()));

        String ds = status(dialer);
        assertTrue(ds.contains("\"connectedPeers\":2"), "the hub and the target: " + ds);
        String hs = status(hub);
        assertTrue(hs.contains("\"hubCircuits\":1"), hs);
    }

    @Test
    void hubWithAnAllowlistShutsOutEveryOtherPeer(@TempDir Path dir) throws Exception {
        Path providerKey = dir.resolve("provider.key");
        Path consumerKey = dir.resolve("consumer.key");
        String allow = PeerId.fromPubKey(P2pKeys.loadOrCreate(providerKey).key().publicKey()).toBase58() + ","
                + PeerId.fromPubKey(P2pKeys.loadOrCreate(consumerKey).key().publicKey()).toBase58();
        P2pPlugin hub = plugin("relay-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true", P2pConfig.ENV_RELAY_ALLOW, allow));
        String via = hub.service().dialableAddress();
        P2pPlugin provider = plugin("relay-provider", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_KEY_FILE, providerKey.toString(),
                P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream()));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        feed(h, 0, RECORDS);
        P2pPlugin consumer = plugin("relay-consumer", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_KEY_FILE, consumerKey.toString(),
                P2pConfig.ENV_LV_SUBSCRIBE, provider.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream()));
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "the allowed nodes' subscription through the hub");

        // a peer outside the allowlist: its static dial to the hub is closed after the handshake
        P2pPlugin stranger = plugin("relay-stranger", Map.of(P2pConfig.ENV_PEERS, via));
        assertTrue(status(stranger).contains("\"connectedPeers\":0"), status(stranger));
        String hs = status(hub);
        assertTrue(hs.contains("\"connectedPeers\":2"), hs);
        assertTrue(hs.contains("\"hubReservations\":2"), hs);
    }

    private static final String OTHER = PeerId.random().toBase58();
    private static final String THIRD = PeerId.random().toBase58();

    @Test
    void sameProviderDirectlyAndThroughAHubIsOneSubscription() throws Exception {
        String direct = "/ip4/127.0.0.1/tcp/1/p2p/" + OTHER;
        String relayed = "/ip4/127.0.0.1/tcp/2/p2p/12D3KooWGzBjV7KUSd2d3NpgD3dwPWmDsAizxpLJxKgxo4xXNdSU/p2p-circuit/p2p/"
                + OTHER;
        P2pPlugin p = plugin("relay-same", Map.of(P2pConfig.ENV_LV_SUBSCRIBE,
                direct + "|urn:src:a|urn:src:a/hw," + relayed + "|urn:src:a|urn:src:a/hw"));
        assertEquals(Map.of(new SourceRef("urn:src:a", "urn:src:a/hw"), direct),
                p.service().subscriber().targets(), "the first address of the one provider wins");
    }

    @Test
    void aHubNamedTwiceIsReservedOnceAndNothingIsAdvertisedWithoutAReservation() throws Exception {
        // the hub is unreachable (port 1), so no reservation is ever held
        String hub = "/ip4/127.0.0.1/tcp/1/p2p/" + PeerId.random().toBase58();
        String exports = SRC.source() + "|" + SRC.stream() + "|" + PROFILE;
        P2pPlugin nated = plugin("relay-dup-via", Map.of(
                // a dual-stack hub: the first address wins, as for a provider named twice in LV_SUBSCRIBE
                P2pConfig.ENV_RELAY_VIA, hub + "," + hub.replace("127.0.0.1", "127.0.0.2"),
                // ignored without RELAY_HUB, with a WARN: not parsed, so a malformed entry does not fail start
                P2pConfig.ENV_RELAY_ALLOW, "not-a-peer-id",
                P2pConfig.ENV_LV_EXPORTS, exports));
        assertTrue(status(nated).contains("\"via\":1"), status(nated));
        // control: a node without RELAY_VIA mints its advert and, with no mesh peer, fails to publish it
        P2pPlugin direct = plugin("relay-direct", Map.of(P2pConfig.ENV_LV_EXPORTS, exports));
        await(() -> statusOf(direct).contains("\"publishFailed\""), "the direct node tries to advertise");
        Thread.sleep(1_500);   // past the NAT'd node's retry tick too
        assertTrue(!status(nated).contains("\"publishFailed\"") && !status(nated).contains("\"published\""),
                "no reservation, so no dialable address to advertise: " + status(nated));
    }

    private static String statusOf(P2pPlugin p) {
        try {
            return status(p);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    @Test
    void theHubsHighWaterMarkIsReadWithTheConfiguration() {
        Map<String, String> on = Map.of(P2pConfig.ENV_ENABLED, "true", P2pConfig.ENV_RELAY_HUB, "true");
        assertEquals(RelayHub.DEFAULT_HIGH_WATER, P2pConfig.fromEnv(on::get).relayBufferBytes());
        BiFunction<String, Map<String, String>, Long> mark = (v, base) -> {
            Map<String, String> env = new HashMap<>(base);
            env.put(P2pConfig.ENV_RELAY_BUFFER_BYTES, v);
            return P2pConfig.fromEnv(env::get).relayBufferBytes();
        };
        assertEquals(RelayHub.DEFAULT_HIGH_WATER, mark.apply(" ", on));
        assertEquals(4L * 1024 * 1024, mark.apply(" 4194304 ", on));
        assertEquals(RelayHub.MIN_HIGH_WATER, mark.apply("65536", on), "the smallest mark accepted");
        for (String bad : List.of("0", "-1", "1", "65535", "1MiB", String.valueOf(Long.MAX_VALUE))) {
            assertThrows(IllegalArgumentException.class, () -> mark.apply(bad, on), bad);
        }
        // a disabled plugin reads nothing, as for the other CQELS_P2P_* bounds (a hub, so only that guard applies)
        assertEquals(RelayHub.DEFAULT_HIGH_WATER, mark.apply("1MiB", Map.of(P2pConfig.ENV_RELAY_HUB, "true")));
    }

    @Test
    void theRelaySocketBufferIsReadOnTheHubAndOnNodes() {
        // read on every node, hub or not; 0 leaves the kernel's default
        BiFunction<String, Boolean, Integer> size = (v, hub) -> {
            Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                    P2pConfig.ENV_RELAY_HUB, hub.toString()));
            if (v != null) {
                env.put(P2pConfig.ENV_RELAY_SOCKET_BUFFER_BYTES, v);
            }
            return P2pConfig.fromEnv(env::get).relaySocketBufferBytes();
        };
        for (boolean hub : List.of(true, false)) {
            assertEquals(RelayHub.DEFAULT_SOCKET_BUFFER_BYTES, size.apply(null, hub));
            assertEquals(RelayHub.DEFAULT_SOCKET_BUFFER_BYTES, size.apply(" ", hub));
            assertEquals(0, size.apply("0", hub), "off");
            assertEquals(1_048_576, size.apply(" 1048576 ", hub));
            assertEquals(Integer.MAX_VALUE, size.apply(String.valueOf(Integer.MAX_VALUE), hub));
            for (String bad : List.of("-1", "256KiB", "2147483648", String.valueOf(Long.MAX_VALUE))) {
                assertThrows(IllegalArgumentException.class, () -> size.apply(bad, hub), bad);
            }
        }
        // a disabled plugin reads nothing, as for the other CQELS_P2P_* settings
        assertEquals(RelayHub.DEFAULT_SOCKET_BUFFER_BYTES, P2pConfig.fromEnv(
                Map.of(P2pConfig.ENV_RELAY_SOCKET_BUFFER_BYTES, "-1")::get).relaySocketBufferBytes());
    }

    @Test
    void aNodeThatIsNotAHubIgnoresTheHighWaterMark() {
        // a hub-only setting, like CQELS_P2P_RELAY_ALLOW: ignored (with a warning) on a node that is not a hub
        Map<String, String> node = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_RELAY_BUFFER_BYTES, "65535"));
        assertEquals(RelayHub.DEFAULT_HIGH_WATER, P2pConfig.fromEnv(node::get).relayBufferBytes());
        node.put(P2pConfig.ENV_RELAY_BUFFER_BYTES, "1MiB");
        assertEquals(RelayHub.DEFAULT_HIGH_WATER, P2pConfig.fromEnv(node::get).relayBufferBytes());
        node.put(P2pConfig.ENV_RELAY_HUB, "false");
        assertEquals(RelayHub.DEFAULT_HIGH_WATER, P2pConfig.fromEnv(node::get).relayBufferBytes());
        // the same values on a hub still fail
        node.put(P2pConfig.ENV_RELAY_HUB, "true");
        assertThrows(IllegalArgumentException.class, () -> P2pConfig.fromEnv(node::get));
        node.put(P2pConfig.ENV_RELAY_BUFFER_BYTES, "65535");
        assertThrows(IllegalArgumentException.class, () -> P2pConfig.fromEnv(node::get));
    }

    @Test
    void badRelayEntriesFailInitializeTransactionally() {
        String peer = "/ip4/127.0.0.1/tcp/1/p2p/12D3KooWGzBjV7KUSd2d3NpgD3dwPWmDsAizxpLJxKgxo4xXNdSU";
        Map<Map<String, String>, String> cases = Map.of(
                Map.of(P2pConfig.ENV_RELAY_VIA, "/ip4/127.0.0.1/tcp/1"), "<hubMultiaddr>/p2p/<hubPeerId>",
                Map.of(P2pConfig.ENV_RELAY_VIA, peer + "/p2p-circuit"), "<hubMultiaddr>/p2p/<hubPeerId>",
                Map.of(P2pConfig.ENV_RELAY_HUB, "true", P2pConfig.ENV_RELAY_ALLOW, "not-a-peer-id"), "not a PeerID",
                // a relay address that names no target would dial the hub itself
                Map.of(P2pConfig.ENV_LV_SUBSCRIBE, peer + "/p2p-circuit|urn:src:a|urn:src:a/hw"), "after /p2p-circuit",
                // two providers behind one hub are two providers, not one at two addresses
                Map.of(P2pConfig.ENV_LV_SUBSCRIBE, peer + "/p2p-circuit/p2p/" + OTHER + "|urn:src:a|urn:src:a/hw,"
                        + peer + "/p2p-circuit/p2p/" + THIRD + "|urn:src:a|urn:src:a/hw"), "at two providers",
                // the hub's high-water mark is checked when the configuration is read, before anything starts
                Map.of(P2pConfig.ENV_RELAY_HUB, "true", P2pConfig.ENV_RELAY_BUFFER_BYTES, "65535"),
                "CQELS_P2P_RELAY_BUFFER_BYTES must be in 65536..",
                Map.of(P2pConfig.ENV_RELAY_HUB, "true", P2pConfig.ENV_RELAY_BUFFER_BYTES, "1MiB"),
                "CQELS_P2P_RELAY_BUFFER_BYTES is not an integer");
        CQELSEngine e = CQELSEngine.builder().id("relay-bad").withMemoryStore().build();
        e.start();
        engines.add(e);
        cases.forEach((bad, reason) -> {
            Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true"));
            env.putAll(bad);
            P2pPlugin p = new P2pPlugin(env::get);
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> p.initialize(e, Map.of()), bad.toString());
            assertTrue(ex.getMessage().contains(reason), ex.getMessage());
            assertNull(p.service(), "transactional: no service after a failed start " + bad);
        });
    }
}
