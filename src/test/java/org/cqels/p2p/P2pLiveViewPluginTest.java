package org.cqels.p2p;

import io.libp2p.core.PeerId;
import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.plugin.spi.PluginContext;
import org.cqels.plugin.spi.PluginTool;
import org.cqels.plugin.spi.StatementVisibility;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.RepositoryException;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.repository.sail.SailRepositoryConnection;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The live-view path end to end through two real {@link P2pPlugin}s: disabled stays inert whatever the
 * live-view env says; a bad live-view entry fails {@code initialize} transactionally; provider plugin → consumer
 * plugin delivers records, bridges them to {@code lv_<localName>} and reports them in {@code p2p_status}; an
 * active policy refuses every subscription.
 */
@Timeout(120)
class P2pLiveViewPluginTest {

    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final SourceRef SRC = new SourceRef("urn:example:source:yard-A", "urn:example:source:yard-A/hw");

    private final List<CQELSEngine> engines = new ArrayList<>();
    private final List<P2pPlugin> plugins = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (P2pPlugin p : plugins) {
            p.close();
        }
        engines.forEach(CQELSEngine::close);
    }

    private CQELSEngine engine(String id) {
        CQELSEngine e = CQELSEngine.builder().id(id).withMemoryStore().build();
        e.start();
        engines.add(e);
        return e;
    }

    private P2pPlugin plugin(CQELSEngine engine, Map<String, String> extra) throws Exception {
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0"));
        env.putAll(extra);
        P2pPlugin p = new P2pPlugin(env::get);
        p.initialize(engine, Map.of());
        plugins.add(p);
        return p;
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
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }

    @Test
    void disabledIsInertWhateverTheLiveViewEnvSays() throws Exception {
        P2pPlugin p = new P2pPlugin(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:a/s",
                P2pConfig.ENV_LV_SUBSCRIBE, "garbage", "CQELS_P2P_LV_HEARTBEAT_MS", "-5")::get);
        p.initialize(engine("lv-off"), Map.of());
        List<PluginTool> tools = new ArrayList<>();
        p.registerTools(tools::add);
        assertNull(p.service());
        assertTrue(tools.isEmpty());
        p.close();
    }

    @Test
    void badLiveViewEntriesFailInitializeTransactionally() {
        CQELSEngine e = engine("lv-bad");
        String peer = "/ip4/127.0.0.1/tcp/1/p2p/12D3KooWGzBjV7KUSd2d3NpgD3dwPWmDsAizxpLJxKgxo4xXNdSU";
        Map<Map<String, String>, String> cases = Map.ofEntries(
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:only-one-part"), "<sourceIri>|<streamIri>"),
                Map.entry(Map.of(P2pConfig.ENV_LV_SUBSCRIBE, "/ip4/127.0.0.1/tcp/1|urn:s|urn:s/x"),
                        "lacks /p2p/<PeerID>"),
                Map.entry(Map.of(P2pConfig.ENV_LV_ENGINE_BRIDGE, "true", P2pConfig.ENV_LV_SUBSCRIBE,
                        peer + "|urn:a|urn:a/hw," + peer + "|urn:b|urn:b/hw"), "same engine stream lv_hw"),
                Map.entry(Map.of(P2pConfig.ENV_LV_SUBSCRIBE, peer + "|urn:a|urn:a/hw,/ip4/127.0.0.1/tcp/2/p2p/"
                        + PeerId.random().toBase58() + "|urn:a|urn:a/hw"), "names urn:a urn:a/hw at two providers"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:ä|urn:s/hw"), "cannot be framed"),
                Map.entry(Map.of(P2pConfig.ENV_LV_SUBSCRIBE, peer + "|urn:a|urn:" + "x".repeat(1100)),
                        "cannot be framed"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s/hw,urn:b|urn:s/hw"),
                        "exports stream urn:s/hw under two sources: urn:a and urn:b"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s/hw|urn:profile:x,urn:a|urn:s/hw|urn:profile:y"),
                        "exports stream urn:s/hw under two profiles: urn:profile:x and urn:profile:y"),
                Map.entry(Map.of("CQELS_P2P_LV_CREDIT_WINDOW", "0"), "CQELS_P2P_LV_CREDIT_WINDOW"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|myprofile"), "myprofile, not an absolute IRI"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "sensor1|urn:s"), "sensor1, not an absolute IRI"),
                // the optional feed fields
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|query:obs"),
                        "feed is not stream:<engineStreamName>: urn:a|urn:s|urn:profile:p|query:obs"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:"),
                        "feed names no engine stream: urn:a|urn:s|urn:profile:p|stream:"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:obs|soon"),
                        "retainMs is not a positive integer: urn:a|urn:s|urn:profile:p|stream:obs|soon"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:obs|0"),
                        "retainMs is not a positive integer"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:obs|"),
                        "<sourceIri>|<streamIri>"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:obs|5|6"),
                        "<sourceIri>|<streamIri>"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s1|urn:profile:p|stream:obs,"
                        + "urn:a|urn:s2|urn:profile:p|stream:obs"), "feeds urn:s1 and urn:s2 from one engine stream obs"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:x,"
                        + "urn:a|urn:s|urn:profile:p|stream:y"), "exports stream urn:s under two feeds: x and y"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:x,"
                        + "urn:a|urn:s|urn:profile:p"), "exports stream urn:s under two feeds: x and none"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:x|1000,"
                        + "urn:a|urn:s|urn:profile:p|stream:x|2000"), "exports stream urn:s under two feeds"),
                // the engine's own bound on a stream name (StreamNames), after trimming
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:" + "n".repeat(257)),
                        "A stream name is at most 256 UTF-8 bytes; this one is 257 bytes"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:  " + "n".repeat(257) + " "),
                        "A stream name is at most 256 UTF-8 bytes; this one is 257 bytes"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:" + "\u00e4".repeat(129)),
                        "A stream name is at most 256 UTF-8 bytes; this one is 258 bytes"),
                Map.entry(Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:s|urn:profile:p|stream:   "),
                        "feed names no engine stream"),
                Map.entry(Map.of(P2pConfig.ENV_LV_FEED_QUEUE, "0"), "CQELS_P2P_LV_FEED_QUEUE"),
                Map.entry(Map.of(P2pConfig.ENV_LV_FEED_QUEUE, "many"), "CQELS_P2P_LV_FEED_QUEUE"));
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

    @Test
    void anExactlyRepeatedEntryIsDeduplicatedInBothLists() throws Exception {
        String peer = "/ip4/127.0.0.1/tcp/1/p2p/12D3KooWGzBjV7KUSd2d3NpgD3dwPWmDsAizxpLJxKgxo4xXNdSU";
        P2pPlugin p = plugin(engine("lv-dedup"), Map.of(
                P2pConfig.ENV_LV_EXPORTS, "urn:a|urn:a/hw,urn:a|urn:a/hw,urn:c|urn:c/hw|urn:profile:p,"
                        + "urn:c|urn:c/hw|urn:profile:p",
                P2pConfig.ENV_LV_SUBSCRIBE, peer + "|urn:b|urn:b/hw," + peer + "|urn:b|urn:b/hw,"
                        + peer.replace("/tcp/1/", "/tcp/2/") + "|urn:b|urn:b/hw"));   // same peer elsewhere: first wins
        assertEquals(2, p.service().exporter().exports().size());
        assertEquals(Map.of(new SourceRef("urn:b", "urn:b/hw"), peer), p.service().subscriber().targets());
    }

    @Test
    void p2pStatusEscapesQuotesBackslashesAndControlCharactersInLiveViewNames() throws Exception {
        // a live-view IRI may hold a quote and a backslash; a control character cannot be framed, so it is
        // checked on the escaper itself
        assertTrue(status(plugin(engine("lv-escape"), Map.of(P2pConfig.ENV_LV_EXPORTS, "urn:a\"b\\c|urn:s/hw")))
                .contains("\"urn:a\\\"b\\\\c\""), "JSON-escaped source IRI");
        assertEquals("\"a\\u0001\"", P2pService.json("a\u0001"));
    }

    @Test
    void theEngineBridgeAdoptsAnExistingLvStreamSoARestartSucceedsAndStopLeavesIt() throws Exception {
        P2pPlugin provider = plugin(engine("lv-adopt-provider"), Map.of(P2pConfig.ENV_LV_EXPORTS,
                SRC.source() + "|" + SRC.stream()));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        Map<String, String> bridged = Map.of(P2pConfig.ENV_LV_ENGINE_BRIDGE, "true", P2pConfig.ENV_LV_SUBSCRIBE,
                provider.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream());
        CQELSEngine e = engine("lv-adopt");
        P2pPlugin first = plugin(e, bridged);
        assertTrue(e.getStreamNames().contains("lv_hw"), "created at start, before any record: queries can bind");
        first.close();
        assertFalse(e.getStreamNames().contains("lv_hw"), "removed at stop");

        DataStream journaled = e.getOrCreateStream("lv_hw");   // as a persistence-enabled engine re-creates it
        List<Long> pushed = new CopyOnWriteArrayList<>();
        journaled.subscribe(el -> pushed.add(el.getTimestamp()));
        P2pPlugin second = plugin(e, bridged);                       // starts: the lv_ stream is adopted
        h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1));
        await(() -> pushed.contains(1_000L), "the bridge pushes into the adopted stream");
        assertSame(journaled, e.getStream("lv_hw"));
        assertNull(second.service().subscriber().view().state().sources().get(SRC).counters()
                .get("engineBridgeDropped"));
        second.close();
        assertSame(journaled, e.getStream("lv_hw"), "an adopted stream (maybe a user's from before the lv_ "
                + "reservation) survives stop: only streams this run created are removed");
    }

    @Test
    void aFailingSubscriberCloseStillRemovesTheBridgeStreams() throws Exception {
        String peer = "/ip4/127.0.0.1/tcp/1/p2p/" + PeerId.random().toBase58();
        CQELSEngine e = engine("lv-bridge-stop");
        P2pPlugin p = plugin(e, Map.of(P2pConfig.ENV_LV_ENGINE_BRIDGE, "true",
                P2pConfig.ENV_LV_SUBSCRIBE, peer + "|" + SRC.source() + "|" + SRC.stream()));
        assertTrue(e.getStreamNames().contains("lv_hw"));
        p.service().subscriberCloseProbe = () -> {
            throw new IllegalStateException("subscriber close failed");
        };
        assertThrows(Exception.class, p::close);
        assertFalse(e.getStreamNames().contains("lv_hw"), "its own stage: removed although the close failed");
        p.service().subscriberCloseProbe = null;
        p.close();                                                   // retryable: the failed stage runs again
    }

    @Test
    void statusAfterAFailedDiscoveryCloseReportsStopped() throws Exception {
        P2pPlugin p = plugin(engine("lv-discovery-stop"), Map.of(P2pConfig.ENV_LV_EXPORTS,
                SRC.source() + "|" + SRC.stream()));
        p.service().discoveryCloseProbe = () -> {
            throw new IllegalStateException("discovery close failed");
        };
        assertThrows(Exception.class, p::close);
        assertNull(p.service().exporter(), "the exporter stage closed after the discovery stage failed");
        assertEquals("{\"stopped\":true}", p.service().statusJson(), "no NPE on the closed exporter");
        p.service().discoveryCloseProbe = null;
        p.close();
    }

    @Test
    void providerPluginToConsumerPluginEndToEnd() throws Exception {
        P2pPlugin provider = plugin(engine("lv-provider"), Map.of(P2pConfig.ENV_LV_EXPORTS,
                SRC.source() + "|" + SRC.stream()));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        h.insert("urn:obs:1", 1_000, obs("urn:obs:1", 1));
        h.insert("urn:obs:2", 2_000, obs("urn:obs:2", 2));

        CQELSEngine consumerEngine = engine("lv-consumer");
        P2pPlugin consumer = plugin(consumerEngine, Map.of(
                P2pConfig.ENV_LV_SUBSCRIBE, provider.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream(),
                P2pConfig.ENV_LV_ENGINE_BRIDGE, "true"));
        LiveView view = consumer.service().subscriber().view();
        h.replace("urn:obs:1", 1_500, obs("urn:obs:1", 10));
        await(() -> view.state().sources().get(SRC) != null && view.state().sources().get(SRC).cursor() != null
                && view.state().sources().get(SRC).cursor().rev() == h.rev(), "consumer caught up");
        assertEquals(2, view.state().records().size());
        assertTrue(consumerEngine.getStreamNames().contains("lv_hw"), consumerEngine.getStreamNames().toString());

        String cs = status(consumer);
        assertTrue(cs.contains("\"engineStream\":\"lv_hw\""), cs);
        assertTrue(cs.contains("\"connection\":\"LIVE\""), cs);
        assertTrue(cs.contains("\"records\":2"), cs);
        assertTrue(cs.contains("\"frontier\":2000"), "per-source frontier (max event time, lateness 0): " + cs);
        assertTrue(cs.contains("\"viewFrontier\":2000"), cs);
        for (String limitation : P2pService.LIMITATIONS) {
            assertTrue(cs.contains(P2pService.json(limitation)), "limitation listed: " + limitation);
        }
        String ps = status(provider);
        assertTrue(ps.contains("\"stream\":\"" + SRC.stream() + "\""), ps);
        assertTrue(ps.contains("\"rev\":3"), ps);
        assertTrue(ps.contains("\"subscribers\":1"), ps);
        assertTrue(ps.contains("\"subscriptions\":[]"), ps);
    }

    @Test
    void withTheHostSeamAnActivePolicyFiltersByPeerIdInsteadOfRefusing() throws Exception {
        Set<String> roles = ConcurrentHashMap.newKeySet();
        StatementVisibility seam = new StatementVisibility() {
            @Override
            public boolean enforcementActive() {
                return true;
            }

            @Override
            public Set<String> labelsOf(Statement statement) {
                return Set.of();
            }

            @Override
            public boolean visible(Set<String> labels, String role) {
                roles.add(role);
                return true;
            }
        };
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0", P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream()));
        P2pPlugin provider = new P2pPlugin(env::get);
        provider.initialize(engine("lv-seam"), Map.of(), PluginContext.of(seam));
        plugins.add(provider);
        provider.service().exporter().exports().get(0).insert("urn:obs:1", 1, obs("urn:obs:1", 1));

        P2pPlugin consumer = plugin(engine("lv-seam-consumer"), Map.of(P2pConfig.ENV_LV_SUBSCRIBE,
                provider.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream()));
        LiveView view = consumer.service().subscriber().view();
        await(() -> view.state().records().size() == 1, "the record delivered under an active policy");
        assertEquals(Set.of(consumer.service().peerId()), roles, "the subscriber's PeerID is the role");
        assertTrue(!status(provider).contains("rejected:unauthorised"), status(provider));
    }

    @Test
    void anActivePolicyRefusesEverySubscription() throws Exception {
        CQELSEngine providerEngine = engine("lv-policy");
        try (RepositoryConnection c = providerEngine.getRepository().getConnection()) {
            c.add(VF.createIRI("urn:role:x"), VF.createIRI(P2pPlugin.GOV_PERMITS), VF.createLiteral("label"),
                    VF.createIRI(P2pPlugin.POLICY_GRAPH));
        }
        P2pPlugin provider = plugin(providerEngine, Map.of(P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream()));
        provider.service().exporter().exports().get(0).insert("urn:obs:1", 1, obs("urn:obs:1", 1));
        P2pPlugin flagged = plugin(engine("lv-flag"), Map.of(P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream(),
                P2pConfig.ENV_LV_POLICY_ACTIVE, "true"));

        for (P2pPlugin p : List.of(provider, flagged)) {
            P2pPlugin consumer = plugin(engine("lv-refused-" + plugins.size()), Map.of(P2pConfig.ENV_LV_SUBSCRIBE,
                    p.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream()));
            LiveView view = consumer.service().subscriber().view();
            await(() -> view.state().sources().get(SRC) != null
                    && view.state().sources().get(SRC).coverage() == LiveView.Coverage.REVOKED, "REVOKED");
            // the session sets the two one after the other
            await(() -> view.state().sources().get(SRC).connection() == LiveView.Connection.CLOSED, "CLOSED");
            assertEquals(LiveView.Coverage.REVOKED, view.state().sources().get(SRC).coverage());
            assertTrue(view.state().records().isEmpty(), "nothing is exported under an active policy");
            assertTrue(status(p).contains("\"rejected:unauthorised\":1"), status(p));
            assertTrue(status(consumer).contains("\"creditWindow\":null,\"counters\":"),
                    "no ACCEPT, no granted window: " + status(consumer));
        }
    }

    @Test
    void anUnreadablePolicyGraphIsUnavailableNotUnauthorised() throws Exception {
        AtomicBoolean unreadable = new AtomicBoolean();
        SailRepository repository = new SailRepository(new MemoryStore()) {
            @Override
            public SailRepositoryConnection getConnection() {
                if (unreadable.get()) {
                    throw new RepositoryException("policy store unreadable");
                }
                return super.getConnection();
            }
        };
        repository.init();
        CQELSEngine providerEngine = CQELSEngine.builder().id("lv-unreadable").repository(repository).build();
        providerEngine.start();
        engines.add(providerEngine);
        P2pConfig config = P2pConfig.fromEnv(Map.of(P2pConfig.ENV_ENABLED, "true")::get);
        assertEquals(false, P2pPlugin.policyActive(config, providerEngine), "no grant");
        P2pPlugin provider = plugin(providerEngine, Map.of(P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream()));
        provider.service().exporter().exports().get(0).insert("urn:obs:1", 1, obs("urn:obs:1", 1));

        unreadable.set(true);                                        // every policy read now throws
        assertThrows(RuntimeException.class, () -> P2pPlugin.policyActive(config, providerEngine),
                "a failed read is not a verdict: it must not read as 'grant present'");
        P2pPlugin consumer = plugin(engine("lv-unreadable-consumer"), Map.of(P2pConfig.ENV_LV_SUBSCRIBE,
                provider.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream()));
        LiveView view = consumer.service().subscriber().view();
        await(() -> provider.service().exporter().counters().getOrDefault("rejected:unavailable", 0L) >= 1
                && view.state().sources().get(SRC) != null, "refused as unavailable");
        assertNull(provider.service().exporter().counters().get("rejected:unauthorised"));
        assertTrue(view.state().records().isEmpty(), "nothing is exported to that subscriber");
        assertTrue(view.state().sources().get(SRC).coverage() != LiveView.Coverage.REVOKED, "retryable, not REVOKED");
    }
}
