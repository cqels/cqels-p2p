package org.cqels.p2p;

import io.libp2p.core.PeerId;
import org.cqels.engine.CQELSEngine;
import org.cqels.p2p.query.QueryAnswers;
import org.cqels.p2p.query.QueryLimits;
import org.cqels.p2p.relay.RelayHub;
import org.cqels.plugin.spi.PluginContext;
import org.cqels.plugin.spi.PluginTool;
import org.cqels.plugin.spi.PluginToolResult;
import org.cqels.plugin.spi.StatementVisibility;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.cqels.p2p.query.QueryAnswers.A;
import static org.cqels.p2p.query.QueryAnswers.VF;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@code p2p_query} end to end: nodes that reach each other only through a {@code CQELS_P2P_RELAY_HUB} node, a
 * provider serving {@code /cqels/query/1.0} for one listed graph to one allowed PeerID, and askers that only ask.
 */
@Timeout(180)
class P2pPeerQueryPluginTest {

    private static final IRI B = VF.createIRI("urn:g:B");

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
        return plugin(id, extra, PluginContext.empty());
    }

    private P2pPlugin plugin(String id, Map<String, String> extra, PluginContext context) throws Exception {
        CQELSEngine e = CQELSEngine.builder().id(id).withMemoryStore().build();
        e.start();
        engines.add(e);
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0"));
        env.putAll(extra);
        P2pPlugin p = new P2pPlugin(env::get);
        p.initialize(e, Map.of(), context);
        plugins.add(p);
        return p;
    }

    private CQELSEngine engineOf(P2pPlugin p) {
        return engines.get(plugins.indexOf(p));
    }

    private static List<PluginTool> tools(P2pPlugin p) {
        List<PluginTool> tools = new ArrayList<>();
        p.registerTools(tools::add);
        return tools;
    }

    private static String status(P2pPlugin p) throws Exception {
        return tools(p).get(0).handler().handle(Map.of()).text();
    }

    /**
     * The status once no query is being evaluated, or the last one read after 10 s. The worker leaves the count a
     * moment after its last frame was sent, so the asker can hold its answer while the provider still counts it.
     */
    private static String statusWhenIdle(P2pPlugin p) throws Exception {
        String s = status(p);
        for (int i = 0; i < 200 && !s.contains("\"active\":0}"); i++) {
            Thread.sleep(50);
            s = status(p);
        }
        return s;
    }

    private static PluginToolResult ask(P2pPlugin p, String peer, String query, Map<String, Object> extra) throws Exception {
        PluginTool tool = tools(p).get(1);
        assertEquals("query", tool.name());
        Map<String, Object> args = new HashMap<>(extra);
        args.put("peer", peer);
        args.put("query", query);
        return tool.handler().handle(args);
    }

    private static final Pattern TRAILER = Pattern.compile("(?s)(.*)\\n# peer=(\\S+) kind=(\\S+) rows=(\\d+) bytes=(\\d+)");

    private static PeerId keyId(Path file) throws Exception {
        return PeerId.fromPubKey(P2pKeys.loadOrCreate(file).key().publicKey());
    }

    /** A hub, a provider behind it serving graph A to the asker's key, and the asker, which only asks. */
    private record Mesh(P2pPlugin hub, P2pPlugin provider, P2pPlugin asker, String via, String providerAddr) {
    }

    private Mesh mesh(Path dir, Map<String, String> providerEnv, PluginContext providerContext) throws Exception {
        P2pPlugin hub = plugin("q-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true"));
        String via = hub.service().dialableAddress();
        Path askerKey = dir.resolve("asker.key");
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_QUERY_SERVE, "true", P2pConfig.ENV_QUERY_ALLOW, keyId(askerKey).toBase58(),
                P2pConfig.ENV_QUERY_GRAPHS, A.stringValue()));
        env.putAll(providerEnv);
        P2pPlugin provider = plugin("q-provider", env, providerContext);
        String providerAddr = provider.service().dialableAddress();
        assertTrue(providerAddr.contains("/p2p-circuit/p2p/"), providerAddr);
        P2pPlugin asker = plugin("q-asker", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_KEY_FILE, askerKey.toString(),
                P2pConfig.ENV_QUERY_PEERS, "prov=" + providerAddr + ",hub=" + via));
        return new Mesh(hub, provider, asker, via, providerAddr);
    }

    private void load(P2pPlugin provider) {
        try (RepositoryConnection c = engineOf(provider).getRepository().getConnection()) {
            c.add(VF.createIRI("urn:A:s"), VF.createIRI("urn:p"), VF.createLiteral("inA"), A);
            c.add(VF.createIRI("urn:A:s"), VF.createIRI("urn:lang"), VF.createLiteral("chat", "fr"), A);
            c.add(VF.createIRI("urn:A:s"), VF.createIRI("urn:num"), VF.createLiteral("42", XSD.INTEGER), A);
            c.add(VF.createIRI("urn:A:s"), VF.createIRI("urn:blank"), VF.createBNode("x1"), A);
            c.add(VF.createBNode("x1"), VF.createIRI("urn:p"), VF.createLiteral("ünïcødé \"q\"\nline"), A);
            c.add(VF.createIRI("urn:B:s"), VF.createIRI("urn:p"), VF.createLiteral("inB"), B);
            c.add(VF.createIRI("urn:N:s"), VF.createIRI("urn:p"), VF.createLiteral("inNull"));
        }
    }

    private static final List<String> DIFFERENTIAL = List.of(
            "SELECT ?s ?p ?o { ?s ?p ?o }",
            "SELECT * { GRAPH ?g { ?s ?p ?o } }",
            "SELECT * FROM <urn:g:B> FROM NAMED <urn:g:B> { { ?s ?p ?o } UNION { GRAPH ?g { ?s ?p ?o } } }",
            "SELECT ?o (COUNT(*) AS ?n) { ?s ?p ?o } GROUP BY ?o",
            "ASK { ?s <urn:lang> \"chat\"@fr }",
            "ASK { GRAPH <urn:g:B> { ?s ?p ?o } }",
            "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }",
            "DESCRIBE <urn:A:s>",
            "DESCRIBE <urn:B:s>");

    @Test
    void anAskingOnlyNodeGetsThroughTheHubWhatTheProviderEvaluatesLocallyOverTheListedGraph(@TempDir Path dir)
            throws Exception {
        Mesh m = mesh(dir, Map.of(), PluginContext.empty());
        load(m.provider());
        for (String q : DIFFERENTIAL) {
            PluginToolResult r = ask(m.asker(), "prov", q, Map.of());
            assertFalse(r.isError(), q + ": " + r.text());
            Matcher t = TRAILER.matcher(r.text());
            assertTrue(t.matches(), r.text());
            assertEquals(m.provider().service().peerId(), t.group(2));
            byte[] body = t.group(1).getBytes(StandardCharsets.UTF_8);
            assertEquals(body.length, Long.parseLong(t.group(5)), q);
            assertEquals(QueryAnswers.rows(engineOf(m.provider()).getRepository(), q, List.of(A)),
                    Long.parseLong(t.group(4)), q);
            QueryAnswers.assertSameAnswer(QueryAnswers.direct(engineOf(m.provider()).getRepository(), q, List.of(A)),
                    QueryAnswers.parse(t.group(3), body, q.startsWith("ASK")), q);
            assertFalse(t.group(1).contains("inB") || t.group(1).contains("inNull"), q + ": " + t.group(1));
        }
        PluginToolResult service = ask(m.asker(), "prov", "SELECT * { SERVICE <http://127.0.0.1:9/x> { ?s ?p ?o } }",
                Map.of());
        assertTrue(service.isError() && service.text().contains("service-refused"), service.text());

        String ps = statusWhenIdle(m.provider());
        assertTrue(ps.contains("\"query\":{\"serving\":true,\"allowed\":1,\"graphs\":1,\"peers\":0,\"served\":"
                + DIFFERENTIAL.size() + ",\"refused\":{\"service-refused\":1},\"requestTimeouts\":0,\"active\":0}"), ps);
        String as = status(m.asker());
        assertTrue(as.contains("\"query\":{\"serving\":false,\"allowed\":0,\"graphs\":0,\"peers\":2,\"served\":0,"
                + "\"refused\":{},\"requestTimeouts\":0,\"active\":0}"), as);
        assertTrue(as.contains("\"connectionsClosed\":0},\"query\":{"), "a sibling of relayBuffer: " + as);
    }

    @Test
    void aPeerNotAllowedIsUnauthorisedBeforeItsTextIsParsed(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of(), PluginContext.empty());
        P2pPlugin stranger = plugin("q-stranger", Map.of(P2pConfig.ENV_RELAY_VIA, m.via(),
                P2pConfig.ENV_QUERY_PEERS, "prov=" + m.providerAddr()));
        PluginToolResult r = ask(stranger, "prov", "this is { not SPARQL", Map.of());
        assertTrue(r.isError() && r.text().contains("unauthorised"), r.text());
        // the same text from the allowed peer is parsed, and refused as invalid
        PluginToolResult allowed = ask(m.asker(), "prov", "this is { not SPARQL", Map.of());
        assertTrue(allowed.isError() && allowed.text().contains("invalid"), allowed.text());
        assertTrue(status(m.provider()).contains("\"refused\":{\"invalid\":1,\"unauthorised\":1}"),
                status(m.provider()));
    }

    @Test
    void aRawAddressOrAnUndeclaredNameIsRefusedBeforeAnythingIsDialled(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of(), PluginContext.empty());
        PluginToolResult raw = ask(m.asker(), m.providerAddr(), "ASK {}", Map.of());
        assertTrue(raw.isError() && raw.text().contains("is not one of CQELS_P2P_QUERY_PEERS"), raw.text());
        PluginToolResult bad = ask(m.asker(), "prov", "ASK {}", Map.of("maxBytes", 0));
        assertTrue(bad.isError() && bad.text().contains("maxBytes must be a positive integer"), bad.text());
        assertTrue(status(m.provider()).contains("\"served\":0,\"refused\":{}"), status(m.provider()));
    }

    @Test
    void aHugeTimeoutIsCappedNotOverflownIntoAnImmediateTimeout(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of(), PluginContext.empty());
        for (Object huge : new Object[]{Long.MAX_VALUE, 1e19}) {
            PluginToolResult r = ask(m.asker(), "prov", "ASK {}", Map.of("timeoutMs", huge));
            assertFalse(r.isError(), "timeoutMs " + huge + ": " + r.text());
            assertTrue(r.text().contains("kind=srj"), r.text());
        }
    }

    @Test
    void aNodeThatDoesNotServeRefusesTheProtocolAsUnsupported(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of(), PluginContext.empty());
        PluginToolResult hub = ask(m.asker(), "hub", "ASK {}", Map.of());
        assertTrue(hub.isError() && hub.text().contains("unsupported"), hub.text());
        // a node that only asks registers nothing either
        P2pPlugin other = plugin("q-other", Map.of(P2pConfig.ENV_RELAY_VIA, m.via(),
                P2pConfig.ENV_QUERY_PEERS, "asker=" + m.asker().service().dialableAddress()));
        PluginToolResult asker = ask(other, "asker", "ASK {}", Map.of());
        assertTrue(asker.isError() && asker.text().contains("unsupported"), asker.text());
    }

    @Test
    void theThirdConcurrentQueryFromOnePeerIsBusy(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of(), PluginContext.empty());
        QueryAnswers.loadSlow(engineOf(m.provider()).getRepository());
        CountDownLatch go = new CountDownLatch(1);
        List<CompletableFuture<PluginToolResult>> calls = new ArrayList<>();
        ExecutorService three = Executors.newFixedThreadPool(3);   // not the common pool, which may run fewer at once
        List<String> outcomes = new ArrayList<>();
        try {
            for (int i = 0; i < 3; i++) {
                calls.add(CompletableFuture.supplyAsync(() -> {
                    try {
                        go.await();
                        return ask(m.asker(), "prov", QueryAnswers.SLOW, Map.of("timeoutMs", 3_000));
                    } catch (Exception e) {
                        throw new IllegalStateException(e);
                    }
                }, three));
            }
            go.countDown();
            for (CompletableFuture<PluginToolResult> c : calls) {
                PluginToolResult r = c.get(60, TimeUnit.SECONDS);
                assertTrue(r.isError(), r.text());
                outcomes.add(r.text().contains("busy") ? "busy" : r.text().contains("timeout") ? "timeout" : r.text());
            }
        } finally {
            three.shutdownNow();
        }
        outcomes.sort(null);
        assertEquals(List.of("busy", "timeout", "timeout"), outcomes);
        String ps = status(m.provider());
        assertTrue(ps.contains("\"refused\":{\"busy\":1,\"timeout\":2}"), ps);
    }

    @Test
    void theThirdQueryInAMinuteFromOnePeerIsRefusedAsBusy(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of("CQELS_P2P_QUERY_PER_PEER_PER_MIN", "2"), PluginContext.empty());
        for (int i = 0; i < 2; i++) {
            PluginToolResult ok = ask(m.asker(), "prov", "ASK {}", Map.of());
            assertFalse(ok.isError(), ok.text());
        }
        PluginToolResult third = ask(m.asker(), "prov", "ASK {}", Map.of());
        assertTrue(third.isError() && third.text().contains("busy"), third.text());
        assertTrue(status(m.provider()).contains("\"refused\":{\"busy\":1}"), status(m.provider()));
    }

    @Test
    void aQueryTheWorkersRejectedDoesNotUseUpThePeersRate(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of("CQELS_P2P_QUERY_PER_PEER_PER_MIN", "2", "CQELS_P2P_QUERY_MAX_CONCURRENT", "1"),
                PluginContext.empty());
        QueryAnswers.loadSlow(engineOf(m.provider()).getRepository());
        CompletableFuture<PluginToolResult> slow = CompletableFuture.supplyAsync(() -> {
            try {
                return ask(m.asker(), "prov", QueryAnswers.SLOW, Map.of("timeoutMs", 3_000));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        for (int i = 0; i < 200 && !status(m.provider()).contains("\"active\":1"); i++) {
            Thread.sleep(50);   // until the slow query holds the only worker
        }
        assertTrue(status(m.provider()).contains("\"active\":1"), status(m.provider()));
        PluginToolResult rejected = ask(m.asker(), "prov", "ASK {}", Map.of());
        assertTrue(rejected.isError() && rejected.text().contains("busy"), rejected.text());
        assertTrue(slow.get(60, TimeUnit.SECONDS).isError());
        // the slot is released when the evaluation thread ends, a moment after its last frame
        PluginToolResult after = null;
        for (int i = 0; i < 20; i++) {
            after = ask(m.asker(), "prov", "ASK {}", Map.of());
            if (!after.isError()) {
                break;
            }
            Thread.sleep(250);
        }
        assertFalse(after.isError(), "the rejected query was charged to the rate: " + after.text());
    }

    @Test
    void anActivePolicyOnTheProviderIsRefusedAndAnUnreadableOneIsUnavailable(@TempDir Path dir) throws Exception {
        boolean[] throwing = {false};
        StatementVisibility seam = new StatementVisibility() {
            @Override
            public boolean enforcementActive() {
                if (throwing[0]) {
                    throw new IllegalStateException("policy graph unreadable");
                }
                return true;
            }

            @Override
            public Set<String> labelsOf(Statement statement) {
                return Set.of();
            }

            @Override
            public boolean visible(Set<String> labels, String role) {
                return false;
            }
        };
        Mesh m = mesh(dir, Map.of(), PluginContext.of(seam));
        PluginToolResult r = ask(m.asker(), "prov", "ASK {}", Map.of());
        assertTrue(r.isError() && r.text().contains("policy-active"), r.text());
        throwing[0] = true;
        PluginToolResult u = ask(m.asker(), "prov", "ASK {}", Map.of());
        assertTrue(u.isError() && u.text().contains("unavailable"), u.text());
    }

    @Test
    void theLocalPolicyFlagAloneRefusesWithoutTheSeam(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of(P2pConfig.ENV_LV_POLICY_ACTIVE, "true"), PluginContext.empty());
        PluginToolResult r = ask(m.asker(), "prov", "ASK {}", Map.of());
        assertTrue(r.isError() && r.text().contains("policy-active"), r.text());
    }

    @Test
    void aResponseNearTheCapCrossesTheHubWithinItsBufferBoundAndOnePastItIsRefused(@TempDir Path dir)
            throws Exception {
        Mesh m = mesh(dir, Map.of(), PluginContext.empty());
        String pad = "x".repeat(200);
        try (RepositoryConnection c = engineOf(m.provider()).getRepository().getConnection()) {
            c.begin();
            for (int i = 0; i < 32_000; i++) {
                c.add(VF.createIRI("urn:big:" + i), VF.createIRI("urn:p"), VF.createLiteral(pad + i), A);
            }
            c.commit();
        }
        String q = "CONSTRUCT WHERE { ?s ?p ?o }";
        long cap = 8L * 1024 * 1024;   // CQELS_P2P_QUERY_MAX_RESPONSE_BYTES's default
        PluginToolResult r = ask(m.asker(), "prov", q, Map.of("maxBytes", cap, "timeoutMs", 30_000));
        assertFalse(r.isError(), r.text().length() > 300 ? r.text().substring(0, 300) : r.text());
        Matcher t = TRAILER.matcher(r.text());
        assertTrue(t.matches());
        long bytes = Long.parseLong(t.group(5));
        assertTrue(bytes > 7L * 1024 * 1024 && bytes <= cap, "near the cap: " + bytes);
        assertEquals(32_000, Long.parseLong(t.group(4)));

        // what the hub buffers per receiver: its mark plus what one sender forwards from the read in progress
        // when paused (three Noise frames), one frame in hand-off, and 1 KiB (HubRelayTransportTest's SLACK)
        long frame = 2 + 65_535 + 64;
        long bound = RelayHub.DEFAULT_HIGH_WATER + 4 * frame + 1024;
        String hs = status(m.hub());
        Matcher peak = Pattern.compile("\"peakBytes\":(\\d+)").matcher(hs);
        assertTrue(peak.find(), hs);
        assertTrue(Long.parseLong(peak.group(1)) <= bound, "hub peak " + peak.group(1) + " within " + bound);
        assertTrue(hs.contains("\"circuitsClosed\":0,\"connectionsClosed\":0}"), hs);

        PluginToolResult over = ask(m.asker(), "prov", q, Map.of("maxBytes", bytes - 1, "timeoutMs", 30_000));
        assertTrue(over.isError() && over.text().contains("too-large"), over.text().length() > 300
                ? over.text().substring(0, 300) : over.text());
    }

    @Test
    void badQueryEntriesFailInitializeTransactionally() {
        String peer = "/ip4/127.0.0.1/tcp/1/p2p/12D3KooWGzBjV7KUSd2d3NpgD3dwPWmDsAizxpLJxKgxo4xXNdSU";
        String id = "12D3KooWGzBjV7KUSd2d3NpgD3dwPWmDsAizxpLJxKgxo4xXNdSU";
        Map<String, String> serve = Map.of(P2pConfig.ENV_QUERY_SERVE, "true", P2pConfig.ENV_QUERY_ALLOW, id);
        Map<Map<String, String>, String> cases = new HashMap<>();
        cases.put(Map.of(P2pConfig.ENV_QUERY_SERVE, "true", P2pConfig.ENV_QUERY_GRAPHS, "urn:g:A"), "non-empty");
        cases.put(serve, "non-empty");
        cases.put(with(serve, "cqels://memory/policy"), "never readable by a peer");
        cases.put(with(serve, "http://rdf4j.org/schema/rdf4j#nil"), "never readable by a peer");
        cases.put(with(serve, "http://www.openrdf.org/schema/sesame#nil"), "never readable by a peer");
        cases.put(with(serve, "relative/graph"), "not an absolute IRI");
        cases.put(Map.of(P2pConfig.ENV_QUERY_SERVE, "true", P2pConfig.ENV_QUERY_ALLOW, "not-a-peer-id",
                P2pConfig.ENV_QUERY_GRAPHS, "urn:g:A"), "not a PeerID");
        cases.put(Map.of(P2pConfig.ENV_QUERY_PEERS, "/bad=" + peer), "<name>=<multiaddr>");
        cases.put(Map.of(P2pConfig.ENV_QUERY_PEERS, peer), "<name>=<multiaddr>");
        cases.put(Map.of(P2pConfig.ENV_QUERY_PEERS, "p=/ip4/127.0.0.1/tcp/1"), "lacks /p2p/<PeerID>");
        cases.put(Map.of(P2pConfig.ENV_QUERY_PEERS, "p=" + peer + "/p2p-circuit"), "lacks /p2p/<PeerID>");
        cases.put(Map.of(P2pConfig.ENV_QUERY_PEERS, "p=" + peer + ",p=/ip4/127.0.0.1/tcp/2/p2p/" + id), "twice");
        cases.put(Map.of(P2pConfig.ENV_QUERY_SERVE, "true", P2pConfig.ENV_QUERY_ALLOW, id,
                P2pConfig.ENV_QUERY_GRAPHS, "urn:g:A", "CQELS_P2P_QUERY_MAX_CONCURRENT", "0"),
                "CQELS_P2P_QUERY_MAX_CONCURRENT must be in 1..");
        CQELSEngine e = CQELSEngine.builder().id("query-bad").withMemoryStore().build();
        e.start();
        engines.add(e);
        cases.forEach((bad, reason) -> {
            Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true"));
            env.putAll(bad);
            P2pPlugin p = new P2pPlugin(env::get);
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> p.initialize(e, Map.of()), bad.toString());
            assertTrue(ex.getMessage().contains(reason), bad + ": " + ex.getMessage());
            assertNull(p.service(), "transactional: no service after a failed start " + bad);
        });
    }

    @Test
    void theQueryBoundsAreReadOnlyOnANodeThatServes() {
        // a relay-only or asking-only node does not fail on a bound it never applies (as CQELS_P2P_RELAY_BUFFER_BYTES)
        Map<String, String> env = Map.of(P2pConfig.ENV_ENABLED, "true", "CQELS_P2P_QUERY_MAX_CONCURRENT", "0");
        assertEquals(QueryLimits.defaults(), P2pConfig.fromEnv(env::get).queryLimits());
    }

    private static Map<String, String> with(Map<String, String> serve, String graph) {
        Map<String, String> m = new HashMap<>(serve);
        m.put(P2pConfig.ENV_QUERY_GRAPHS, "urn:g:A," + graph);
        return m;
    }

    @Test
    void withoutDeclaredPeersNoQueryToolIsRegistered() throws Exception {
        P2pPlugin p = plugin("q-none", Map.of());
        assertEquals(List.of("status"), tools(p).stream().map(PluginTool::name).toList());
        assertTrue(status(p).contains("\"query\":{\"serving\":false,\"allowed\":0,\"graphs\":0,\"peers\":0,"),
                status(p));
    }
}
