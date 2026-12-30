package org.cqels.p2p;

import io.libp2p.core.PeerId;
import org.cqels.engine.CQELSEngine;
import org.cqels.engine.federation.FederationContext;
import org.cqels.engine.federation.FederationPrincipal;
import org.cqels.engine.federation.FederationRefusedException;
import org.cqels.engine.federation.FederationScope;
import org.cqels.engine.federation.FederationSettings;
import org.cqels.engine.federation.ServiceInvocation;
import org.cqels.engine.federation.ServiceTransport;
import org.cqels.p2p.query.PeerServiceTransport;
import org.cqels.p2p.query.TransportAccess;
import org.cqels.plugin.spi.PluginTool;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryEvaluationException;
import org.eclipse.rdf4j.query.QueryResults;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * One-shot queries with a peer as an operator-named {@code SERVICE} target. The providers serve {@code /cqels/query/1.0}
 * behind a {@code CQELS_P2P_RELAY_HUB} node (the topology of {@code P2pPeerQueryPluginTest.mesh}, with a second
 * provider); the asker's engine is built with federation on and names {@code urn:cqels:peer:<name>} in its settings, and
 * its plugin registers the transport. The differential shapes of the engine's
 * own federation tests give, through the hub, what
 * stock RDF4J gives over a local copy of each remote's data.
 */
@Timeout(240)
class P2pPeerServiceTransportPluginTest {

    // the data of the engine's own federation tests, unchanged
    private static final String LOCAL_DATA = "<urn:s1> <urn:p> <urn:a> . <urn:s2> <urn:p> <urn:b> . "
            + "<urn:s3> <urn:p> <urn:a> . <urn:a> <urn:r> <urn:z1> .";
    private static final String REMOTE_DATA = "<urn:a> <urn:q> <urn:x1> . <urn:a> <urn:q> <urn:x2> . "
            + "<urn:b> <urn:q> <urn:x3> . <urn:c> <urn:q> <urn:x4> . "
            + "<urn:x1> <urn:t> <urn:a> . <urn:x3> <urn:t> <urn:z1> .";
    private static final String REMOTE_DATA_2 = "<urn:a> <urn:q> <urn:y1> . <urn:b> <urn:q> <urn:y2> .";
    private static final String P = "?s <urn:q> ?o";
    private static final String GRAPH = "urn:g:A";

    private static final String PROV = PeerServiceTransport.PREFIX + "prov";
    private static final String PROV2 = PeerServiceTransport.PREFIX + "prov2";
    private static final FederationPrincipal ALICE = FederationPrincipal.authenticated("alice-1537-p2p");

    private final List<CQELSEngine> engines = new ArrayList<>();
    private final List<P2pPlugin> plugins = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int i = plugins.size() - 1; i >= 0; i--) {
            plugins.get(i).close();
        }
        engines.forEach(CQELSEngine::close);
    }

    // ------------------------------------------------------------------ nodes

    private P2pPlugin plugin(String id, Map<String, String> extra, FederationSettings federation) throws Exception {
        CQELSEngine.Builder b = CQELSEngine.builder().id(id).withMemoryStore();
        if (federation != null) {
            b.federation(federation);
        }
        CQELSEngine e = b.build();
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

    private CQELSEngine engineOf(P2pPlugin p) {
        return engines.get(plugins.indexOf(p));
    }

    private static String status(P2pPlugin p) throws Exception {
        List<PluginTool> tools = new ArrayList<>();
        p.registerTools(tools::add);
        return tools.get(0).handler().handle(Map.of()).text();
    }

    private static PeerId keyId(Path file) throws Exception {
        return PeerId.fromPubKey(P2pKeys.loadOrCreate(file).key().publicKey());
    }

    private static FederationSettings naming(String... iris) {
        FederationSettings.Builder b = FederationSettings.builder().enable(ALICE);
        for (String iri : iris) {
            b.endpoint(FederationSettings.Endpoint.ofTransport(iri));
        }
        return b.build();
    }

    /** A hub; providers behind it, each serving {@code urn:g:A} (holding its data) to the asker's key; the asker. */
    private record Mesh(P2pPlugin hub, Map<String, P2pPlugin> providers, P2pPlugin asker) {
        P2pPlugin provider(String name) {
            return providers.get(name);
        }
    }

    /**
     * @param providers name -> {data, extra env entries as k=v;k=v (or "")}
     * @param extraPeers further {@code CQELS_P2P_QUERY_PEERS} entries of the asker, name -> address
     */
    private Mesh mesh(Path dir, Map<String, String[]> providers, Map<String, String> extraPeers,
            FederationSettings federation) throws Exception {
        P2pPlugin hub = plugin("st-hub", Map.of(P2pConfig.ENV_RELAY_HUB, "true"), null);
        String via = hub.service().dialableAddress();
        Path askerKey = dir.resolve("asker.key");
        Map<String, P2pPlugin> started = new TreeMap<>();
        List<String> peers = new ArrayList<>();
        for (Map.Entry<String, String[]> e : new TreeMap<>(providers).entrySet()) {
            Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_RELAY_VIA, via,
                    P2pConfig.ENV_QUERY_SERVE, "true", P2pConfig.ENV_QUERY_ALLOW, keyId(askerKey).toBase58(),
                    P2pConfig.ENV_QUERY_GRAPHS, GRAPH));
            for (String kv : e.getValue()[1].split(";")) {
                if (!kv.isEmpty()) {
                    env.put(kv.substring(0, kv.indexOf('=')), kv.substring(kv.indexOf('=') + 1));
                }
            }
            P2pPlugin p = plugin("st-" + e.getKey(), env, null);
            try (RepositoryConnection c = engineOf(p).getRepository().getConnection()) {
                c.prepareUpdate("INSERT DATA { GRAPH <" + GRAPH + "> { " + e.getValue()[0] + " } }").execute();
            }
            String addr = p.service().dialableAddress();
            assertTrue(addr.contains("/p2p-circuit/p2p/"), addr);
            started.put(e.getKey(), p);
            peers.add(e.getKey() + "=" + addr);
        }
        extraPeers.forEach((name, addr) -> peers.add(name + "=" + addr));
        P2pPlugin asker = plugin("st-asker", Map.of(P2pConfig.ENV_RELAY_VIA, via,
                P2pConfig.ENV_KEY_FILE, askerKey.toString(),
                P2pConfig.ENV_QUERY_PEERS, String.join(",", peers)), federation);
        insert(asker, LOCAL_DATA);
        return new Mesh(hub, started, asker);
    }

    private void insert(P2pPlugin p, String data) {
        try (RepositoryConnection c = engineOf(p).getRepository().getConnection()) {
            c.prepareUpdate("INSERT DATA { " + data + " }").execute();
        }
    }

    private List<BindingSet> select(P2pPlugin asker, String query) {
        CQELSEngine e = engineOf(asker);
        try (RepositoryConnection c = e.getRepository().getConnection();
             FederationScope s = e.federation().enter(FederationContext.of(ALICE, Instant.now().plusSeconds(30)))) {
            return QueryResults.asList(c.prepareTupleQuery(query).evaluate());
        }
    }

    /** Each row as a sorted map of its bindings, the rows sorted: a bag. */
    private static List<String> bag(List<BindingSet> rows) {
        List<String> out = new ArrayList<>();
        for (BindingSet row : rows) {
            Map<String, String> m = new TreeMap<>();
            row.forEach(b -> m.put(b.getName(), b.getValue().toString()));
            out.add(m.toString());
        }
        Collections.sort(out);
        return out;
    }

    /**
     * The reference: stock RDF4J over a {@code MemoryStore} holding the asker's local data and each
     * remote's data in the graph named by its endpoint IRI, the query's {@code SERVICE} replaced by {@code GRAPH}.
     */
    private static List<String> reference(String query, String extraLocal, Map<String, String> remotes) {
        SailRepository repo = new SailRepository(new MemoryStore());
        repo.init();
        try (RepositoryConnection c = repo.getConnection()) {
            c.prepareUpdate("INSERT DATA { " + LOCAL_DATA + " " + extraLocal + " }").execute();
            remotes.forEach((iri, data) -> c.prepareUpdate("INSERT DATA { GRAPH <" + iri + "> { " + data + " } }")
                    .execute());
            String local = query.replace("SERVICE SILENT ", "GRAPH ").replace("SERVICE ", "GRAPH ");
            return bag(QueryResults.asList(c.prepareTupleQuery(local).evaluate()));
        } finally {
            repo.shutDown();
        }
    }

    /** The first {@link QueryEvaluationException} in the cause chain of {@code call}'s failure, a refusal first. */
    private static QueryEvaluationException failure(Runnable call) {
        try {
            call.run();
        } catch (Throwable t) {
            for (Throwable c = t; c != null; c = c.getCause()) {
                if (c instanceof FederationRefusedException refused) {
                    return refused;
                }
            }
            for (Throwable c = t; c != null; c = c.getCause()) {
                if (c instanceof QueryEvaluationException q) {
                    return q;
                }
            }
            throw new AssertionError("failed without a QueryEvaluationException", t);
        }
        return fail("expected the query to fail");
    }

    private static long number(String json, String path) {
        Matcher m = Pattern.compile(Pattern.quote(path) + "(\\d+)").matcher(json);
        assertTrue(m.find(), path + " in " + json);
        return Long.parseLong(m.group(1));
    }

    /** The {@code serviceTransport} counters of one peer in {@code p2p_status}. */
    private static String peerCounters(String status, String name) {
        Matcher m = Pattern.compile("\"" + name + "\":\\{\"peerId\":\"[^\"]+\"(,\"[a-z]+\":\\d+)*\\}").matcher(status);
        assertTrue(m.find(), name + " in " + status);
        return m.group();
    }

    private static String counters(long requests, long answered, long transientFailures, long definitive, long refused) {
        return counters(requests, answered, transientFailures, definitive, refused, 0);
    }

    private static String counters(long requests, long answered, long transientFailures, long definitive, long refused,
                                   long local) {
        return "\"requests\":" + requests + ",\"answered\":" + answered + ",\"transient\":" + transientFailures
                + ",\"definitive\":" + definitive + ",\"refused\":" + refused + ",\"interrupted\":0,\"local\":"
                + local + ",";
    }

    // ------------------------------------------------------------------ differential, through the hub

    @Test
    void theDifferentialShapesGiveTheReferenceAnswersThroughAHub(@TempDir Path dir) throws Exception {
        Mesh m = mesh(dir, Map.of("prov", new String[]{REMOTE_DATA, ""}, "prov2", new String[]{REMOTE_DATA_2, ""}),
                Map.of(), naming(PROV, PROV2));
        String extraLocal = "<urn:k1> <urn:at> <" + PROV + "> . <urn:k2> <urn:at> <" + PROV2 + "> .";
        insert(m.asker(), extraLocal);
        String e = "<" + PROV + ">";
        List<String> queries = List.of(
                "SELECT * WHERE { SERVICE " + e + " { " + P + " } }",
                "SELECT * WHERE { ?x <urn:p> ?s SERVICE " + e + " { " + P + " } }",
                "SELECT * WHERE { SERVICE " + e + " { " + P + " } ?x <urn:p> ?s }",
                "SELECT * WHERE { ?x <urn:p> ?s OPTIONAL { SERVICE " + e + " { " + P + " } } }",
                "SELECT * WHERE { { ?x <urn:p> ?s } UNION { SERVICE " + e + " { " + P + " } } }",
                "SELECT * WHERE { ?x <urn:p> ?s MINUS { SERVICE " + e + " { " + P + " } } }",
                "SELECT * WHERE { ?x <urn:p> ?s { SELECT ?s (COUNT(?o) AS ?n) WHERE { SERVICE " + e + " { " + P
                        + " } } GROUP BY ?s } }",
                "SELECT ?s (COUNT(*) AS ?n) WHERE { SERVICE " + e + " { " + P + " } } GROUP BY ?s",
                "SELECT * WHERE { VALUES ?s { <urn:a> <urn:b> <urn:zz> } SERVICE " + e + " { " + P + " } }",
                "SELECT * WHERE { SERVICE " + e + " { ?s <urn:q> ?o OPTIONAL { ?o <urn:t> ?w } } }",
                "SELECT * WHERE { SERVICE " + e + " { {} UNION {} } }",   // two empty solutions: duplicates kept
                "SELECT * WHERE { ?k <urn:at> ?ep SERVICE ?ep { " + P + " } }");
        Map<String, String> remotes = Map.of(PROV, REMOTE_DATA, PROV2, REMOTE_DATA_2);
        List<String> mismatches = new ArrayList<>();
        for (String q : queries) {
            List<String> got = bag(select(m.asker(), q));
            List<String> want = reference(q, extraLocal, remotes);
            if (!got.equals(want)) {
                mismatches.add(q + "\n  got  " + got + "\n  want " + want);
            }
        }
        assertTrue(mismatches.isEmpty(), String.join("\n", mismatches));

        // one request per invocation: prov once per query, prov2 once (the variable endpoint), all answered
        String as = status(m.asker());
        assertTrue(as.contains("\"serviceTransport\":{\"prefix\":\"urn:cqels:peer:\",\"registered\":true,"
                + "\"reason\":null,\"refusedUndeclared\":0,\"peers\":{"), as);
        assertTrue(as.contains("\"active\":0},\"serviceTransport\":{"), "a sibling of query: " + as);
        String prov = peerCounters(as, "prov");
        String prov2 = peerCounters(as, "prov2");
        assertTrue(prov.contains("\"peerId\":\"" + m.provider("prov").service().peerId() + "\""), prov);
        assertTrue(prov.contains(counters(queries.size(), queries.size(), 0, 0, 0)), prov);
        assertTrue(prov2.contains(counters(1, 1, 0, 0, 0)), prov2);
        assertEquals(queries.size(), number(status(m.provider("prov")), "\"served\":"));
        assertEquals(1, number(status(m.provider("prov2")), "\"served\":"));
    }

    /**
     * Blank nodes are scoped to their invocation, through the hub: a blank node is local to the
     * answer it came in, the peer's label is not kept, and two invocations never share one.
     */
    @Test
    void blankNodesAreScopedToTheirInvocationThroughAHub(@TempDir Path dir) throws Exception {
        String bn1 = PeerServiceTransport.PREFIX + "bn1";
        String bn2 = PeerServiceTransport.PREFIX + "bn2";
        String withB0 = "_:b0 <urn:q> <urn:x1> . _:b0 <urn:q> <urn:x2> .";
        Mesh m = mesh(dir, Map.of("bn1", new String[]{"", ""}, "bn2", new String[]{"", ""}), Map.of(),
                naming(bn1, bn2));
        // both peers answer the same label, so COUNT(DISTINCT) = 2 needs a map per invocation
        for (String name : List.of("bn1", "bn2")) {
            try (RepositoryConnection c = engineOf(m.provider(name)).getRepository().getConnection()) {
                var vf = c.getValueFactory();
                for (String o : List.of("urn:x1", "urn:x2")) {
                    c.add(vf.createBNode("b0"), vf.createIRI("urn:q"), vf.createIRI(o), vf.createIRI(GRAPH));
                }
            }
        }
        Map<String, String> remotes = Map.of(bn1, withB0, bn2, withB0);
        String two = "SELECT (COUNT(DISTINCT ?b) AS ?n) WHERE { { SERVICE <" + bn1 + "> { ?b <urn:q> ?o } } UNION { "
                + "SERVICE <" + bn2 + "> { ?b <urn:q> ?o } } }";
        String one = "SELECT (COUNT(DISTINCT ?b) AS ?n) WHERE { SERVICE <" + bn1 + "> { ?b <urn:q> ?o } }";
        for (String q : List.of(two, one)) {
            assertEquals(reference(q, "", remotes), bag(select(m.asker(), q)), q);
        }
        assertEquals(List.of("{n=\"2\"^^<http://www.w3.org/2001/XMLSchema#integer>}"), bag(select(m.asker(), two)));
        assertEquals(List.of("{n=\"1\"^^<http://www.w3.org/2001/XMLSchema#integer>}"), bag(select(m.asker(), one)));
        String peerLabel = null;
        for (String name : List.of("bn1", "bn2")) {
            try (RepositoryConnection c = engineOf(m.provider(name)).getRepository().getConnection()) {
                String label = c.getStatements(null, null, null).stream().findFirst().orElseThrow().getSubject()
                        .stringValue();
                assertEquals("b0", label, name + " holds the label both peers answer");
                peerLabel = label;
            }
        }
        List<BindingSet> rows = select(m.asker(), "SELECT ?b WHERE { SERVICE <" + bn1 + "> { ?b <urn:q> ?o } }");
        assertEquals(2, rows.size());
        assertTrue(rows.get(0).getValue("b").isBNode(), bag(rows).toString());
        assertFalse(rows.get(0).getValue("b").stringValue().equals(peerLabel), "the peer's label is replaced");
    }

    // ------------------------------------------------------------------ admission

    @Test
    void anUndeclaredNameOrOneTheSettingsDoNotNameIsRefusedFromTheTextWithNothingDialled(@TempDir Path dir)
            throws Exception {
        String ghost = PeerServiceTransport.PREFIX + "ghost";      // in the settings, not in CQELS_P2P_QUERY_PEERS
        String unnamed = PeerServiceTransport.PREFIX + "unnamed";  // in CQELS_P2P_QUERY_PEERS, not in the settings
        Mesh m = mesh(dir, Map.of("prov", new String[]{REMOTE_DATA, ""}), Map.of(), naming(PROV, ghost));
        P2pPlugin prov = m.provider("prov");
        // "unnamed" is the provider again, under a second name
        P2pPlugin asker2 = plugin("st-asker2", Map.of(P2pConfig.ENV_RELAY_VIA, m.hub().service().dialableAddress(),
                P2pConfig.ENV_QUERY_PEERS, "prov=" + prov.service().dialableAddress() + ",unnamed="
                        + prov.service().dialableAddress()), naming(PROV, ghost));
        insert(asker2, LOCAL_DATA);
        String providerBefore = status(prov).replaceAll(".*\"query\":\\{", "{").replaceAll("},\"serviceTransport.*", "");
        int askerConnections = connections(m.asker());
        int asker2Connections = connections(asker2);

        for (String q : List.of("SELECT * WHERE { ?x <urn:p> ?s SERVICE <" + ghost + "> { " + P + " } }",
                "SELECT * WHERE { ?x <urn:p> ?s SERVICE SILENT <" + ghost + "> { " + P + " } }")) {
            QueryEvaluationException e = failure(() -> select(m.asker(), q));
            assertTrue(e instanceof FederationRefusedException, e.toString());
            assertTrue(e.getMessage().contains("its transport does not admit it")
                    && e.getMessage().contains("CQELS_P2P_QUERY_PEERS"), e.getMessage());
        }
        for (String q : List.of("SELECT * WHERE { SERVICE <" + unnamed + "> { " + P + " } }",
                "SELECT * WHERE { SERVICE SILENT <" + unnamed + "> { " + P + " } }")) {
            QueryEvaluationException e = failure(() -> select(asker2, q));
            assertTrue(e instanceof FederationRefusedException, e.toString());
            assertTrue(e.getMessage().contains("not named in the federation policy"), e.getMessage());
        }
        // a variable endpoint bound to the undeclared name: refused when evaluated, before its request
        insert(m.asker(), "<urn:k9> <urn:at> <" + ghost + "> .");
        QueryEvaluationException bound = failure(() -> select(m.asker(),
                "SELECT * WHERE { ?k <urn:at> ?ep SERVICE ?ep { " + P + " } }"));
        assertTrue(bound instanceof FederationRefusedException, bound.toString());
        assertTrue(bound.getMessage().contains("its transport does not admit it"), bound.getMessage());
        Thread.sleep(1_000);   // a dial started anyway would show in connectedPeers by now

        String as = status(m.asker());
        assertTrue(as.contains("\"refusedUndeclared\":3,"), "two from the text, one when evaluated: " + as);
        assertTrue(peerCounters(as, "prov").contains(counters(0, 0, 0, 0, 0)), as);
        String as2 = status(asker2);
        assertTrue(as2.contains("\"refusedUndeclared\":0,"), "the policy refused before the transport was asked: " + as2);
        assertTrue(peerCounters(as2, "unnamed").contains(counters(0, 0, 0, 0, 0)), as2);
        String providerAfter = status(prov).replaceAll(".*\"query\":\\{", "{").replaceAll("},\"serviceTransport.*", "");
        assertEquals(providerBefore, providerAfter, "the provider saw nothing");
        assertTrue(providerAfter.contains("\"served\":0,\"refused\":{}"), providerAfter);
        assertEquals(askerConnections, connections(m.asker()), "no dial");
        assertEquals(asker2Connections, connections(asker2), "no dial");
    }

    private static int connections(P2pPlugin p) throws Exception {
        return (int) number(status(p), "\"connectedPeers\":");
    }

    // ------------------------------------------------------------------ failure classes, end to end

    @Test
    void aTransientAndADefinitiveFailureFailTheQueryAndSilentBlanksEach(@TempDir Path dir) throws Exception {
        String busy = PeerServiceTransport.PREFIX + "busy";
        String locked = PeerServiceTransport.PREFIX + "locked";
        Mesh m = mesh(dir, Map.of(
                        "busy", new String[]{REMOTE_DATA, "CQELS_P2P_QUERY_PER_PEER_PER_MIN=1"},
                        "locked", new String[]{REMOTE_DATA, P2pConfig.ENV_LV_POLICY_ACTIVE + "=true"}),
                Map.of(), naming(busy, locked));
        String join = "SELECT * WHERE { ?x <urn:p> ?s SERVICE%S <%E> { " + P + " } }";
        // the first query uses up the busy provider's rate
        assertEquals(5, select(m.asker(), join.replace("%S", "").replace("%E", busy)).size());

        for (String[] c : new String[][]{{busy, "transient failure, code busy"},
                {locked, "definitive failure, code policy-active"}}) {
            List<BindingSet> blanked = select(m.asker(), join.replace("%S", " SILENT").replace("%E", c[0]));
            assertEquals(3, blanked.size(), bag(blanked).toString());
            blanked.forEach(r -> assertFalse(r.hasBinding("o"), bag(blanked).toString()));
            QueryEvaluationException e = failure(() -> select(m.asker(), join.replace("%S", "").replace("%E", c[0])));
            assertFalse(e instanceof FederationRefusedException, e.toString());
            assertTrue(e.getMessage().contains(c[1]), e.getMessage());
        }
        String as = status(m.asker());
        assertTrue(peerCounters(as, "busy").contains(counters(3, 1, 2, 0, 0)), as);
        assertTrue(peerCounters(as, "locked").contains(counters(2, 0, 0, 2, 0)), as);

        // a failure of this node's own shows as "local", not against the peer's "definitive"
        TransportAccess.recordLocalFailure(m.asker().service().serviceTransport(), "locked");
        String after = status(m.asker());
        assertTrue(peerCounters(after, "locked").contains(counters(2, 0, 0, 2, 0, 1)), after);
    }

    // ------------------------------------------------------------------ registration

    @Test
    void nothingIsRegisteredWhenTheEnginesFederationIsOff() throws Exception {
        String peer = "/ip4/127.0.0.1/tcp/1/p2p/12D3KooWGzBjV7KUSd2d3NpgD3dwPWmDsAizxpLJxKgxo4xXNdSU";
        P2pPlugin off = plugin("st-off", Map.of(P2pConfig.ENV_QUERY_PEERS, "prov=" + peer), null);
        assertTrue(status(off).contains("\"serviceTransport\":{\"prefix\":\"urn:cqels:peer:\",\"registered\":false,"
                + "\"reason\":\"the engine's federation status is OFF, not RUNTIME\",\"refusedUndeclared\":0,"), status(off));
        // the plugin itself runs as before
        List<PluginTool> tools = new ArrayList<>();
        off.registerTools(tools::add);
        assertEquals(List.of("status", "query"), tools.stream().map(PluginTool::name).toList());
        off.close();   // with nothing registered
    }

    @Test
    void theTransportIsClosedAndUnregisteredOnCloseBeforeTheServiceStops() throws Exception {
        String peer = "/ip4/127.0.0.1/tcp/1/p2p/12D3KooWGzBjV7KUSd2d3NpgD3dwPWmDsAizxpLJxKgxo4xXNdSU";
        P2pPlugin p = plugin("st-close", Map.of(P2pConfig.ENV_QUERY_PEERS, "prov=" + peer), naming(PROV));
        CQELSEngine e = engineOf(p);
        ServiceTransport other = new ServiceTransport() {
            @Override
            public void admit(String endpointIri) {
            }

            @Override
            public byte[] select(ServiceInvocation invocation) {
                throw new UnsupportedOperationException();
            }
        };
        assertTrue(status(p).contains("\"registered\":true,\"reason\":null"), status(p));
        IllegalArgumentException held = assertThrows(IllegalArgumentException.class,
                () -> e.federation().registerTransport(PeerServiceTransport.PREFIX, other));
        assertTrue(held.getMessage().contains("overlaps"), held.getMessage());

        PeerServiceTransport transport = p.service().serviceTransport();
        AtomicReference<String> atStop = new AtomicReference<>();
        // the first stage of P2pService.stop: what the runtime and the transport look like when stopping starts
        p.service().discoveryCloseProbe = () -> {
            try (var r = e.federation().registerTransport(PeerServiceTransport.PREFIX, other)) {
                atStop.set("prefix free, transport closed=" + transport.closed());
            } catch (RuntimeException ex) {
                atStop.set("still registered: " + ex.getMessage());
            }
        };
        p.close();
        assertNotNull(atStop.get(), "the probe ran");
        assertEquals("prefix free, transport closed=true", atStop.get());
    }
}
