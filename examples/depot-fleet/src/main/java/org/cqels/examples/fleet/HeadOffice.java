package org.cqels.examples.fleet;

import org.cqels.engine.CQELSEngine;
import org.cqels.engine.federation.FederationContext;
import org.cqels.engine.federation.FederationPrincipal;
import org.cqels.engine.federation.FederationScope;
import org.cqels.engine.federation.FederationSettings;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.QueryResults;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.repository.RepositoryConnection;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.time.Instant;
import java.util.List;
import java.util.StringJoiner;

import static org.cqels.examples.fleet.DepotWorld.PREFIXES;
import static org.cqels.examples.fleet.DepotWorld.STAFF_GRAPH;

/**
 * The head office asks one SPARQL query over its own graph, two depots behind NAT and a tariff endpoint on the web.
 *
 * <p>Two things decide what the query may reach. The engine's {@link FederationSettings} name who may federate and
 * every endpoint, and permit nothing else. The node's {@code CQELS_P2P_QUERY_PEERS} names the peers behind
 * {@code urn:cqels:peer:NAME}. A depot, in turn, answers only the head office's PeerID, and only from the graph it
 * lists.
 */
public final class HeadOffice {

    private static final String NORTH = "urn:cqels:peer:north";
    private static final String SOUTH = "urn:cqels:peer:south";
    private static final String WEST = "urn:cqels:peer:west";   // allowed below, but not a peer of this node

    private static final FederationPrincipal DISPATCHER = FederationPrincipal.authenticated("dispatcher");
    private static final FederationPrincipal INTERN = FederationPrincipal.authenticated("intern");

    public static void main(String[] args) throws Exception {
        String tariffOrigin = args[0];
        String tariffs = tariffOrigin + "/sparql";
        FederationSettings settings = FederationSettings.builder()
                .enable(DISPATCHER)
                .endpoint(FederationSettings.Endpoint.ofTransport(NORTH))
                .endpoint(FederationSettings.Endpoint.ofTransport(SOUTH))
                .endpoint(FederationSettings.Endpoint.ofTransport(WEST))
                .allowDestination(tariffOrigin)
                .endpoint(FederationSettings.Endpoint.of(tariffs))
                .build();

        try (CQELSEngine engine = CQELSEngine.builder().id("office").withMemoryStore().federation(settings).build()) {
            engine.start();
            try (RepositoryConnection c = engine.getRepository().getConnection()) {
                c.prepareUpdate(PREFIXES + """
                        INSERT DATA {
                          <%1$svehicle/EV-3K8> fleet:needsCharging true ; charging:connector charging:CCS .
                          <%1$svehicle/EV-9TZ> fleet:needsCharging true ; charging:connector charging:Type2 .
                        }""".formatted(DepotWorld.EX)).execute();
            }
            try (EmbeddedNode node = new EmbeddedNode(engine)) {
                System.out.println("READY " + node.peerId());

                // For each vehicle that needs charging: the free chargers with its connector at both depots, and
                // what a kilowatt-hour costs there, cheapest first.
                String plan = PREFIXES + """
                        SELECT ?vehicle ?charger ?price WHERE {
                          ?vehicle fleet:needsCharging true ; charging:connector ?type .
                          { SERVICE <%s> { ?charger charging:connector ?type ; charging:status charging:Free ;
                                                    charging:depot ?depot } }
                          UNION
                          { SERVICE %s <%s> { ?charger charging:connector ?type ; charging:status charging:Free ;
                                                    charging:depot ?depot }
                            FILTER(BOUND(?charger)) }
                          SERVICE <%s> { ?depot fleet:pricePerKWh ?price }
                        }
                        ORDER BY ?price ?charger
                        """;
                show("PLAN", engine, DISPATCHER, plan.formatted(NORTH, "", SOUTH, tariffs));

                // A depot answers only from the graph it lists: its staff graph gives nothing.
                show("STAFF", engine, DISPATCHER, PREFIXES + """
                        SELECT ?person WHERE { SERVICE <%s> { GRAPH <%s> { ?person fleet:worksAt ?depot } } }
                        """.formatted(NORTH, STAFF_GRAPH));

                // The settings enable the dispatcher only.
                show("INTERN", engine, INTERN, plan.formatted(NORTH, "", SOUTH, tariffs));

                // The settings allow this endpoint, but the node has no peer of that name: nothing is dialled.
                show("WEST", engine, DISPATCHER, PREFIXES + """
                        SELECT ?charger WHERE { SERVICE <%s> { ?charger charging:status charging:Free } }
                        """.formatted(WEST));

                System.out.println("WAITING");
                new BufferedReader(new InputStreamReader(System.in)).readLine();   // the runner stops Depot South

                show("SOUTH-DOWN", engine, DISPATCHER, plan.formatted(NORTH, "", SOUTH, tariffs));
                show("SOUTH-SILENT", engine, DISPATCHER, plan.formatted(NORTH, "SILENT", SOUTH, tariffs));

                System.out.println("COUNTERS " + node.status().get("serviceTransport"));
                System.out.println("DONE");
            }
        }
    }

    /**
     * Runs one query as a principal and prints its rows on one line, or why it failed. A query may use
     * {@code SERVICE} only inside {@code engine.federation().enter(...)}, which names who asks and until when.
     */
    private static void show(String label, CQELSEngine engine, FederationPrincipal who, String query) {
        try (RepositoryConnection c = engine.getRepository().getConnection();
             FederationScope scope = engine.federation().enter(
                     FederationContext.of(who, Instant.now().plusSeconds(20)))) {
            TupleQueryResult result = c.prepareTupleQuery(query).evaluate();
            List<String> columns = result.getBindingNames();
            List<BindingSet> rows = QueryResults.asList(result);
            StringJoiner line = new StringJoiner(" | ");
            for (BindingSet row : rows) {
                StringJoiner cells = new StringJoiner(" ");
                for (String column : columns) {
                    Value value = row.getValue(column);
                    cells.add(column + "=" + (value == null ? "-" : value.isLiteral() ? value.stringValue()
                            : DepotWorld.shortId(value)));
                }
                line.add(cells.toString());
            }
            System.out.println(label + " " + rows.size() + " rows: " + line);
        } catch (RuntimeException e) {
            Throwable cause = e;
            while (cause.getCause() != null && cause.getCause() != cause) {
                cause = cause.getCause();
            }
            System.out.println(label + " failed: " + String.valueOf(cause.getMessage()).replace('\n', ' '));
        }
    }
}
