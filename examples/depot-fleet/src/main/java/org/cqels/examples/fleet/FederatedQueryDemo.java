package org.cqels.examples.fleet;

import java.nio.file.Path;
import java.util.Map;

import static org.cqels.examples.fleet.DepotWorld.PUBLIC_GRAPH;

/**
 * Use case 2: the head office asks one query over its own graph, both depots and a tariff endpoint.
 *
 * <pre>
 *  North ──dials──▶ hub ◀──dials── South
 *                    ▲
 *                    └──dials── head office ──HTTP──▶ tariff endpoint
 * </pre>
 */
public final class FederatedQueryDemo {

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("HUB_PORT", "4200"));
        try (Nodes nodes = new Nodes(Path.of("run")); TariffEndpoint tariffs = new TariffEndpoint()) {
            Map<String, String> id = nodes.identities("hub", "north", "south", "office");
            String hub = "/ip4/127.0.0.1/tcp/" + port + "/p2p/" + id.get("hub");

            nodes.start("hub", Hub.class, Map.of(
                    "CQELS_P2P_LISTEN", "/ip4/127.0.0.1/tcp/" + port,
                    "CQELS_P2P_RELAY_HUB", "true",
                    "CQELS_P2P_RELAY_ALLOW", id.get("north") + "," + id.get("south") + "," + id.get("office")));

            // Each depot answers the head office, and nobody else, from its charger graph, and from no other graph.
            Map<String, String> depot = Map.of(
                    "CQELS_P2P_RELAY_VIA", hub,
                    "CQELS_P2P_QUERY_SERVE", "true",
                    "CQELS_P2P_QUERY_ALLOW", id.get("office"),
                    "CQELS_P2P_QUERY_GRAPHS", PUBLIC_GRAPH);
            Nodes.Node north = nodes.start("north", Depot.class, depot, "north");
            Nodes.Node south = nodes.start("south", Depot.class, depot, "south");

            // The head office names the two depots it may ask.
            Nodes.Node office = nodes.start("office", HeadOffice.class, Map.of(
                    "CQELS_P2P_RELAY_VIA", hub,
                    "CQELS_P2P_QUERY_PEERS", "north=" + hub + "/p2p-circuit/p2p/" + id.get("north")
                            + ",south=" + hub + "/p2p-circuit/p2p/" + id.get("south")), tariffs.origin());

            step("One query joins the head office's graph, both depots and the tariff endpoint, cheapest first",
                    office.expect(60, "PLAN 2 rows", "charger=south-2 price=0.27 | vehicle=EV-3K8 charger=north-2 price=0.31"));
            step("Depot North holds a staff graph", north.expect(30, "GRAPHS", "staff=1 statement"));
            step("but it answers only from the graph it lists: the head office gets nothing from the staff graph",
                    office.expect(30, "STAFF 0 rows"));
            step("A principal the settings do not enable is refused",
                    office.expect(30, "INTERN failed", "the principal may not federate"));
            step("A peer name the node does not declare is refused, and nothing is dialled",
                    office.expect(30, "WEST failed", "nothing was dialled"));

            office.expect(30, "WAITING");
            System.out.println("\nDepot South stops.");
            south.stop();
            office.say("south has stopped");
            step("The same query now fails: South cannot be reached",
                    office.expect(60, "SOUTH-DOWN failed", "urn:cqels:peer:south", "unreachable"));
            step("With SERVICE SILENT for South, it answers from North alone",
                    office.expect(60, "SOUTH-SILENT 1 rows", "north-2"));
            step("The head office's counters per peer", office.expect(30, "COUNTERS"));
            office.expect(30, "DONE");
        }
        System.out.println("\nDone.");
    }

    private static void step(String what, String line) {
        System.out.println("ok: " + what + "\n      " + line);
    }
}
