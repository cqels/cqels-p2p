package org.cqels.examples.fleet;

import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;
import org.eclipse.rdf4j.model.util.Values;
import org.eclipse.rdf4j.repository.RepositoryConnection;

import static org.cqels.examples.fleet.DepotWorld.charger;

/**
 * A depot: it holds its own graphs and pushes the readings of its three chargers to its own engine stream, as it
 * would without any peer. What it shares is decided by its settings alone: the stream with
 * {@code CQELS_P2P_LV_EXPORTS}, the graphs with {@code CQELS_P2P_QUERY_SERVE} and {@code CQELS_P2P_QUERY_GRAPHS}.
 */
public final class Depot {

    public static void main(String[] args) throws Exception {
        String name = args[0];
        try (CQELSEngine engine = CQELSEngine.builder().id(name).withMemoryStore().build()) {
            DataStream chargers = engine.createStream(DepotWorld.CHARGER_STREAM);
            engine.start();
            describe(name, engine);
            try (EmbeddedNode node = new EmbeddedNode(engine)) {
                Thread readings = new Thread(() -> simulate(name, chargers), "charger-readings");
                readings.setDaemon(true);
                readings.start();
                node.announceAndWait();
            }
        }
    }

    /**
     * The depot's own graphs: its chargers, which it may let others read, and its staff, which it keeps to itself.
     * A peer reads only the graphs the depot lists in {@code CQELS_P2P_QUERY_GRAPHS}.
     */
    private static void describe(String depot, CQELSEngine engine) {
        try (RepositoryConnection c = engine.getRepository().getConnection()) {
            c.prepareUpdate(DepotWorld.PREFIXES + """
                    INSERT DATA {
                      GRAPH <%1$s> {
                        <%3$s> charging:depot <%6$s> ; charging:connector charging:Type2 ; charging:status charging:Busy .
                        <%4$s> charging:depot <%6$s> ; charging:connector charging:CCS ; charging:status charging:Free .
                        <%5$s> charging:depot <%6$s> ; charging:connector charging:CCS ; charging:status charging:Busy .
                      }
                      GRAPH <%2$s> { <%7$sstaff/%8$s-lead> fleet:worksAt <%6$s> . }
                    }""".formatted(DepotWorld.PUBLIC_GRAPH, DepotWorld.STAFF_GRAPH, charger(depot, 1),
                    charger(depot, 2), charger(depot, 3), DepotWorld.depot(depot), DepotWorld.EX, depot)).execute();
            System.out.println("GRAPHS chargers=" + c.size(Values.iri(DepotWorld.PUBLIC_GRAPH))
                    + " statements, staff=" + c.size(Values.iri(DepotWorld.STAFF_GRAPH)) + " statement");
        }
    }

    /**
     * Charger 1 is busy at 11 kW, charger 2 is free, and charger 3 runs at 22 kW, reports a fault every tenth round
     * and is busy again in the next.
     */
    private static void simulate(String depot, DataStream chargers) {
        try {
            for (long round = 0; ; round++) {
                DepotWorld.pushChargerReading(chargers, charger(depot, 1), "Type2", 11_000, "Busy");
                DepotWorld.pushChargerReading(chargers, charger(depot, 2), "CCS", 0, "Free");
                boolean fault = round % 10 == 5;
                DepotWorld.pushChargerReading(chargers, charger(depot, 3), "CCS", fault ? 0 : 22_000,
                        fault ? "Fault" : "Busy");
                Thread.sleep(500);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
