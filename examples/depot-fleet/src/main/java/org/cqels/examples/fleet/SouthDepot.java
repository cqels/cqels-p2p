package org.cqels.examples.fleet;

import com.fasterxml.jackson.databind.JsonNode;
import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import static org.cqels.examples.fleet.DepotWorld.PREFIXES;

/**
 * Depot South follows Depot North's charger stream and queries it like a stream of its own.
 *
 * <p>The settings name the stream to follow ({@code CQELS_P2P_LV_SUBSCRIBE}) and turn the engine bridge on
 * ({@code CQELS_P2P_LV_ENGINE_BRIDGE}); the plugin then creates the engine stream {@code lv_chargerObs} and pushes
 * every record it receives into it. Everything below that line is plain CQELS: no query knows that the stream comes
 * from another network.
 */
public final class SouthDepot {

    /** North's charger stream as it arrives here: {@code lv_} and the last segment of the shared stream's IRI. */
    private static final String NORTH = "lv_" + DepotWorld.CHARGER_STREAM;

    private static final Map<String, Long> PRINTED = new ConcurrentHashMap<>();

    public static void main(String[] args) throws Exception {
        try (CQELSEngine engine = CQELSEngine.builder().id("south").withMemoryStore().build()) {
            DataStream arrivals = engine.createStream("arrivals");
            engine.start();
            try (EmbeddedNode node = new EmbeddedNode(engine)) {

                // The average power of each of North's chargers over the last ten seconds.
                engine.registerCqelsQuery(PREFIXES + """
                        SELECT ?charger (AVG(?w) AS ?avgW)
                        FROM STREAM %s [RANGE 10s]
                        WHERE { STREAM %s { ?o sosa:hasFeatureOfInterest ?charger ; charging:powerW ?w } }
                        GROUP BY ?charger
                        """.formatted(NORTH, NORTH),
                        row -> print("LOAD", row));

                // A vehicle arrives here nearly empty while North has a free charger with its connector: send it on.
                engine.registerCqelsQuery(PREFIXES + """
                        SELECT ?vehicle ?charger
                        FROM STREAM arrivals [RANGE 10s]
                        FROM STREAM %s [RANGE 10s]
                        WHERE {
                          STREAM arrivals { ?a fleet:vehicle ?vehicle ; charging:connector ?type ; fleet:stateOfCharge ?soc }
                          STREAM %s { ?o sosa:hasFeatureOfInterest ?charger ; charging:connector ?type ;
                                         charging:status charging:Free }
                          FILTER(?soc < 20)
                        }
                        """.formatted(NORTH, NORTH),
                        row -> print("REDIRECT", row));

                // A charger at North reports a fault, and the same charger is busy again afterwards.
                engine.registerCepQuery(PREFIXES + """
                        REGISTER QUERY FaultCleared AS
                        SELECT ?e1
                        FROM STREAM %s [RANGE 30s]
                        WHERE {
                          ?e1 charging:status charging:Fault ; sosa:hasFeatureOfInterest ?c1 .
                          ?e2 charging:status charging:Busy ; sosa:hasFeatureOfInterest ?c2 .
                          FILTER(STR(?c1) = STR(?c2))
                          FILTER(SEQ(?e1 ; ?e2))
                        }
                        """.formatted(NORTH),
                        match -> print("FAULT-CLEARED", Map.of("match", match)));

                daemon("arrivals", () -> arrive(arrivals));
                daemon("views", () -> watchViews(node));
                node.announceAndWait();
            }
        }
    }

    /** Two vehicles keep arriving: one nearly empty with a CCS connector, one well charged with Type 2. */
    private static void arrive(DataStream arrivals) throws InterruptedException {
        while (true) {
            DepotWorld.pushArrival(arrivals, "EV-3K8", "CCS", 12);
            DepotWorld.pushArrival(arrivals, "EV-7Q2", "Type2", 80);
            Thread.sleep(2_000);
        }
    }

    /** Prints each followed stream's state when it changes, from what {@code p2p_status} reports. */
    private static void watchViews(EmbeddedNode node) throws InterruptedException {
        Map<String, String> last = new TreeMap<>();
        while (true) {
            for (JsonNode s : node.status().at("/liveView/subscriptions")) {
                String depot = DepotWorld.shortId(s.get("source").asText());
                String state = s.get("connection").asText() + " generation=" + s.get("gen").asText()
                        + " engineStream=" + s.get("engineStream").asText();
                if (!state.equals(last.put(depot, state))) {
                    System.out.println("VIEW " + depot + " " + state);
                }
            }
            Thread.sleep(250);
        }
    }

    /** Prints a result row, each distinct row at most once in five seconds. */
    private static void print(String query, Map<String, ?> row) {
        StringBuilder line = new StringBuilder(query);
        new TreeMap<>(row).forEach((name, value) -> line.append(' ').append(name).append('=')
                .append(value instanceof Number ? value : DepotWorld.shortId(value)));
        long now = System.currentTimeMillis();
        Long before = PRINTED.get(line.toString());
        if (before == null || now - before > 5_000) {
            PRINTED.put(line.toString(), now);
            System.out.println(line);
        }
    }

    private interface Task {
        void run() throws Exception;
    }

    private static void daemon(String name, Task task) {
        Thread t = new Thread(() -> {
            try {
                task.run();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                e.printStackTrace();
            }
        }, name);
        t.setDaemon(true);
        t.start();
    }
}
