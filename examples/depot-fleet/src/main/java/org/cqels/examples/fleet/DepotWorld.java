package org.cqels.examples.fleet;

import org.cqels.engine.DataStream;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The world every example shares: depots of an electric-vehicle fleet, their chargers and the vehicles that arrive.
 * It uses the prefixes of the CQELS4J playground's fleet world.
 */
final class DepotWorld {

    static final String SOSA = "http://www.w3.org/ns/sosa/";
    static final String CHARGING = "https://covesa.global/charging#";
    static final String FLEET = "https://covesa.global/fleet#";
    static final String EX = "https://example.org/fleet/";

    static final String PREFIXES = """
            PREFIX sosa:     <http://www.w3.org/ns/sosa/>
            PREFIX charging: <https://covesa.global/charging#>
            PREFIX fleet:    <https://covesa.global/fleet#>
            PREFIX ex:       <https://example.org/fleet/>
            """;

    /** What a depot shares: the engine stream it pushes charger readings to, and the profile it advertises. */
    static final String CHARGER_STREAM = "chargerObs";
    static final String CHARGER_PROFILE = "urn:fleet:profile:charger-telemetry";

    /** The graph a depot lets the head office read, and the one it keeps to itself. */
    static final String PUBLIC_GRAPH = EX + "graph/chargers";
    static final String STAFF_GRAPH = EX + "graph/staff";

    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    /** Numbers this process's observations. The start time keeps a restarted depot from reusing an IRI. */
    private static final String RUN = Long.toString(System.currentTimeMillis(), 36);
    private static final AtomicLong SEQ = new AtomicLong();

    private DepotWorld() {
    }

    static String depot(String name) {
        return EX + "depot/" + name;
    }

    static String charger(String depot, int n) {
        return EX + "charger/" + depot + "-" + n;
    }

    /** The live-view export of a depot's charger stream: {@code <source>|<stream>}. */
    static String exportOf(String depot) {
        return depot(depot) + "|" + depot(depot) + "/" + CHARGER_STREAM;
    }

    /** One charger reading, pushed as one stream element: its charger, connector, power and status. */
    static void pushChargerReading(DataStream stream, String charger, String connector, double powerW, String status) {
        IRI obs = VF.createIRI(EX + "obs/" + shortId(charger) + "/" + RUN + "-" + SEQ.incrementAndGet());
        List<Statement> reading = List.of(
                VF.createStatement(obs, VF.createIRI(SOSA + "hasFeatureOfInterest"), VF.createIRI(charger)),
                VF.createStatement(obs, VF.createIRI(CHARGING + "connector"), VF.createIRI(CHARGING + connector)),
                VF.createStatement(obs, VF.createIRI(CHARGING + "powerW"), VF.createLiteral(powerW)),
                VF.createStatement(obs, VF.createIRI(CHARGING + "status"), VF.createIRI(CHARGING + status)));
        stream.push(reading, System.currentTimeMillis());
    }

    /** One vehicle arriving at a depot, pushed as one stream element: the vehicle, its connector and charge. */
    static void pushArrival(DataStream stream, String vehicle, String connector, double stateOfCharge) {
        IRI arrival = VF.createIRI(EX + "arrival/" + RUN + "-" + SEQ.incrementAndGet());
        List<Statement> element = List.of(
                VF.createStatement(arrival, VF.createIRI(FLEET + "vehicle"), VF.createIRI(EX + "vehicle/" + vehicle)),
                VF.createStatement(arrival, VF.createIRI(CHARGING + "connector"), VF.createIRI(CHARGING + connector)),
                VF.createStatement(arrival, VF.createIRI(FLEET + "stateOfCharge"), VF.createLiteral(stateOfCharge)));
        stream.push(element, System.currentTimeMillis());
    }

    /** The part of an IRI after its last {@code /} or {@code #}. */
    static String shortId(Object iri) {
        String s = String.valueOf(iri);
        return s.substring(Math.max(s.lastIndexOf('/'), s.lastIndexOf('#')) + 1);
    }
}
