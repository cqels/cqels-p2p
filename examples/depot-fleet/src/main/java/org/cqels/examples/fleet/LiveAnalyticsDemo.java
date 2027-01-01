package org.cqels.examples.fleet;

import java.nio.file.Path;
import java.util.Map;

import static org.cqels.examples.fleet.DepotWorld.CHARGER_PROFILE;
import static org.cqels.examples.fleet.DepotWorld.CHARGER_STREAM;
import static org.cqels.examples.fleet.DepotWorld.exportOf;

/**
 * Use case 1: Depot South queries Depot North's charger stream live, although both sit behind NAT.
 *
 * <pre>
 *  North ──dials──▶ hub ◀──dials── South          East joins later and is found by its profile
 * </pre>
 */
public final class LiveAnalyticsDemo {

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("HUB_PORT", "4200"));
        try (Nodes nodes = new Nodes(Path.of("run"))) {
            Map<String, String> id = nodes.identities("hub", "north", "south", "east");
            String hub = "/ip4/127.0.0.1/tcp/" + port + "/p2p/" + id.get("hub");
            String northThroughHub = hub + "/p2p-circuit/p2p/" + id.get("north");

            // The hub serves the three depots and nobody else.
            Nodes.Node hubNode = nodes.start("hub", Hub.class, Map.of(
                    "CQELS_P2P_LISTEN", "/ip4/127.0.0.1/tcp/" + port,
                    "CQELS_P2P_RELAY_HUB", "true",
                    "CQELS_P2P_RELAY_ALLOW", id.get("north") + "," + id.get("south") + "," + id.get("east")));

            // North shares its charger stream, keeping the last minute for a depot that joins later.
            Nodes.Node north = nodes.start("north", Depot.class, Map.of(
                    "CQELS_P2P_RELAY_VIA", hub,
                    "CQELS_P2P_LV_EXPORTS", exportOf("north") + "|" + CHARGER_PROFILE + "|stream:" + CHARGER_STREAM
                            + "|60000"), "north");

            // South follows North's stream into its own engine, and looks out for any other depot's.
            Nodes.Node south = nodes.start("south", SouthDepot.class, Map.of(
                    "CQELS_P2P_RELAY_VIA", hub,
                    "CQELS_P2P_LV_SUBSCRIBE", northThroughHub + "|" + exportOf("north"),
                    "CQELS_P2P_LV_ENGINE_BRIDGE", "true",
                    "CQELS_P2P_LV_INTEREST", CHARGER_PROFILE));

            String followed = south.expect(60, "VIEW north LIVE");
            String snapshot = followed.substring(followed.indexOf("generation="), followed.indexOf(" engineStream"));
            step("South follows North's charger stream through the hub", followed);
            step("South's windowed query sees the load of North's chargers",
                    south.expect(30, "LOAD", "north-1"));
            step("South joins its own arrivals with North's stream: the empty vehicle goes to North's free charger",
                    south.expect(30, "REDIRECT", "EV-3K8", "north-2"));
            step("South's event pattern sees a charger at North report a fault and work again",
                    south.expect(30, "FAULT-CLEARED"));

            System.out.println("\nDepot East comes online and advertises the same profile.");
            nodes.start("east", Depot.class, Map.of(
                    "CQELS_P2P_RELAY_VIA", hub,
                    "CQELS_P2P_LV_EXPORTS", exportOf("east") + "|" + CHARGER_PROFILE + "|stream:" + CHARGER_STREAM),
                    "east");
            step("South finds East's stream by its profile, with no setting that names East",
                    south.expect(60, "VIEW east LIVE"));

            System.out.println("\nThe hub restarts.");
            south.mark();
            hubNode.restart();
            step("South lost North", south.expect(60, "VIEW north", "DISCONNECTED"));
            step("South follows North again, by itself", south.expect(90, "VIEW north LIVE"));
            south.mark();
            step("and South's queries answer again", south.expect(30, "LOAD", "north-1"));

            System.out.println("\nDepot North restarts.");
            south.mark();
            north.restart();
            step("South lost North", south.expect(60, "VIEW north", "DISCONNECTED"));
            step("South takes a new snapshot of North's stream: its generation has changed",
                    south.expect(90, "with VIEW north LIVE and another generation than " + snapshot,
                            line -> line.contains("VIEW north LIVE") && !line.contains(snapshot)));
            south.mark();
            step("South's queries answer again", south.expect(30, "LOAD", "north-1"));
        }
        System.out.println("\nDone.");
    }

    private static void step(String what, String line) {
        System.out.println("ok: " + what + "\n      " + line);
    }
}
