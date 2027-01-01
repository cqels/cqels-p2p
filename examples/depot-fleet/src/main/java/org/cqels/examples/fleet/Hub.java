package org.cqels.examples.fleet;

import org.cqels.engine.CQELSEngine;

/**
 * A node that only runs the plugin. With {@code CQELS_P2P_RELAY_HUB=true} it is the relay hub: the one node with a
 * reachable port, through which the depots behind NAT reach each other.
 */
public final class Hub {

    public static void main(String[] args) throws Exception {
        try (CQELSEngine engine = CQELSEngine.builder().id("hub").withMemoryStore().build()) {
            engine.start();
            try (EmbeddedNode node = new EmbeddedNode(engine)) {
                node.announceAndWait();
            }
        }
    }
}
