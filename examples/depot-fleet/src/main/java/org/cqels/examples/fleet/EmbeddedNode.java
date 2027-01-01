package org.cqels.examples.fleet;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.cqels.engine.CQELSEngine;
import org.cqels.p2p.P2pPlugin;
import org.cqels.plugin.spi.PluginTool;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The P2P plugin inside a program that embeds the engine, with no MCP server.
 *
 * <p>The plugin reads its settings from the {@code CQELS_P2P_*} environment variables of the process, so one process
 * is one node. Its state is what the tool {@code p2p_status} reports; an embedder gets the tool from
 * {@link P2pPlugin#registerTools} and calls it directly.
 */
final class EmbeddedNode implements AutoCloseable {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final P2pPlugin plugin = new P2pPlugin();
    private final PluginTool statusTool;

    /** Starts the plugin on an engine that is already running. */
    EmbeddedNode(CQELSEngine engine) throws Exception {
        plugin.initialize(engine, Map.of());
        List<PluginTool> tools = new ArrayList<>();
        plugin.registerTools(tools::add);
        if (tools.isEmpty()) {
            throw new IllegalStateException("the plugin is off: set CQELS_P2P_ENABLED=true");
        }
        statusTool = tools.get(0);
    }

    /** What {@code p2p_status} reports now. */
    JsonNode status() {
        try {
            return JSON.readTree(statusTool.handler().handle(Map.of()).text());
        } catch (Exception e) {
            throw new IllegalStateException("p2p_status failed", e);
        }
    }

    String peerId() {
        return status().get("peerId").asText();
    }

    /** Prints the line the example's runner waits for, then blocks until the runner closes this process's input. */
    void announceAndWait() throws Exception {
        System.out.println("READY " + peerId());
        while (System.in.read() != -1) {
            // the runner sends nothing; the end of input means it has gone
        }
    }

    @Override
    public void close() throws Exception {
        plugin.close();
    }
}
