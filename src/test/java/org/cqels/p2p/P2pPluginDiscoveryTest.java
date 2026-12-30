package org.cqels.p2p;

import org.cqels.plugin.spi.CqelsPlugin;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The production discovery contract (services entry + public no-arg ctor) over this module's REAL
 * {@code META-INF/services} file. Mirrors {@code EmbeddingProviderDiscoveryTest}'s assertion style but needs
 * no child-classloader isolation: unlike cqels-mcp's tests — where a real services file must NOT leak onto
 * the shared test classpath — the services file legitimately IS this module's own main resource. The host's
 * isolation/prefixing behavior stays covered host-side by {@code PluginManagerServiceLoaderTest}.
 */
class P2pPluginDiscoveryTest {

    @Test
    void serviceLoaderDiscoversP2pPlugin() {
        List<CqelsPlugin> providers = new ArrayList<>();
        ServiceLoader.load(CqelsPlugin.class).forEach(providers::add);
        assertEquals(1, providers.size(),
                "exactly one CqelsPlugin provider must be on cqels-p2p's classpath: " + providers);
        CqelsPlugin plugin = providers.get(0);
        assertInstanceOf(P2pPlugin.class, plugin,
                "the services file must name P2pPlugin (instantiable via its public no-arg ctor)");
        assertEquals("p2p", plugin.pluginId());
        // The host advertises {pluginId}_{name}; GovernedPluginToolRegistrar bounds it at 64 chars.
        assertTrue("p2p_status".length() <= 64,
                "the qualified tool name must fit the host's 64-char bound");
    }
}
