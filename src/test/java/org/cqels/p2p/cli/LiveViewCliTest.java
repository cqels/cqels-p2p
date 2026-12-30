package org.cqels.p2p.cli;

import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.p2p.liveview.LiveViewLimits;
import org.cqels.p2p.liveview.LiveViewProtocol;
import org.cqels.stream.codec.RdfMessageCodec;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The CLI prints the live view of a real loopback provider: status, records, and their N-Quads. */
@Timeout(60)
class LiveViewCliTest {

    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    @Test
    void printsTheLiveViewOfAProvider() throws Exception {
        LiveViewLimits limits = LiveViewLimits.defaults();
        SourceRef src = new SourceRef("urn:example:source:yard-A", "urn:example:source:yard-A/hw");
        LiveViewExporter exporter = new LiveViewExporter(limits, () -> false);
        LiveViewExporter.ExportHandle h = exporter.export(src);
        List<Statement> st = List.of(VF.createStatement(VF.createIRI("urn:obs:1"), VF.createIRI("urn:p:result"),
                VF.createLiteral(42), VF.createIRI("urn:g:1")));
        h.insert("urn:obs:1", 1_000, st);
        h.insert("urn:obs:2", 2_000, List.of(VF.createStatement(VF.createIRI("urn:obs:2"),
                VF.createIRI("urn:p:result"), VF.createLiteral(7), VF.createIRI("urn:g:1"))));
        h.withdraw("urn:obs:2");
        Host provider = new HostBuilder().keyType(KeyType.ED25519).protocol(new LiveViewProtocol(exporter, limits))
                .listen("/ip4/127.0.0.1/tcp/0").build();
        provider.start().get(30, TimeUnit.SECONDS);
        try {
            String addr = provider.listenAddresses().get(0) + "/p2p/" + provider.getPeerId().toBase58();
            ByteArrayOutputStream buf = new ByteArrayOutputStream();
            int code = LiveViewCli.run(new String[] {addr, src.source(), src.stream()},
                    new PrintStream(buf, true, StandardCharsets.UTF_8), Duration.ofSeconds(3));
            String out = buf.toString(StandardCharsets.UTF_8);
            assertEquals(0, code);
            assertTrue(out.contains("connection=LIVE"), out);
            assertTrue(out.contains("# record urn:obs:1 rev=1 t=1000"), out);
            assertTrue(!out.contains("# record urn:obs:2"), "withdrawn records are not printed: " + out);
            String lastDoc = out.substring(out.lastIndexOf("VERSION"));
            assertEquals(List.of(st), RdfMessageCodec.parseNQuads(lastDoc), "the printed N-Quads parse back");
        } finally {
            exporter.close();
            provider.stop().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void wrongArgumentsPrintUsage() throws Exception {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        assertEquals(2, LiveViewCli.run(new String[0], new PrintStream(buf, true, StandardCharsets.UTF_8),
                Duration.ZERO));
        assertTrue(buf.toString(StandardCharsets.UTF_8).startsWith("usage:"));
    }

    @Test
    void aRelayedAddressIsRefused() throws Exception {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        String hub = "/ip4/127.0.0.1/tcp/1/p2p/" + PeerId.random().toBase58();
        assertEquals(2, LiveViewCli.run(new String[] {hub + "/p2p-circuit/p2p/" + PeerId.random().toBase58(),
                "urn:source:a", "urn:source:a/hw"}, new PrintStream(buf, true, StandardCharsets.UTF_8), Duration.ZERO));
        assertTrue(buf.toString(StandardCharsets.UTF_8).contains("cannot dial a relayed (/p2p-circuit) address"));
    }
}
