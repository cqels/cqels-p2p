package org.cqels.p2p.liveview.discovery;

import io.libp2p.core.PeerId;
import io.libp2p.core.crypto.KeyKt;
import io.libp2p.core.crypto.KeyType;
import org.cqels.p2p.liveview.discovery.LvAdvert.AdvertException;
import org.cqels.p2p.liveview.discovery.LvAdvert.Capability;
import org.cqels.p2p.liveview.discovery.LvAdvert.FilterKind;
import org.cqels.p2p.liveview.discovery.LvAdvert.Op;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The advert RDF Message: round-trips through {@code RdfMessageCodec}, stays in graph
 * {@code urn:cqels:p2p:advert} with {@code urn:cqels:p2p:lv:} predicates, carries metadata only, and the decoder
 * refuses anything else — oversized before parsing, foreign graphs and predicates, unbounded enum values, an
 * address of another peer, a lease without a time zone.
 */
class LvAdvertCodecTest {

    static String peer() {
        return PeerId.fromPubKey(KeyKt.generateKeyPair(KeyType.ED25519).getSecond()).toBase58();
    }

    static LvAdvert advert(String peer, long seq, Instant lease, String... streams) {
        List<Capability> caps = new java.util.ArrayList<>();
        for (String s : streams) {
            caps.add(new Capability("urn:src:" + s, "urn:src:" + s + "/hw", "g" + s, "urn:profile:hw",
                    Set.of(Op.SUBSCRIBE), Set.of(FilterKind.ALL), 3));
        }
        return new LvAdvert(peer, seq, lease, List.of("/ip4/127.0.0.1/tcp/4001/p2p/" + peer), caps);
    }

    @Test
    void roundTripsAsOneRdfMessageInTheAdvertGraph() throws Exception {
        String p = peer();
        LvAdvert a = advert(p, 42, Instant.parse("2026-11-03T10:15:30Z"), "a", "b");
        byte[] bytes = a.encode();
        String doc = new String(bytes, StandardCharsets.UTF_8);
        assertTrue(doc.startsWith("VERSION \"1.2-messages\""), doc);
        assertTrue(doc.contains("<urn:cqels:p2p:lv:advertSeq> \"42\"^^<http://www.w3.org/2001/XMLSchema#long>"), doc);
        assertTrue(doc.contains("<urn:cqels:p2p:lv:lease> \"2026-11-03T10:15:30Z\"^^<http://www.w3.org/2001/XMLSchema#dateTime>"), doc);
        for (String line : doc.split("\n")) {
            assertTrue(line.startsWith("VERSION") || line.endsWith("<urn:cqels:p2p:advert> ."), line);
        }
        assertFalse(doc.contains("urn:obs"), "metadata only");
        assertEquals(a, LvAdvert.decode(bytes, 16 * 1024));
    }

    @Test
    void refusesWhatIsNotAnAdvert() {
        String p = peer();
        String ok = new String(advert(p, 1, Instant.parse("2026-11-03T10:15:30Z"), "a").encode(), StandardCharsets.UTF_8);
        String graph = "<urn:cqels:p2p:advert>";
        assertReason("oversized", ok.getBytes(StandardCharsets.UTF_8), 64);
        assertReason("malformed", ok.replace(graph, "<urn:other>"));
        assertReason("malformed", ok.replace("<urn:cqels:p2p:lv:retainedFrom>", "<urn:cqels:p2p:lv:payload>"));
        assertReason("malformed", ok.replace("\"Subscribe\"", "\"Mutate\""));
        assertReason("malformed", ok.replace("\"ALL\"", "\"SPARQL\""));
        assertReason("malformed", ok.replace("2026-11-03T10:15:30Z", "2026-11-03T10:15:30"));
        assertReason("malformed", ok.replace("/p2p/" + p + "\"", "/p2p/" + peer() + "\""));
        assertReason("malformed", ok + "<urn:cqels:p2p:peer:" + p + "> <urn:cqels:p2p:lv:advertSeq> "
                + "\"2\"^^<http://www.w3.org/2001/XMLSchema#long> " + graph + " .\n");
        assertReason("malformed", "not n-quads");
        // a valid xsd:dateTime outside epoch milliseconds: malformed when decoded, never an escaping exception
        AdvertTracker tracker = new AdvertTracker(DiscoveryLimits.defaults());
        for (String lease : List.of("-999999999-01-01T00:00:00Z", "+300000000-01-01T00:00:00Z")) {
            String far = ok.replace("2026-11-03T10:15:30Z", lease);
            assertReason("malformed", far);
            assertEquals(AdvertTracker.Outcome.MALFORMED,
                    tracker.offer(p, far.getBytes(StandardCharsets.UTF_8), 1_800_000_000_000L).outcome());
        }
        assertEquals(2L, tracker.counters().get(AdvertTracker.MALFORMED));
    }

    private static void assertReason(String reason, String doc) {
        assertReason(reason, doc.getBytes(StandardCharsets.UTF_8), 16 * 1024);
    }

    private static void assertReason(String reason, byte[] bytes, int max) {
        AdvertException e = assertThrows(AdvertException.class, () -> LvAdvert.decode(bytes, max));
        assertEquals(reason, e.reason(), e.getMessage());
    }
}
