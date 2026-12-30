package org.cqels.p2p.liveview;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.cqels.p2p.liveview.LvFrame.LvProtocolException;
import org.cqels.p2p.liveview.LvFrame.Type;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The bounds at the codec layer: the frame format round-trips, and every malformed/oversized input is refused. */
@Timeout(60)
class LvFrameCodecTest {

    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final LiveViewLimits LIMITS = LiveViewLimits.fromEnv(Map.of(
            "CQELS_P2P_LV_MAX_BODY_BYTES", "4096", "CQELS_P2P_LV_MAX_STATEMENTS", "8")::get);

    static List<Statement> observation(String obs, int value) {
        IRI o = VF.createIRI(obs);
        IRI g = VF.createIRI("urn:graph:" + obs);
        return List.of(
                VF.createStatement(o, VF.createIRI("http://www.w3.org/ns/sosa/hasFeatureOfInterest"),
                        VF.createIRI("urn:hive:3"), g),
                VF.createStatement(o, VF.createIRI("http://www.w3.org/ns/sosa/hasSimpleResult"),
                        VF.createLiteral(value), g));
    }

    private static byte[] strip(byte[] encoded) {
        assertEquals(encoded.length - 4, ByteBuffer.wrap(encoded).getInt(), "length prefix covers header + body");
        return Arrays.copyOfRange(encoded, 4, encoded.length);
    }

    private static byte[] raw(String header, String body) {
        return (header + "\n" + body).getBytes(StandardCharsets.UTF_8);
    }

    private static String reason(byte[] frame) {
        return assertThrows(LvProtocolException.class, () -> LvFrame.decode(frame, LIMITS)).reason;
    }

    @Test
    void everyFrameTypeRoundTrips() throws Exception {
        List<Statement> body = observation("urn:obs:a:3:1", 42);
        for (Type t : Type.values()) {
            LvFrame f = t.hasBody()
                    ? LvFrame.withBody(t, body, "obs", "urn:obs:a:3:1", "rev", 7, "t", 1000)
                    : LvFrame.of(t, "reason", "shutdown", "rev", 7);
            LvFrame back = LvFrame.decode(strip(f.encode()), LIMITS);
            assertEquals(t, back.type);
            assertEquals(f.fields, back.fields);
            assertEquals(new HashSet<>(f.body), new HashSet<>(back.body), "graph and terms preserved");
            assertEquals(7, back.getLong("rev"));
        }
        assertEquals("SNAP-END", Type.SNAP_END.wire());
    }

    @Test
    void headerViolationsAreMalformedOrOversized() {
        assertEquals("malformed", reason(raw("BOGUS rev=1", "")));
        assertEquals("malformed", reason("ACK n=1".getBytes(StandardCharsets.US_ASCII)));   // no LF
        assertEquals("malformed", reason(raw("ACK n", "")));
        assertEquals("malformed", reason(raw("ACK n=", "")));
        assertEquals("malformed", reason(raw("ACK  n=1", "")));
        assertEquals("malformed", reason(raw("ACK n=1 n=2", "")));
        assertEquals("malformed", reason(raw("ACK n=é", "")));
        assertEquals("oversized", reason(raw("ACK n=" + "x".repeat(LvFrame.MAX_HEADER_BYTES), "")));
        LvProtocolException e = assertThrows(LvProtocolException.class,
                () -> LvFrame.decode(raw("ACK n=x", ""), LIMITS).getLong("n"));
        assertEquals("malformed", e.reason);
        assertThrows(LvProtocolException.class, () -> LvFrame.decode(raw("ACK n=1", ""), LIMITS).get("rev"));
    }

    @Test
    void bodyViolationsAreMalformedOrOversized() {
        String nq = "<urn:o> <urn:p> \"1\" <urn:g> .\n";
        assertEquals("malformed", reason(raw("ACK n=1", nq)), "a bodiless type must not carry a body");
        assertEquals("malformed", reason(raw("INS obs=urn:o rev=1 t=1", "")), "INS needs a body");
        assertEquals("malformed", reason(raw("INS obs=urn:o rev=1 t=1", "<urn:o> <urn:p> .\n")));
        assertEquals("malformed", reason(raw("INS obs=urn:o rev=1 t=1", nq + "MESSAGE\n" + nq)));
        assertEquals("malformed", reason(raw("INS obs=urn:o rev=1 t=1",
                "<urn:o> <urn:p> \"1\" <cqels://memory/policy> .\n")), "reserved cqels:// graph refused");
        byte[] badUtf8 = raw("INS obs=urn:o rev=1 t=1", nq);
        badUtf8[badUtf8.length - 3] = (byte) 0xC3;
        assertEquals("malformed", reason(badUtf8));
        StringBuilder many = new StringBuilder();
        for (int i = 0; i < 9; i++) {
            many.append("<urn:o> <urn:p> \"").append(i).append("\" .\n");
        }
        assertEquals("oversized", reason(raw("INS obs=urn:o rev=1 t=1", many.toString())));
        assertEquals("oversized", reason(raw("INS obs=urn:o rev=1 t=1",
                "<urn:o> <urn:p> \"" + "x".repeat(5000) + "\" .\n")));
    }

    @Test
    void encoderRefusesWhatTheDecoderWouldRefuse() {
        assertThrows(IllegalArgumentException.class, () -> LvFrame.of(Type.ACK, "n", "a b").encode());
        assertThrows(IllegalArgumentException.class, () -> LvFrame.of(Type.ACK, "n=", "1").encode());
        assertThrows(IllegalArgumentException.class, () -> LvFrame.of(Type.INS, "rev", 1).encode());
        assertThrows(IllegalArgumentException.class,
                () -> LvFrame.withBody(Type.ACK, observation("urn:o", 1), "n", 1).encode());
        assertThrows(IllegalArgumentException.class,
                () -> LvFrame.of(Type.CLOSE, "reason", "x".repeat(LvFrame.MAX_HEADER_BYTES)).encode());
    }

    @Test
    void accumulatorSplitsFramesAndRefusesOversizedLengthPrefixes() throws Exception {
        byte[] a = LvFrame.of(Type.ACK, "n", 1).encode();
        byte[] b = LvFrame.withBody(Type.INS, observation("urn:o", 2), "obs", "urn:o", "rev", 2, "t", 5).encode();
        ByteBuf cumulation = Unpooled.buffer();
        try {
            // Deliver in two arbitrary chunks: the accumulator reassembles frame boundaries.
            cumulation.writeBytes(a, 0, 3);
            assertEquals(null, LvFrame.nextFrame(cumulation, LIMITS), "a partial length prefix is not a frame");
            cumulation.writeBytes(a, 3, a.length - 3).writeBytes(b, 0, 7);
            List<LvFrame> frames = new ArrayList<>();
            byte[] f;
            while ((f = LvFrame.nextFrame(cumulation, LIMITS)) != null) {
                frames.add(LvFrame.decode(f, LIMITS));
            }
            cumulation.writeBytes(b, 7, b.length - 7);
            while ((f = LvFrame.nextFrame(cumulation, LIMITS)) != null) {
                frames.add(LvFrame.decode(f, LIMITS));
            }
            assertEquals(List.of(Type.ACK, Type.INS), frames.stream().map(x -> x.type).toList());
            assertEquals(0, cumulation.readableBytes());

            cumulation.writeInt(LvFrame.maxFrameLength(LIMITS) + 1).writeZero(16);
            assertEquals("oversized", assertThrows(LvProtocolException.class,
                    () -> LvFrame.nextFrame(cumulation, LIMITS)).reason, "refused before the body is buffered");
            cumulation.clear().writeInt(0);
            assertEquals("malformed", assertThrows(LvProtocolException.class,
                    () -> LvFrame.nextFrame(cumulation, LIMITS)).reason);
        } finally {
            cumulation.release();
        }
    }

    /** The checks on blank nodes and skolem IRIs read a statement's own terms: a triple term would hide one. */
    @Test
    void aTripleTermNeverCrossesTheWire() {
        assertEquals("malformed", reason(raw("INS obs=urn:o rev=1 t=1",
                "<urn:o> <urn:p> <<( <urn:a> <urn:b> _:x )>> .\n")));
        assertEquals("malformed", reason(raw("INS obs=urn:o rev=1 t=1",
                "<urn:o> <urn:p> <<( <urn:a> <urn:b> <" + LvFrame.SKOLEM_PREFIX + "x> )>> .\n")));
        // RDF4J's IRI encoding of << <urn:a> <urn:b> _:x >>, as a subject and as an object
        String encoded = "<urn:rdf4j:triple:" + java.util.Base64.getUrlEncoder().encodeToString(
                "<<<urn:a> <urn:b> _:x>>".getBytes(StandardCharsets.UTF_8)) + ">";
        assertEquals("malformed", reason(raw("INS obs=urn:o rev=1 t=1", "<urn:o> <urn:p> " + encoded + " .\n")));
        assertEquals("malformed", reason(raw("INS obs=urn:o rev=1 t=1", encoded + " <urn:p> <urn:o> .\n")));
        // ... which the exporter's check refuses too, as the receiver would
        Statement asIri = VF.createStatement(VF.createIRI("urn:o"), VF.createIRI("urn:p"),
                VF.createIRI(encoded.substring(1, encoded.length() - 1)));
        assertEquals(true, LvFrame.usesTripleTerm(List.of(asIri)));
        Statement st = VF.createStatement(VF.createIRI("urn:o"), VF.createIRI("urn:p"),
                VF.createTriple(VF.createIRI("urn:a"), VF.createIRI("urn:b"), VF.createBNode()));
        assertThrows(IllegalArgumentException.class, () -> LvFrame.withBody(Type.INS, List.of(st), "obs", "urn:o",
                "rev", 1, "t", 1).encode());
    }

    /** The exporter takes no record its consumers would refuse to read: one would block the whole source. */
    @Test
    void theExporterRefusesWhatItsConsumersDo() throws Exception {
        IRI iri = VF.createIRI("urn:a");
        LiveViewExporter exporter = new LiveViewExporter(LIMITS, () -> false);
        try {
            LiveViewExporter.ExportHandle handle = exporter.export(LiveViewIdentityTest.SRC);
            for (org.eclipse.rdf4j.model.Value object : List.of(VF.createTriple(iri, iri, iri),
                    VF.createIRI("urn:rdf4j:triple:PDw8dTphPiA8dTpiPiA8dTpjPj4-"), VF.createLiteral("x", "ar--rtl"))) {
                List<Statement> record = List.of(VF.createStatement(iri, iri, object));
                for (String message : List.of(
                        assertThrows(IllegalArgumentException.class, () -> handle.checkInsertable(record)).getMessage(),
                        assertThrows(IllegalArgumentException.class, () -> handle.insert("urn:o", 1, record)).getMessage())) {
                    assertEquals(true, message.startsWith("a record may not hold a"), message);
                }
            }
        } finally {
            exporter.close();
        }
    }
}
