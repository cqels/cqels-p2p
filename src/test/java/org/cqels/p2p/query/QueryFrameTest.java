package org.cqels.p2p.query;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The {@code /cqels/query/1.0} frame and request codecs. */
class QueryFrameTest {

    @Test
    void aFrameRoundTripsAndArrivesWholeAcrossSplitReads() throws Exception {
        ByteBuf wire = Unpooled.buffer();
        wire.writeBytes(QueryFrame.encode(QueryFrame.HEADER, "OK srj"));
        wire.writeBytes(QueryFrame.encode(QueryFrame.BODY, new byte[] {1, 2, 3}, 0, 3));
        ByteBuf cumulation = Unpooled.buffer();
        int i = 0;
        QueryFrame first = null;
        while (first == null) {   // one byte at a time: incomplete until the last byte of the frame
            cumulation.writeByte(wire.readByte());
            first = QueryFrame.next(cumulation, 1024);
            i++;
        }
        assertEquals(4 + 1 + 6, i);
        assertEquals(QueryFrame.HEADER, first.type());
        assertEquals("OK srj", first.text());
        assertNull(QueryFrame.next(cumulation, 1024));
        cumulation.writeBytes(wire);
        QueryFrame body = QueryFrame.next(cumulation, 1024);
        assertEquals(QueryFrame.BODY, body.type());
        assertArrayEquals(new byte[] {1, 2, 3}, body.payload());
    }

    @Test
    void anOversizedOrEmptyFrameIsRefusedFromItsLengthPrefixAlone() {
        ByteBuf prefixOnly = Unpooled.buffer().writeInt(1025);   // nothing of the frame itself has arrived
        PeerQueryException big = assertThrows(PeerQueryException.class, () -> QueryFrame.next(prefixOnly, 1024));
        assertEquals("too-large", big.code());
        PeerQueryException empty = assertThrows(PeerQueryException.class,
                () -> QueryFrame.next(Unpooled.buffer().writeInt(0), 1024));
        assertEquals("invalid", empty.code());
    }

    @Test
    void aRequestRoundTripsAndAMalformedOneIsRefusedWithItsCode() throws Exception {
        PeerQueryRequest r = new PeerQueryRequest("sparql", 5_000, 1_000, List.of("srj", "nt"), "ASK { ?s ?p \"é\" }");
        assertEquals(r, PeerQueryRequest.decode(r.encode(), 100));
        assertEquals("too-large", assertThrows(PeerQueryException.class,
                () -> PeerQueryRequest.decode(r.encode(), 5)).code());
        for (String bad : List.of("QUERY 1 sparql 0 10 srj\nASK {}", "QUERY 1 sparql 10 -1 srj\nASK {}",
                "QUERY 1 sparql 10 srj\nASK {}", "no header line at all")) {
            assertEquals("invalid", assertThrows(PeerQueryException.class,
                    () -> PeerQueryRequest.decode(bad.getBytes(StandardCharsets.UTF_8), 100)).code(), bad);
        }
        assertEquals("unsupported", assertThrows(PeerQueryException.class, () -> PeerQueryRequest.decode(
                "QUERY 2 sparql 10 10 srj\nASK {}".getBytes(StandardCharsets.UTF_8), 100)).code());
    }
}
