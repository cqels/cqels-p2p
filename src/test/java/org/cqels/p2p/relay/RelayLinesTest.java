package org.cqels.p2p.relay;

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link RelayProtocol.Lines} on a control stream that lives for days: memory stays bounded by one line. */
class RelayLinesTest {

    @Test
    void aLongLivedControlStreamKeepsOnlyThePartialLine() {
        List<String> lines = new ArrayList<>();
        RelayProtocol.Lines handler = new RelayProtocol.Lines(line -> lines.add(line));
        EmbeddedChannel ch = new EmbeddedChannel(handler);
        int n = 100_000;   // ~1 MB of PINGs: about 3.5 years of 30 s pings
        for (int i = 0; i < n; i++) {
            ch.writeInbound(Unpooled.copiedBuffer("PING\n", StandardCharsets.US_ASCII));
        }
        // a line split across reads still arrives whole
        ch.writeInbound(Unpooled.copiedBuffer("INCOMING ab", StandardCharsets.US_ASCII));
        ch.writeInbound(Unpooled.copiedBuffer("cd 12D3\n", StandardCharsets.US_ASCII));

        assertEquals(n + 1, lines.size());
        assertEquals("INCOMING abcd 12D3", lines.get(n));
        assertTrue(handler.bufferCapacity() <= 1024, "capacity " + handler.bufferCapacity());
        ch.finishAndReleaseAll();
    }
}
