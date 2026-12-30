package org.cqels.p2p.relay;

import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The hub-wide cap of a hub built without an explicit one: 64 times the mark, at least
 * {@link RelayHub#HUB_CAP_FLOOR} (256 relayed connections times the 64 KiB minimum mark).
 */
@Timeout(30)
class RelayHubDefaultCapTest {

    private static final long KIB = 1024;
    private static final long MIB = 1024 * KIB;
    /** Shared by every receiver below: a receiver's write wraps a slice of it, so the bytes are not copied. */
    private static final byte[] BYTES = new byte[(int) (64 * MIB)];

    @Test
    void theFloorIsTheCircuitLimitTimesTheMinimumMark() {
        assertEquals(16 * MIB, RelayHub.HUB_CAP_FLOOR);
        assertEquals(RelayHub.DEFAULT_MAX_CIRCUITS * RelayHub.MIN_HIGH_WATER, RelayHub.HUB_CAP_FLOOR);
    }

    @Test
    void theDefaultCapIs64TimesTheMarkAtLeastTheFloor() {
        assertEquals(16 * MIB, RelayHub.defaultHubCap(RelayHub.MIN_HIGH_WATER), "16 MiB at the 64 KiB mark, not 4 MiB");
        assertEquals(16 * MIB, RelayHub.defaultHubCap(128 * KIB), "the floor below 256 KiB");
        assertEquals(16 * MIB - 64, 64 * (256 * KIB - 1), "64 times a mark just below 256 KiB is under the floor");
        assertEquals(16 * MIB, RelayHub.defaultHubCap(256 * KIB - 1), "the floor just below 256 KiB");
        assertEquals(16 * MIB, RelayHub.defaultHubCap(256 * KIB), "both rules give 16 MiB at 256 KiB");
        assertEquals(16 * MIB + 64, RelayHub.defaultHubCap(256 * KIB + 1), "64 times the mark above 256 KiB");
        assertEquals(64 * MIB, RelayHub.defaultHubCap(RelayHub.DEFAULT_HIGH_WATER), "64 MiB at the default 1 MiB mark");
        assertEquals(64 * 4 * MIB, RelayHub.defaultHubCap(4 * MIB));
    }

    /** The constructors a deployment uses ({@code P2pService}) take the default cap, at the floor and above it. */
    @Test
    void theHubClosesAReceiverAtTheDefaultCapAndNotBelowIt() {
        for (long mark : new long[]{RelayHub.MIN_HIGH_WATER, RelayHub.DEFAULT_HIGH_WATER}) {
            long cap = RelayHub.defaultHubCap(mark);
            assertEquals(0, closedAt(new RelayHub(Set.of(), mark), cap - 1), "below the cap, mark " + mark);
            assertEquals(1, closedAt(new RelayHub(Set.of(), mark), cap), "at the cap, mark " + mark);
            assertEquals(1, closedAt(new RelayHub(Set.of(), mark, RelayHub.DEFAULT_SOCKET_BUFFER_BYTES), cap),
                    "at the cap, mark " + mark + ", socket buffer given");
        }
        assertEquals(0, closedAt(new RelayHub(Set.of(), RelayHub.MIN_HIGH_WATER), 8 * MIB),
                "twice the 4 MiB that was the cap at the 64 KiB mark before the floor");
        assertEquals(0, closedAt(new RelayHub(Set.of()), 32 * MIB), "twice the floor, under 64 MiB at the 1 MiB mark");
    }

    /**
     * Tracks two receivers holding {@code total} bytes together on {@code hub}, the first more than half of it, and
     * runs the cap's eviction once: the number of receiver connections it closed (the first one, if any).
     */
    private static int closedAt(RelayHub hub, long total) {
        EmbeddedChannel probe = receiver(1);
        long overhead = RelayHub.pending(probe) - 1;   // the outbound buffer counts each entry's overhead too
        probe.finishAndReleaseAll();
        EmbeddedChannel larger = receiver(total / 2 + 1 - overhead);
        EmbeddedChannel smaller = receiver(total - RelayHub.pending(larger) - overhead);
        hub.track(larger);
        hub.track(smaller);
        assertEquals(total, hub.bufferedBytes(), "the receivers hold what the test asked for");
        hub.closeLargestReceivers();
        int closed = hub.connectionsClosedForBuffer();
        assertEquals(closed == 1, !larger.isOpen(), "the receiver holding the most is the one closed");
        assertTrue(smaller.isOpen(), "the other receiver is kept");
        larger.finishAndReleaseAll();
        smaller.finishAndReleaseAll();
        return closed;
    }

    private static EmbeddedChannel receiver(long bytes) {
        EmbeddedChannel ch = new EmbeddedChannel();
        ch.write(Unpooled.wrappedBuffer(BYTES, 0, (int) bytes));   // not flushed: it stays in the outbound buffer
        return ch;
    }
}
