package org.cqels.p2p.relay;

import org.cqels.p2p.relay.RelayHub.Drain;
import org.cqels.p2p.relay.RelayHub.DrainWatch;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The drain rule's notion of progress ({@link DrainWatch#tick}) with a fake clock: a new minimum of the receiver
 * connection's pending bytes restarts the limit, an equal or higher figure does not, zero ends the watch, and no new
 * minimum for the limit closes the connection.
 */
class RelayHubDrainWatchTest {

    private static final long LIMIT = TimeUnit.MILLISECONDS.toNanos(RelayHub.DEFAULT_DRAIN_STALL_MS);

    @Test
    void aNewMinimumRestartsTheLimit() {
        DrainWatch w = new DrainWatch(1_000_000, 0, LIMIT);
        assertEquals(Drain.CONTINUE, w.tick(999_999, LIMIT - 1));
        assertEquals(Drain.CONTINUE, w.tick(999_999, LIMIT + 1_000), "past the first limit, inside the restarted one");
        assertEquals(Drain.CONTINUE, w.tick(999_999, 2 * LIMIT - 2));
        assertEquals(Drain.CLOSE, w.tick(999_999, 2 * LIMIT - 1), "the restarted limit runs out");
    }

    @Test
    void anEqualOrHigherFigureIsNoProgress() {
        DrainWatch w = new DrainWatch(1_000_000, 0, LIMIT);
        assertEquals(Drain.CONTINUE, w.tick(1_000_000, LIMIT / 4), "equal");
        assertEquals(Drain.CONTINUE, w.tick(1_000_218, LIMIT / 2), "a PONG queued for the receiver");
        assertEquals(Drain.CONTINUE, w.tick(1_000_000, LIMIT - 1), "back to the minimum, not below it");
        assertEquals(Drain.CLOSE, w.tick(1_000_218, LIMIT), "none of them restarted the limit");
    }

    @Test
    void zeroEndsTheWatch() {
        assertEquals(Drain.END, new DrainWatch(1_000_000, 0, LIMIT).tick(0, 1));
        assertEquals(Drain.END, new DrainWatch(1_000_000, 0, LIMIT).tick(0, 10 * LIMIT), "even past the limit");
    }

    @Test
    void noNewMinimumForTheLimitCloses() {
        DrainWatch w = new DrainWatch(1_000_000, 5, LIMIT);
        assertEquals(Drain.CONTINUE, w.tick(1_000_000, 5 + LIMIT - 1));
        assertEquals(Drain.CLOSE, w.tick(1_000_000, 5 + LIMIT));
    }
}
