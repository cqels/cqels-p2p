package org.cqels.p2p.relay;

import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The hub-wide cap ({@code closeLargestReceivers} in {@code RelayHub.java}) called from two sender loops at once:
 * each eviction decides on the total the earlier ones left, so a second caller that saw the cap before the first
 * caller's eviction does not close another receiver connection once the total is below the cap. The same holds
 * when the other caller is the drain watch's mark ({@code drainTick}).
 */
class RelayHubCapEvictionTest {

    /**
     * A receiver connection with {@code bytes} pending in its outbound buffer. A close only counts the call (its
     * pipeline does not pass it on), so the connection keeps its pending bytes and the test sees which connections
     * the hub chose. Its first {@code isOpen()} on {@code holdThread} waits until another caller closes it or
     * {@code waiter} is waiting for a lock: that is the moment between a caller's reading of the total and its choice
     * of a victim.
     */
    private static final class Receiver extends EmbeddedChannel {
        final AtomicInteger closes;
        volatile Thread holdThread;
        volatile Thread waiter;
        final CountDownLatch holding = new CountDownLatch(1);
        private boolean held;

        Receiver(int bytes) {
            this(bytes, new AtomicInteger());
        }

        private Receiver(int bytes, AtomicInteger closes) {
            super(new ChannelOutboundHandlerAdapter() {
                @Override
                public void close(ChannelHandlerContext ctx, ChannelPromise promise) {
                    closes.incrementAndGet();
                    promise.setSuccess();
                }
            });
            this.closes = closes;
            write(Unpooled.wrappedBuffer(new byte[bytes]));   // not flushed: it stays in the outbound buffer
        }

        @Override
        public boolean isOpen() {
            if (Thread.currentThread() == holdThread && !held) {
                held = true;
                holding.countDown();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (closes.get() == 0 && !waitingForALock(waiter) && System.nanoTime() < deadline) {
                    Thread.onSpinWait();
                }
            }
            return super.isOpen();
        }
    }

    private static boolean waitingForALock(Thread t) {
        if (t == null) {
            return false;
        }
        Thread.State s = t.getState();
        return s == Thread.State.BLOCKED || s == Thread.State.WAITING || s == Thread.State.TIMED_WAITING;
    }

    @Test
    @Timeout(30)
    void aSecondCallerAtTheCapDecidesOnTheTotalTheFirstOneLeft() throws Exception {
        Receiver largest = new Receiver(80);
        Receiver other = new Receiver(30);
        // the outbound buffer counts each entry's overhead too: the cap is what the two hold together
        long cap = RelayHub.pending(largest) + RelayHub.pending(other);
        RelayHub hub = new RelayHub(Set.of(), 4, 8, 1_000, 2, cap, 1_000, 1_000);
        hub.track(largest);
        hub.track(other);
        assertEquals(cap, hub.bufferedBytes(), "at the cap; either connection alone is below it");

        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread second = new Thread(() -> run(hub, failure), "second-sender-loop");
        Thread first = new Thread(() -> run(hub, failure), "first-sender-loop");
        largest.holdThread = second;
        largest.waiter = first;
        second.start();
        assertTrue(largest.holding.await(10, TimeUnit.SECONDS), "the second caller read the total");
        first.start();
        first.join(TimeUnit.SECONDS.toMillis(15));
        second.join(TimeUnit.SECONDS.toMillis(15));
        assertFalse(first.isAlive(), "the first caller finished");
        assertFalse(second.isAlive(), "the second caller finished");
        assertNull(failure.get());

        assertEquals(1, largest.closes.get(), "the connection holding the most is closed once");
        assertEquals(0, other.closes.get(), "the total was below the cap after the first eviction");
        assertEquals(1, hub.connectionsClosedForBuffer());
    }

    @Test
    @Timeout(30)
    void aDrainWatchMarkDuringTheCapsChoiceLeavesTheOtherConnectionOpen() throws Exception {
        Receiver drained = new Receiver(80);
        Receiver other = new Receiver(30);
        long cap = RelayHub.pending(drained) + RelayHub.pending(other);
        RelayHub hub = new RelayHub(Set.of(), 4, 8, 1_000, 2, cap, 1_000, 1_000);
        hub.track(drained);
        hub.track(other);
        assertEquals(cap, hub.bufferedBytes(), "at the cap; either connection alone is below it");
        // a watch whose limit has run out: its next look closes the connection
        RelayHub.DrainWatch stalled = new RelayHub.DrainWatch(RelayHub.pending(drained),
                System.nanoTime() - TimeUnit.SECONDS.toNanos(1), 1);

        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread capLoop = new Thread(() -> run(hub, failure), "sender-loop-at-the-cap");
        Thread watch = new Thread(() -> {
            try {
                hub.drainTick(drained, stalled);
            } catch (Throwable t) {
                failure.compareAndSet(null, t);
            }
        }, "receiver-loop-drain-watch");
        drained.holdThread = capLoop;
        drained.waiter = watch;
        capLoop.start();
        assertTrue(drained.holding.await(10, TimeUnit.SECONDS), "the cap loop read the total");
        watch.start();
        watch.join(TimeUnit.SECONDS.toMillis(15));
        capLoop.join(TimeUnit.SECONDS.toMillis(15));
        assertFalse(watch.isAlive(), "the drain watch finished");
        assertFalse(capLoop.isAlive(), "the cap loop finished");
        assertNull(failure.get());

        assertEquals(1, drained.closes.get(), "the drained connection is closed once, by one of the two");
        assertEquals(0, other.closes.get(), "the total without the drained connection was below the cap");
        assertEquals(1, hub.connectionsClosedForBuffer());
    }

    private static void run(RelayHub hub, AtomicReference<Throwable> failure) {
        try {
            hub.closeLargestReceivers();
        } catch (Throwable t) {
            failure.compareAndSet(null, t);
        }
    }
}
