package org.cqels.p2p.liveview.feed;

import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.stream.GraphStreamElement;
import org.cqels.stream.RDFStreamElement;
import org.cqels.stream.StreamElement;
import org.eclipse.rdf4j.model.Statement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * Feeds live-view exports from engine streams: each fed export taps its engine stream with
 * {@link DataStream#subscribe}, and one daemon thread, {@code cqels-p2p-lv-feed}, turns every element into one
 * observation of the export.
 *
 * <p><b>When the tap attaches.</b> Only after the engine has started ({@link #attach}, which {@code P2pPlugin}
 * calls from {@code onEngineStarted}, or from {@code initialize} when the engine already runs). Before
 * {@code engine.start()} a tap would be the stream sink's only subscriber: it would take every element pushed
 * before start away from the engine, and its disposal would terminate the stream. An element pushed before the
 * tap attaches (on the stdio transport a tool call can run before {@code engine.start()}) reaches the engine's
 * queries but is not exported. A fed stream that does not exist at attach is created ({@code getOrCreateStream}):
 * the export entry declares it. A fed stream that is removed ({@code removeStream}), or that ends (completes or
 * fails) while it is still the engine's stream of that name, leaves the feed {@code detached}: the feeder never
 * subscribes to an ended stream again. It polls about once a second with {@code getStream} and re-attaches when
 * that returns a different stream of that name (as after {@code removeStream} and {@code createStream}); it never
 * re-creates one.
 *
 * <p><b>The tap never stalls the engine.</b> It runs inside {@code DataStream.push} and only offers the element to a
 * bounded queue ({@code CQELS_P2P_LV_FEED_QUEUE}); it never blocks and never throws (a throw would cancel the
 * subscription). A full queue drops the whole element and counts it {@code dropped}; the feeder logs a warning with
 * the count, at most once every {@code DROP_WARN_MS}. Subscribers are not told: a fresh snapshot would hold only
 * what they already have, since a dropped element was never exported.
 *
 * <p><b>Mapping.</b> The statements of an {@link RDFStreamElement} or a {@link GraphStreamElement} become one
 * {@code insert(obs, eventTime, statements)}: {@code obs} is a decimal sequence number of this generation and
 * {@code eventTime} the element's own timestamp, never re-stamped. No frontier is asserted: a tap sees no
 * punctuation, and the export's frontier follows its event times. The tap reads the raw stream, before stream
 * processors, so statements a processor derives are not exported. Another element kind, and an element the
 * exporter refuses ({@code IllegalArgumentException}: a {@code cqels://} graph, an oversized body), is skipped and
 * counted {@code rejected}. So is an element whose insert fails for another reason (a {@code RuntimeException},
 * such as a policy read of the store that fails inside {@code ExportHandle.insert}); the first such failure is
 * logged at WARN and later ones at DEBUG until an insert succeeds (a refusal in between does not reset this), and
 * the next element is written as usual. Such an insert may already have withdrawn the oldest observations to make
 * room. The sequence number is taken before the insert, so the next element never reuses it. The feeder writes at
 * most {@code MAX_PER_PASS} elements of a feed per pass, so a feed whose queue never empties does not starve the
 * others or the re-attach poll.
 *
 * <p><b>Retention.</b> The exporter refuses an insert past {@code CQELS_P2P_LV_MAX_EXPORT_RECORDS} or
 * {@code _MAX_EXPORT_BYTES} and never evicts, so the feed keeps a sliding window itself: before each insert it
 * withdraws its oldest observations (in insertion order) while the export is at either cap. After an insert it
 * withdraws every held observation, wherever it sits, whose event time is more than {@code retainMs} behind the
 * newest event time of an element it has inserted, taken no later than the wall clock (an element dated in the
 * future is kept, but does not move the cut-off past now; so event times are read as epoch milliseconds, and the
 * export's frontier still follows the largest of them); a late element is inserted (so a consumer's stream
 * matches the source stream) and withdrawn at once if it is itself past that cut-off. An element the exporter
 * refuses on its own ({@code ExportHandle.checkInsertable}) is checked before anything is withdrawn and changes
 * nothing.
 * Withdrawals are counted {@code withdrawn}.
 *
 * <p><b>Stop.</b> {@link #close} disposes the taps, then stops the feeder (bounded, without interrupting it: it
 * may be inside a policy read of the store); what is still queued is dropped and counted. It runs before the
 * exporter closes.
 */
public final class StreamFeed implements AutoCloseable {

    private static final Logger logger = LoggerFactory.getLogger(StreamFeed.class);
    private static final long REATTACH_MS = 1_000;
    private static final long PARK_MS = 100;
    private static final long STOP_TIMEOUT_MS = 10_000;
    private static final long DROP_WARN_MS = 10_000;
    /** Elements one feed writes per pass of the feeder, so that every feed and the re-attach poll get a turn. */
    static final int MAX_PER_PASS = 256;

    /** States reported in {@code p2p_status}. */
    public static final String WAITING = "waiting-for-engine";
    public static final String ATTACHED = "attached";
    public static final String DETACHED = "detached";
    public static final String STOPPED = "stopped";

    /**
     * One fed export.
     *
     * @param handle   the export it writes
     * @param stream   the engine stream it taps
     * @param retainMs withdraw observations more than this far behind the newest event time; 0 keeps them until a
     *                 cap
     */
    public record Spec(LiveViewExporter.ExportHandle handle, String stream, long retainMs) {
    }

    /** One feed's counters, as {@code p2p_status} reports them. */
    public record Status(String stream, String state, long fed, long dropped, long rejected, long withdrawn) {
    }

    /** One observation the feed holds in the export: ordered by event time, then by arrival. */
    private record Held(String obs, long seq, long t) implements Comparable<Held> {
        @Override
        public int compareTo(Held o) {
            int c = Long.compare(t, o.t);
            return c != 0 ? c : Long.compare(seq, o.seq);
        }
    }

    private final CQELSEngine engine;
    private final int maxRecords;
    private final long maxBytes;
    private final List<Fed> feeds = new ArrayList<>();
    private final AtomicBoolean attached = new AtomicBoolean();
    private volatile boolean closing;
    private volatile Thread feeder;
    private volatile Runnable elementProbe;
    private volatile LongSupplier clock = System::currentTimeMillis;
    private final AtomicLong subscriptions = new AtomicLong();
    private final AtomicLong dropWarnings = new AtomicLong();

    /**
     * @param maxRecords    the export's record cap ({@code CQELS_P2P_LV_MAX_EXPORT_RECORDS})
     * @param maxBytes      the export's body-byte cap ({@code CQELS_P2P_LV_MAX_EXPORT_BYTES})
     * @param queueCapacity elements one feed queues for the feeder ({@code CQELS_P2P_LV_FEED_QUEUE})
     */
    public StreamFeed(CQELSEngine engine, List<Spec> specs, int maxRecords, long maxBytes, int queueCapacity) {
        this.engine = engine;
        this.maxRecords = maxRecords;
        this.maxBytes = maxBytes;
        for (Spec spec : specs) {
            feeds.add(new Fed(spec, queueCapacity));
        }
    }

    /**
     * Attach every tap and start the feeder. Call only once the engine has started; idempotent.
     */
    public void attach() {
        if (closing || !attached.compareAndSet(false, true)) {
            return;
        }
        for (Fed f : feeds) {
            try {
                f.attachTo(engine.getOrCreateStream(f.spec.stream()));
            } catch (RuntimeException e) {
                f.state = DETACHED;
                logger.warn("cqels-p2p live-view feed could not declare engine stream {} — re-attaching if it "
                        + "appears", f.spec.stream(), e);
            }
        }
        Thread t = new Thread(this::run, "cqels-p2p-lv-feed");
        t.setDaemon(true);
        feeder = t;
        t.start();
    }

    /** The counters of the feed of exported stream {@code streamIri}, or {@code null} if it is not fed. */
    public Status status(String streamIri) {
        for (Fed f : feeds) {
            if (f.spec.handle().source().stream().equals(streamIri)) {
                return new Status(f.spec.stream(), f.state, f.fed.get(), f.dropped.get(), f.rejected.get(),
                        f.withdrawn.get());
            }
        }
        return null;
    }

    /** For tests: whether the feeder thread is running. */
    public boolean feederAlive() {
        Thread t = feeder;
        return t != null && t.isAlive();
    }

    /** For tests: the elements the taps have queued for the feeder and it has not taken yet. */
    public int queued() {
        int n = 0;
        for (Fed f : feeds) {
            n += f.queue.size();
        }
        return n;
    }

    /** For tests: how many times a tap has been subscribed to an engine stream. */
    public long subscriptions() {
        return subscriptions.get();
    }

    /** For tests: how many times a feed has logged that it dropped elements. */
    public long dropWarnings() {
        return dropWarnings.get();
    }

    /** For tests: the wall clock, in epoch milliseconds, that caps retention and paces the drop warning. */
    public void setClock(LongSupplier clock) {
        this.clock = clock;
    }

    /** For tests: runs on the feeder before each element is written; {@code null} for none. */
    public void setElementProbe(Runnable probe) {
        this.elementProbe = probe;
    }

    /**
     * Dispose every tap, then stop the feeder: it finishes the element it is writing, counts what is still queued
     * as dropped, and ends. Bounded, and the feeder is never interrupted.
     *
     * @throws IllegalStateException if the feeder did not stop in time (close stays retryable)
     */
    @Override
    public void close() throws InterruptedException {
        closing = true;
        for (Fed f : feeds) {
            f.detach();
        }
        Thread t = feeder;
        if (t != null) {
            LockSupport.unpark(t);
            t.join(STOP_TIMEOUT_MS);   // never interrupted: it may be inside a policy read (see LiveViewExporter.close)
            if (t.isAlive()) {
                throw new IllegalStateException("cqels-p2p-lv-feed did not stop within " + STOP_TIMEOUT_MS + " ms");
            }
        }
        for (Fed f : feeds) {
            f.dropRemainder();
            f.state = STOPPED;
        }
    }

    private void run() {
        long nextPoll = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REATTACH_MS);
        while (!closing) {
            try {
                boolean worked = false;
                for (Fed f : feeds) {
                    worked |= f.drain();
                }
                if (System.nanoTime() - nextPoll >= 0) {
                    nextPoll = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REATTACH_MS);
                    for (Fed f : feeds) {
                        f.reattach();
                    }
                }
                if (!worked) {
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(PARK_MS));
                }
            } catch (Throwable e) {   // the feeder never dies: one bad element must not stop every feed
                logger.warn("cqels-p2p live-view feeder failed — continuing", e);
            }
        }
        for (Fed f : feeds) {
            f.dropRemainder();
        }
    }

    /** One fed export: its tap, queue, window and counters. */
    private final class Fed {
        private final Spec spec;
        private final ArrayBlockingQueue<StreamElement> queue;
        private final Consumer<StreamElement> tap;
        private final LinkedHashMap<String, Held> held = new LinkedHashMap<>();   // insertion order; feeder only
        private final TreeSet<Held> byTime = new TreeSet<>();                     // event-time order; feeder only
        private final AtomicLong fed = new AtomicLong();
        private final AtomicLong dropped = new AtomicLong();
        private final AtomicLong rejected = new AtomicLong();
        private final AtomicLong withdrawn = new AtomicLong();
        private volatile String state = WAITING;
        private volatile Disposable subscription;
        private volatile DataStream source;
        private long seq;                      // feeder thread only
        private long newest = Long.MIN_VALUE;  // feeder thread only
        private boolean failing;               // feeder thread only: the last insert failed (not a refusal)
        private long warnedDropped;            // feeder thread only: dropped as of the last warning
        private long warnedAt;                 // feeder thread only: the clock at the last warning

        Fed(Spec spec, int capacity) {
            this.spec = spec;
            this.queue = new ArrayBlockingQueue<>(capacity);
            this.tap = element -> {
                try {   // inside DataStream.push: never block, never throw
                    if (queue.offer(element)) {
                        Thread t = feeder;
                        if (t != null) {
                            LockSupport.unpark(t);
                        }
                    } else {
                        dropped.incrementAndGet();
                    }
                } catch (Throwable ignored) {
                    // nothing may escape into the engine's push
                }
            };
        }

        /** Engine start or feeder thread: subscribe the tap to {@code stream}. */
        synchronized void attachTo(DataStream stream) {
            if (closing) {
                return;
            }
            Disposable old = subscription;
            if (old != null) {
                old.dispose();
            }
            source = stream;
            subscription = stream.subscribe(tap);
            subscriptions.incrementAndGet();
            state = ATTACHED;
        }

        /**
         * Feeder thread, about once a second: follow a removed, ended or re-created stream, never creating one. A
         * tap that ended while its stream is still the engine's stream of that name means that stream has
         * terminated: it is not subscribed to again, and the feed stays {@code detached} until {@code getStream}
         * returns a different stream.
         */
        void reattach() {
            if (!engine.isRunning()) {
                return;   // never tap a stream before (or after) the engine runs
            }
            DataStream current = engine.getStream(spec.stream());
            Disposable s = subscription;
            if (current == null) {
                if (source != null || state == ATTACHED) {
                    synchronized (this) {
                        if (subscription != null) {
                            subscription.dispose();
                        }
                        subscription = null;
                        source = null;
                        if (!closing) {
                            state = DETACHED;
                        }
                    }
                }
                return;
            }
            if (current != source || s == null) {
                attachTo(current);
            } else if (s.isDisposed() && state == ATTACHED) {
                synchronized (this) {
                    if (!closing && subscription == s) {
                        state = DETACHED;
                        logger.warn("cqels-p2p live-view feed: engine stream {} ended without being removed — "
                                + "detached until a stream of that name is created again", spec.stream());
                    }
                }
            }
        }

        synchronized void detach() {
            Disposable s = subscription;
            if (s != null) {
                s.dispose();
            }
            subscription = null;
        }

        /** Feeder thread: write every queued element; then, after an overflow, log a warning (rate-limited). */
        boolean drain() {
            boolean worked = false;
            StreamElement element;
            int n = 0;
            while (!closing && n < MAX_PER_PASS && (element = queue.poll()) != null) {
                worked = true;
                n++;
                write(element);
            }
            long d = dropped.get();
            long now = clock.getAsLong();
            if (d > warnedDropped && (warnedDropped == 0 || now - warnedAt >= DROP_WARN_MS || now < warnedAt)) {
                logger.warn("cqels-p2p live-view feed of {} dropped {} element(s), {} in all: its queue "
                        + "(CQELS_P2P_LV_FEED_QUEUE) was full — they are not exported", spec.stream(),
                        d - warnedDropped, d);
                warnedDropped = d;
                warnedAt = now;
                dropWarnings.incrementAndGet();
            }
            return worked;
        }

        private void write(StreamElement element) {
            Runnable probe = elementProbe;
            if (probe != null) {
                probe.run();
            }
            Collection<Statement> statements;
            if (element instanceof RDFStreamElement rdf) {
                statements = List.of(rdf.asStatement());
            } else if (element instanceof GraphStreamElement graph) {
                statements = graph.getStatements();
            } else {
                rejected.incrementAndGet();
                return;
            }
            LiveViewExporter.ExportHandle h = spec.handle();
            long t = element.getTimestamp();
            try {
                // an element the exporter refuses on its own changes nothing: no withdrawal, no newest, no seq
                int bound = h.checkInsertable(statements);
                while (!held.isEmpty() && (h.records() >= maxRecords || h.bytes() + bound > maxBytes)) {
                    withdraw(held.values().iterator().next());   // the caps evict in insertion order
                }
                // taken before the insert: an insert that commits and then throws leaves no id for the next to reuse
                String obs = Long.toString(++seq);
                h.insert(obs, t, statements);
                failing = false;
                Held in = new Held(obs, seq, t);
                held.put(obs, in);
                byTime.add(in);
                fed.incrementAndGet();
                // never ahead of the wall clock: one element dated in the future must not withdraw the window
                newest = Math.max(newest, Math.min(t, clock.getAsLong()));
                if (spec.retainMs() > 0) {   // by event time, wherever the record sits
                    while (!byTime.isEmpty() && newest - byTime.first().t() > spec.retainMs()) {
                        withdraw(byTime.first());
                    }
                }
            } catch (IllegalArgumentException e) {
                rejected.incrementAndGet();
                logger.debug("cqels-p2p live-view feed of {} skipped an element the exporter refused",
                        spec.stream(), e);
            } catch (RuntimeException e) {   // not a refusal (e.g. a failed policy read): counted, the pass goes on
                rejected.incrementAndGet();
                if (!failing) {
                    failing = true;
                    logger.warn("cqels-p2p live-view feed of {} could not insert an element — counted rejected; "
                            + "further failures until an insert succeeds are logged at DEBUG", spec.stream(), e);
                } else {
                    logger.debug("cqels-p2p live-view feed of {} could not insert an element", spec.stream(), e);
                }
            }
        }

        private void withdraw(Held x) {
            spec.handle().withdraw(x.obs());
            held.remove(x.obs());
            byTime.remove(x);
            withdrawn.incrementAndGet();
        }

        /** After the feeder stopped: what is still queued is dropped and counted. */
        void dropRemainder() {
            int n = queue.size();
            queue.clear();
            dropped.addAndGet(n);
        }
    }
}
