package org.cqels.p2p;

import org.cqels.engine.CQELSEngine;
import org.cqels.engine.DataStream;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.p2p.liveview.feed.StreamFeed;
import org.cqels.plugin.spi.PluginContext;
import org.cqels.plugin.spi.PluginTool;
import org.cqels.plugin.spi.StatementVisibility;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.Disposable;

import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * An export fed from an engine stream ({@code CQELS_P2P_LV_EXPORTS} entry
 * {@code <source>|<stream>|<profile>|stream:<engineStreamName>[|<retainMs>]}), between two plugins on loopback.
 * The relayed topology and the differential query test are in {@link P2pRelayPluginTest}.
 */
@Timeout(120)
class P2pExportFeedPluginTest {

    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final SourceRef SRC = new SourceRef("urn:example:source:yard-A", "urn:example:source:yard-A/hw");
    private static final String PROFILE = "urn:cqels:p2p:lv:profile:hw";
    private static final String FED = "yardObs";

    private final List<CQELSEngine> engines = new ArrayList<>();
    private final List<P2pPlugin> plugins = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception {
        for (int i = plugins.size() - 1; i >= 0; i--) {
            plugins.get(i).close();
        }
        engines.forEach(CQELSEngine::close);
    }

    private CQELSEngine engine(String id, boolean started) {
        CQELSEngine e = CQELSEngine.builder().id(id).withMemoryStore().build();
        if (started) {
            e.start();
        }
        engines.add(e);
        return e;
    }

    private P2pPlugin plugin(CQELSEngine engine, Map<String, String> extra) throws Exception {
        return plugin(engine, extra, PluginContext.empty());
    }

    private P2pPlugin plugin(CQELSEngine engine, Map<String, String> extra, PluginContext context) throws Exception {
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_ENABLED, "true",
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/0"));
        env.putAll(extra);
        P2pPlugin p = new P2pPlugin(env::get);
        p.initialize(engine, Map.of(), context);
        plugins.add(p);
        return p;
    }

    private static String fedExport(String feed) {
        return SRC.source() + "|" + SRC.stream() + "|" + PROFILE + "|" + feed;
    }

    private P2pPlugin consumer(P2pPlugin provider, boolean bridge) throws Exception {
        Map<String, String> env = new HashMap<>(Map.of(P2pConfig.ENV_LV_SUBSCRIBE,
                provider.service().dialableAddress() + "|" + SRC.source() + "|" + SRC.stream()));
        if (bridge) {
            env.put(P2pConfig.ENV_LV_ENGINE_BRIDGE, "true");
        }
        return plugin(engine("feed-consumer-" + plugins.size(), true), env);
    }

    private static String status(P2pPlugin p) {
        List<PluginTool> tools = new ArrayList<>();
        p.registerTools(tools::add);
        try {
            return tools.get(0).handler().handle(Map.of()).text();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Statement obs(int i) {
        return VF.createStatement(VF.createIRI("urn:obs:" + i), VF.createIRI("urn:p:result"), VF.createLiteral(i));
    }

    /** A statement in a {@code cqels://} graph: the exporter refuses it ({@code LvFrame.RESERVED_CONTEXT_PREFIX}). */
    private static Statement refused(int i) {
        return VF.createStatement(VF.createIRI("urn:obs:" + i), VF.createIRI("urn:p:result"), VF.createLiteral(i),
                VF.createIRI("cqels://reserved"));
    }

    /** Whether {@code condition} holds within {@code ms}; polls every 10 ms. */
    private static boolean within(long ms, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.sleep(10);
        }
        return true;
    }

    private static void await(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for " + what);
            }
            Thread.sleep(20);
        }
    }

    private static boolean caughtUp(LiveView view, LiveViewExporter.ExportHandle h) {
        LiveView.SourceState s = view.state().sources().get(SRC);
        return s != null && s.connection() == LiveView.Connection.LIVE && s.cursor() != null
                && s.cursor().gen().equals(h.gen()) && s.cursor().rev() == h.rev();
    }

    /** The values ({@code urn:p:result}) of the records the consumer's view holds. */
    private static Set<Integer> values(LiveView view) {
        return view.state().records().values().stream()
                .map(r -> Integer.parseInt(r.statements().get(0).getObject().stringValue()))
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static Set<Integer> range(int from, int to) {
        Set<Integer> s = new TreeSet<>();
        for (int i = from; i <= to; i++) {
            s.add(i);
        }
        return s;
    }

    // ── why the hook exists: the tap must not attach before engine.start() ──────────────────────────────────

    @Test
    void aTapAttachedBeforeStartTakesThePreStartElementsAwayFromTheEnginesQueries() throws Exception {
        CQELSEngine e = engine("feed-hazard-steal", false);
        DataStream s = e.getOrCreateStream("hz");
        List<Long> tapped = new CopyOnWriteArrayList<>();
        s.subscribe(el -> tapped.add(el.getTimestamp()));   // the sink's only subscriber until start
        s.push(obs(1), 1_000);
        e.start();
        List<String> rows = P2pRelayPluginTest.selectEvery(e, "hz");
        s.push(obs(2), 2_000);
        await(() -> rows.stream().anyMatch(r -> r.startsWith("urn:obs:2=")), "the query sees the post-start element");
        assertEquals(List.of(1_000L, 2_000L), tapped, "the early tap took both");
        assertTrue(rows.stream().noneMatch(r -> r.startsWith("urn:obs:1=")),
                "the engine never saw the pre-start element the early tap consumed: " + rows);
    }

    @Test
    void aTapDisposedBeforeStartTerminatesTheStream() throws Exception {
        CQELSEngine e = engine("feed-hazard-dispose", false);
        DataStream s = e.getOrCreateStream("hz");
        Disposable tap = s.subscribe(el -> { });
        tap.dispose();   // the only subscriber leaves: the sink terminates
        e.start();
        assertFalse(s.tryPush(new org.cqels.stream.RDFStreamElement(obs(1), 1_000)),
                "the stream is dead: an element pushed after start is refused");
    }

    @Test
    void theFeedAttachesInOnEngineStartedSoAPreStartElementReachesTheEngineButIsNotExported() throws Exception {
        CQELSEngine e = engine("feed-prod-order-pin", false);
        P2pPlugin p = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED)));
        assertTrue(status(p).contains("\"feed\":{\"stream\":\"" + FED + "\",\"state\":\"waiting-for-engine\""),
                status(p));
        assertNull(e.getStream(FED), "nothing is created or tapped before the engine starts");
        // what a stdio tool call can do before engine.start() (create_stream + push_stream_events)
        e.getOrCreateStream(FED).push(List.of(obs(1)), 1_000);
        e.start();
        p.onEngineStarted();
        p.onEngineStarted();   // idempotent
        LiveViewExporter.ExportHandle h = p.service().exporter().exports().get(0);
        List<String> rows = P2pRelayPluginTest.selectEvery(e, FED);   // registered after start, as clients do
        e.getStream(FED).push(List.of(obs(2)), 2_000);
        await(() -> rows.stream().anyMatch(r -> r.startsWith("urn:obs:1="))
                && rows.stream().anyMatch(r -> r.startsWith("urn:obs:2=")), "the query sees both elements: " + rows);
        await(() -> h.records() == 1, "the post-start element exported");
        Thread.sleep(300);
        assertEquals(1, h.records(), "the pre-start element is not exported (accepted and documented)");
        assertTrue(status(p).contains("\"state\":\"attached\",\"fed\":1,"), status(p));
    }

    @Test
    void productionStartOrderFeedsAConsumerAfterTheHook() throws Exception {
        CQELSEngine e = engine("feed-prod-order", false);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED)));
        e.start();
        provider.onEngineStarted();
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        List<String> onProvider = P2pRelayPluginTest.selectEvery(e, FED);

        P2pPlugin consumer = consumer(provider, true);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");
        CQELSEngine ce = engines.get(engines.size() - 1);
        List<Long> bridged = new CopyOnWriteArrayList<>();
        ce.getStream(LiveView.engineStreamName(SRC.stream())).subscribe(el -> bridged.add(el.getTimestamp()));
        List<Long> pushed = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            e.getStream(FED).push(obs(i), 10_000L + i);
            pushed.add(10_000L + i);
        }
        await(() -> bridged.size() == 50, "every element in the consumer's bridge stream");
        assertEquals(pushed, bridged);
        await(() -> onProvider.size() == 50, "the provider's own query sees every element");
    }

    // ── retention ─────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void pastTheRecordCapTheOldestAreWithdrawnOnTheConsumerTooAndALateSnapshotIsTheWindow() throws Exception {
        CQELSEngine e = engine("feed-cap", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED),
                "CQELS_P2P_LV_MAX_EXPORT_RECORDS", "5"));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin early = consumer(provider, false);
        LiveView earlyView = early.service().subscriber().view();
        await(() -> caughtUp(earlyView, h), "subscribed");
        for (int i = 1; i <= 12; i++) {
            e.getStream(FED).push(obs(i), 1_000L * i);
        }
        await(() -> h.rev() == 12 + 7 && caughtUp(earlyView, h), "12 inserts and 7 withdrawals reach the consumer");
        assertEquals(5, h.records());
        assertEquals(range(8, 12), values(earlyView), "the oldest observations were withdrawn on the consumer too");

        P2pPlugin late = consumer(provider, false);
        LiveView lateView = late.service().subscriber().view();
        await(() -> caughtUp(lateView, h), "the late subscriber's snapshot");
        assertEquals(range(8, 12), values(lateView), "a late snapshot holds exactly the retained window");
        assertTrue(status(provider).contains("\"fed\":12,\"dropped\":0,\"rejected\":0,\"withdrawn\":7}"),
                status(provider));
    }

    @Test
    void observationsOlderThanRetainMsAreWithdrawn() throws Exception {
        CQELSEngine e = engine("feed-retain", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED + "|1000")));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");
        long[] times = {1_000, 1_500, 2_000, 2_500, 3_100};
        for (int i = 0; i < times.length; i++) {
            e.getStream(FED).push(obs(i), times[i]);
        }
        // at 3100, 1000/1500/2000 are more than 1000 ms older than the newest event time; 2500 is not
        await(() -> h.rev() == 5 + 3 && caughtUp(view, h), "5 inserts and 3 withdrawals");
        assertEquals(Set.of(3, 4), values(view));
        assertTrue(status(provider).contains("\"withdrawn\":3}"), status(provider));
    }

    // ── overflow ──────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void withTheFeederHeldPushStaysFastAndDropsAreCountedWithoutAGap() throws Exception {
        CQELSEngine e = engine("feed-overflow", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED),
                P2pConfig.ENV_LV_FEED_QUEUE, "4"));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");

        StreamFeed feed = provider.service().feed();
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        feed.setElementProbe(() -> {
            held.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });
        DataStream s = e.getStream(FED);
        s.push(obs(1), 1_000);
        assertTrue(held.await(10, TimeUnit.SECONDS), "the feeder took element 1 and is held");
        long worst = 0;
        long start = System.nanoTime();
        for (int i = 2; i <= 50; i++) {
            long t0 = System.nanoTime();
            s.push(obs(i), 1_000L + i);
            worst = Math.max(worst, System.nanoTime() - t0);
        }
        long total = System.nanoTime() - start;
        System.out.printf("feed overflow: 49 pushes with the feeder held took %.2f ms, the slowest %.3f ms%n",
                total / 1e6, worst / 1e6);
        assertTrue(worst < TimeUnit.MILLISECONDS.toNanos(200), "push never waits for the feeder: " + worst + " ns");
        assertTrue(status(provider).contains("\"dropped\":45,"), "4 queued, 45 dropped: " + status(provider));

        feed.setElementProbe(null);
        release.countDown();
        await(() -> h.records() == 5 && caughtUp(view, h), "the queue drains and the consumer has every record fed");
        LiveView.SourceState st = view.state().sources().get(SRC);
        assertEquals(0L, st.counters().getOrDefault("gaps", 0L), "a drop sends no GAP: " + st.counters());
        assertEquals(0L, st.counters().getOrDefault("resyncs", 0L), st.counters().toString());
        assertEquals(range(1, 5), values(view), "the view holds what was fed");
        String ps = status(provider);
        assertTrue(ps.contains("\"fed\":5,\"dropped\":45,"), ps);
        assertFalse(ps.contains("feed-overflow"), "no GAP feed-overflow sent: " + ps);
    }

    @Test
    void aDropIsWarnedAtOnceAndThenAtMostOnceEveryTenSeconds() throws Exception {
        CQELSEngine e = engine("feed-drop-warn", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED),
                P2pConfig.ENV_LV_FEED_QUEUE, "4"));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        StreamFeed feed = provider.service().feed();
        AtomicLong clock = new AtomicLong(1_700_000_000_000L);
        feed.setClock(clock::get);
        DataStream s = e.getStream(FED);

        overflow(feed, s, 1);   // 1 written, 2..5 queued, 6 dropped
        await(() -> h.records() == 5 && feed.dropWarnings() == 1, "the first drop is warned at once");
        overflow(feed, s, 7);   // 7 written, 8..11 queued, 12 dropped
        await(() -> h.records() == 10, status(provider));
        Thread.sleep(300);      // several feeder passes
        assertEquals(1, feed.dropWarnings(), "a drop within 10 s of the last warning is not warned yet");
        clock.addAndGet(10_000);
        await(() -> feed.dropWarnings() == 2, "warned once 10 s have passed");
        assertTrue(status(provider).contains("\"fed\":10,\"dropped\":2,"), status(provider));
    }

    /** Hold the feeder on element {@code from}, push five more behind it into a queue of four, then release it. */
    private static void overflow(StreamFeed feed, DataStream s, int from) throws InterruptedException {
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        feed.setElementProbe(() -> {
            held.countDown();
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        });
        s.push(obs(from), 1_000L + from);
        assertTrue(held.await(10, TimeUnit.SECONDS), "the feeder took element " + from + " and is held");
        for (int i = from + 1; i <= from + 5; i++) {
            s.push(obs(i), 1_000L + i);
        }
        feed.setElementProbe(null);
        release.countDown();
    }

    // ── stream lifecycle ──────────────────────────────────────────────────────────────────────────────────

    @Test
    void aRemovedFedStreamIsNotRecreatedAndTheFeedReattachesWhenItReappears() throws Exception {
        CQELSEngine e = engine("feed-remove", true);
        P2pPlugin p = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED)));
        LiveViewExporter.ExportHandle h = p.service().exporter().exports().get(0);
        e.getStream(FED).push(obs(1), 1_000);
        await(() -> h.records() == 1, "first element exported");

        assertTrue(e.removeStream(FED));
        await(() -> status(p).contains("\"state\":\"detached\""), "the feed notices the removal");
        Thread.sleep(2_500);   // more than two re-attach polls
        assertNull(e.getStream(FED), "the feed never re-creates a removed stream");

        DataStream again = e.createStream(FED);
        await(() -> status(p).contains("\"state\":\"attached\""), "the feed re-attaches to the new stream");
        again.push(obs(2), 2_000);
        await(() -> h.records() == 2, "the re-created stream is fed");
        assertTrue(status(p).contains("\"fed\":2,"), status(p));
    }

    // ── a refused element changes nothing ──────────────────────────────────────────────

    @Test
    void anElementTheExporterRefusesWithdrawsNothingAtTheRecordCap() throws Exception {
        CQELSEngine e = engine("feed-refused-cap", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED),
                "CQELS_P2P_LV_MAX_EXPORT_RECORDS", "3"));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        for (int i = 1; i <= 3; i++) {
            e.getStream(FED).push(obs(i), 1_000L * i);
        }
        await(() -> h.records() == 3 && caughtUp(view, h), "the window is full");
        long rev = h.rev();
        e.getStream(FED).push(List.of(refused(4)), 4_000);
        e.getStream(FED).push(List.of(VF.createStatement(VF.createIRI("urn:obs:5"), VF.createIRI("urn:p:result"),
                VF.createTriple(VF.createIRI("urn:a"), VF.createIRI("urn:b"), VF.createLiteral(5)))), 4_100);
        e.getStream(FED).push(List.of(VF.createStatement(VF.createIRI("urn:obs:6"), VF.createIRI("urn:p:result"),
                VF.createLiteral("6", "ar--rtl"))), 4_200);
        await(() -> status(provider).contains("\"rejected\":3,"), "every refusal is counted: " + status(provider));
        assertEquals(3, h.records(), "a refused element withdraws nothing");
        assertEquals(rev, h.rev(), "and consumes no revision");
        assertTrue(status(provider).contains("\"fed\":3,\"dropped\":0,\"rejected\":3,\"withdrawn\":0}"),
                status(provider));
        assertEquals(range(1, 3), values(view));
    }

    @Test
    void aRefusedElementWithAFarFutureTimeDoesNotEmptyTheRetainWindow() throws Exception {
        CQELSEngine e = engine("feed-refused-retain", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED + "|1000")));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");
        e.getStream(FED).push(obs(0), 1_000);
        e.getStream(FED).push(List.of(refused(1)), 900_000);
        e.getStream(FED).push(obs(2), 1_500);
        await(() -> status(provider).contains("\"fed\":2,\"dropped\":0,\"rejected\":1,"), status(provider));
        await(() -> caughtUp(view, h), "the consumer follows");
        assertEquals(Set.of(0, 2), values(view), "the valid elements around the refused one are all kept");
        assertTrue(status(provider).contains("\"withdrawn\":0}"), status(provider));
    }

    // ── retainMs is by event time, wherever the record sits (finding 2) ──────────────────────────────────────

    @Test
    void retainMsWithdrawsByEventTimeWhereverTheRecordSitsAndALateElementIsInsertedThenWithdrawn() throws Exception {
        CQELSEngine e = engine("feed-retain-late", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED + "|1000")));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, true);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");
        CQELSEngine ce = engines.get(engines.size() - 1);
        List<Long> bridged = new CopyOnWriteArrayList<>();
        ce.getStream(LiveView.engineStreamName(SRC.stream())).subscribe(el -> bridged.add(el.getTimestamp()));

        e.getStream(FED).push(obs(0), 3_000);
        e.getStream(FED).push(obs(1), 1_000);   // late: 2000 ms behind the newest
        e.getStream(FED).push(obs(2), 3_500);
        await(() -> h.rev() == 3 + 1 && caughtUp(view, h), "3 inserts and 1 withdrawal");
        assertEquals(2, h.records());
        assertEquals(Set.of(0, 2), values(view), "the 3000 and 3500 records, not the 1000 one");
        assertEquals(List.of(3_000L, 1_000L, 3_500L), bridged,
                "the late element still reached the consumer's stream, as the provider's stream carries it");
        assertTrue(status(provider).contains("\"fed\":3,\"dropped\":0,\"rejected\":0,\"withdrawn\":1}"),
                status(provider));
    }

    @Test
    void aRecordLeftBehindInTheMiddleOfTheWindowIsWithdrawnWhenItFallsPastRetainMs() throws Exception {
        CQELSEngine e = engine("feed-retain-middle", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED + "|1000")));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");
        // arrival order 5000, 4600, 6000: the head (5000) is within 1000 of 6000, the middle (4600) is not
        e.getStream(FED).push(obs(0), 5_000);
        e.getStream(FED).push(obs(1), 4_600);
        e.getStream(FED).push(obs(2), 6_000);
        await(() -> h.rev() == 3 + 1 && caughtUp(view, h), "3 inserts and 1 withdrawal");
        assertEquals(Set.of(0, 2), values(view));
    }

    // ── one busy feed does not starve the others (finding 3) ─────────────────────────────────────────────────

    @Test
    void aFeedWhoseQueueNeverEmptiesDoesNotStarveTheOtherFeeds() throws Exception {
        CQELSEngine e = engine("feed-starve", true);
        String a = "urn:example:source:yard-A/a";
        String b = "urn:example:source:yard-A/b";
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS,
                SRC.source() + "|" + a + "|" + PROFILE + "|stream:busyA,"
                        + SRC.source() + "|" + b + "|" + PROFILE + "|stream:quietB"));
        StreamFeed feed = provider.service().feed();
        feed.setElementProbe(() -> LockSupport.parkNanos(300_000));   // the feeder is slower than the pusher
        DataStream busy = e.getStream("busyA");
        AtomicBoolean stop = new AtomicBoolean();
        Thread pusher = new Thread(() -> {
            long t = 0;
            while (!stop.get()) {
                busy.push(obs((int) (t % 1000)), t++);
                LockSupport.parkNanos(20_000);
            }
        }, "test-busy-pusher");
        pusher.setDaemon(true);
        pusher.start();
        try {
            await(() -> feed.status(a).fed() > 100, "the busy feed is being served");
            e.getStream("quietB").push(obs(1), 1_000);
            boolean served = within(5_000, () -> feed.status(b).fed() == 1);
            assertTrue(pusher.isAlive() && !stop.get(), "the busy feed was still busy");
            assertTrue(served, "the quiet feed was served while the busy queue never emptied: " + feed.status(b));
        } finally {
            stop.set(true);
            pusher.join(10_000);
        }
    }

    // ── the byte cap (finding 7) ─────────────────────────────────────────────────────────────────────────────

    @Test
    void theFeedWithdrawsItsOldestBeforeAnInsertWouldPassTheByteCap() throws Exception {
        CQELSEngine probe = engine("feed-bytes-probe", true);
        P2pPlugin sizer = plugin(probe, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED)));
        int size = sizer.service().exporter().exports().get(0).bodyBytesBound(List.of(obs(10)));
        long cap = 3L * size + 1;   // three records of the largest body fit, a fourth never does
        CQELSEngine e = engine("feed-bytes", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED),
                "CQELS_P2P_LV_MAX_EXPORT_BYTES", Long.toString(cap)));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");
        for (int i = 1; i <= 10; i++) {
            int n = i;
            e.getStream(FED).push(obs(i), 1_000L * i);
            await(() -> status(provider).contains("\"fed\":" + n + ","), "element " + n + " fed");
            assertTrue(h.bytes() <= cap, "bytes " + h.bytes() + " never exceed the cap " + cap);
        }
        await(() -> caughtUp(view, h), "the consumer follows");
        assertEquals(3, h.records());
        assertEquals(range(8, 10), values(view), "the consumer's view follows the withdrawals");
        assertTrue(status(provider).contains("\"fed\":10,\"dropped\":0,\"rejected\":0,\"withdrawn\":7}"),
                status(provider));
    }

    @Test
    void anElementDatedAheadOfTheClockDoesNotEmptyTheRetainWindowAndIsWithdrawnOnceItFallsBehind()
            throws Exception {
        CQELSEngine e = engine("feed-future-retain", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED + "|60000")));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");
        long now = 1_700_000_000_000L;
        AtomicLong clock = new AtomicLong(now);
        provider.service().feed().setClock(clock::get);
        long ahead = now + TimeUnit.HOURS.toMillis(2);   // e.g. a time-zone offset bug
        DataStream s = e.getStream(FED);
        s.push(obs(0), now);
        s.push(obs(1), ahead);
        s.push(obs(2), now + 1);
        await(() -> status(provider).contains("\"fed\":3,") && caughtUp(view, h), status(provider));
        assertEquals(Set.of(0, 1, 2), values(view), "the retention clock never runs ahead of the wall clock");
        assertTrue(status(provider).contains("\"withdrawn\":0}"), status(provider));

        clock.set(ahead);   // real time reaches the element dated ahead: it is the newest and stays
        s.push(obs(3), ahead);
        await(() -> status(provider).contains("\"fed\":4,") && caughtUp(view, h), status(provider));
        assertEquals(Set.of(1, 3), values(view), "the elements 2 h behind are withdrawn");
        assertTrue(status(provider).contains("\"withdrawn\":2}"), status(provider));

        clock.set(ahead + 60_001);
        s.push(obs(4), ahead + 60_001);
        await(() -> status(provider).contains("\"fed\":5,") && caughtUp(view, h), status(provider));
        assertEquals(Set.of(4), values(view), "once it falls more than retainMs behind, it is withdrawn");
        assertTrue(status(provider).contains("\"withdrawn\":4}"), status(provider));
    }

    // ── the feed name (finding 4) ────────────────────────────────────────────────────────────────────────────

    @Test
    void aFeedInTheProfileFieldFailsStart() {
        CQELSEngine e = engine("feed-no-profile", true);
        for (String feed : List.of("stream:" + FED, "STREAM:" + FED, "stream:" + FED + "|60000",
                "stream:" + FED + "|60000|60000")) {
            IllegalArgumentException x = assertThrows(IllegalArgumentException.class, () -> plugin(e,
                    Map.of(P2pConfig.ENV_LV_EXPORTS, SRC.source() + "|" + SRC.stream() + "|" + feed)), feed);
            assertTrue(x.getMessage().contains("third field is the profile"), x.getMessage());
        }
    }

    @Test
    void aStreamSchemeProfileWithAFeedInTheFourthFieldStartsAndIsFed() throws Exception {
        CQELSEngine e = engine("feed-stream-profile", true);
        P2pPlugin p = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS,
                SRC.source() + "|" + SRC.stream() + "|stream:profile|stream:" + FED));
        LiveViewExporter.ExportHandle h = p.service().exporter().exports().get(0);
        assertTrue(status(p).contains("\"feed\":{\"stream\":\"" + FED + "\","), status(p));
        e.getStream(FED).push(obs(1), 1_000);
        await(() -> h.records() == 1, "an entry with its feed in the fourth field is fed, whatever its profile");
    }

    @Test
    void aFeedKindInAnotherCaseIsRefusedAsTheFeedNotAsTheProfile() {
        CQELSEngine e = engine("feed-kind-case", true);
        IllegalArgumentException x = assertThrows(IllegalArgumentException.class, () -> plugin(e,
                Map.of(P2pConfig.ENV_LV_EXPORTS,
                        SRC.source() + "|" + SRC.stream() + "|stream:profile|STREAM:" + FED)));
        assertTrue(x.getMessage().contains("feed is not stream:"), x.getMessage());
    }

    @Test
    void aSpaceAroundTheEngineStreamNameIsTrimmed() throws Exception {
        CQELSEngine e = engine("feed-trim", true);
        P2pPlugin p = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream: " + FED)));
        LiveViewExporter.ExportHandle h = p.service().exporter().exports().get(0);
        assertTrue(status(p).contains("\"feed\":{\"stream\":\"" + FED + "\","), status(p));
        e.getStream(FED).push(obs(1), 1_000);
        await(() -> h.records() == 1, "the trimmed name is the stream that feeds");
    }

    // ── an insert that fails for another reason ─────────────────────────────────

    @Test
    void anInsertThatFailsWithoutARefusalIsCountedRejectedAndTheNextElementIsExportedUnderAFreshId()
            throws Exception {
        AtomicBoolean storeDown = new AtomicBoolean(true);
        StatementVisibility seam = new StatementVisibility() {
            @Override
            public boolean enforcementActive() {
                return false;
            }

            @Override
            public Set<String> labelsOf(Statement statement) {
                return Set.of();
            }

            @Override
            public boolean visible(Set<String> labels, String role) {
                return true;
            }

            @Override
            public StatementVisibility snapshot() {
                // every policy read fails until the feeder's first one has: the exporter's ExportHandle.insert then
                // rethrows from its policy read (not an IllegalArgumentException), and no earlier successful read on
                // another thread can leave a cached policy that would spare the feeder's insert
                if (storeDown.get()) {
                    if (Thread.currentThread().getName().equals("cqels-p2p-lv-feed")) {
                        storeDown.set(false);
                    }
                    throw new IllegalStateException("the policy store cannot be read (test)");
                }
                return this;
            }
        };
        CQELSEngine e = engine("feed-insert-fails", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED)),
                PluginContext.of(seam));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        e.getStream(FED).push(obs(1), 1_000);
        e.getStream(FED).push(obs(2), 2_000);
        assertTrue(within(10_000, () -> h.records() == 1), "the element after the failed insert is exported");
        assertTrue(within(10_000, () -> status(provider).contains("\"rejected\":1,")),
                "the failed insert is counted rejected: " + status(provider));
        assertFalse(storeDown.get(), "the feeder's insert met the failing policy read");
        assertTrue(status(provider).contains("\"fed\":1,\"dropped\":0,\"rejected\":1,\"withdrawn\":0}"),
                "fed + dropped + rejected = the 2 elements pushed: " + status(provider));

        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        await(() -> caughtUp(view, h), "subscribed");
        assertEquals(Set.of(2), values(view));
        assertEquals(Set.of("2"), view.state().records().keySet().stream().map(LiveView.RecordKey::obs)
                .collect(Collectors.toSet()), "the failed insert used id 1; the next element has a fresh id");
    }

    // ── a fed stream that ends without being removed ───────────────────────────────────

    @Test
    void aFedStreamThatEndsWithoutBeingRemovedIsNotResubscribedAndTheFeedFollowsARecreatedOne() throws Exception {
        CQELSEngine e = engine("feed-ended", true);
        P2pPlugin p = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED)));
        LiveViewExporter.ExportHandle h = p.service().exporter().exports().get(0);
        StreamFeed feed = p.service().feed();
        e.getStream(FED).push(obs(1), 1_000);
        await(() -> h.records() == 1, "first element exported");
        long before = feed.subscriptions();

        // what the engine does when a journal append fails (the source-error callback of buildAndRegisterStream)
        e.getStream(FED).error(new RuntimeException("journal append failed (test)"));
        Thread.sleep(3_000);   // about three re-attach polls
        long after = feed.subscriptions();
        String ended = status(p);
        System.out.printf("ended fed stream: subscriptions %d before the error, %d after 3 s; %s%n",
                before, after, ended);
        assertTrue(ended.contains("\"state\":\"detached\""), "an ended stream is reported detached: " + ended);
        assertEquals(before, after, "the feed does not subscribe to the ended stream again");
        Thread.sleep(1_500);
        assertEquals(before, feed.subscriptions(), "nor later");

        assertTrue(e.removeStream(FED));
        DataStream again = e.createStream(FED);
        await(() -> status(p).contains("\"state\":\"attached\""), "the feed attaches to the new stream");
        assertEquals(before + 1, feed.subscriptions());
        again.push(obs(2), 2_000);
        await(() -> h.records() == 2, "the new stream is fed");

        again.complete();   // a completed stream is ended too
        await(() -> status(p).contains("\"state\":\"detached\""), "a completed stream is reported detached");
        Thread.sleep(2_500);
        assertEquals(before + 1, feed.subscriptions(), "and is not subscribed to again");
        assertTrue(status(p).contains("\"fed\":2,"), status(p));
    }

    // ── governance ────────────────────────────────────────────────────────────────────────────────────────

    @Test
    void underAnActivePolicyNothingLeavesAndEveryObservationIsWithheld() throws Exception {
        Set<String> roles = ConcurrentHashMap.newKeySet();
        StatementVisibility seam = new StatementVisibility() {
            @Override
            public boolean enforcementActive() {
                return true;
            }

            @Override
            public Set<String> labelsOf(Statement statement) {
                return Set.of();   // stream statements carry no stored labels
            }

            @Override
            public boolean visible(Set<String> labels, String role) {
                roles.add(role);
                return false;      // as the host answers: unlabelled is visible only to a wildcard grant, and
                                   // this policy grants the peer nothing
            }
        };
        CQELSEngine e = engine("feed-policy", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED)),
                PluginContext.of(seam));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(provider, false);
        LiveView view = consumer.service().subscriber().view();
        await(() -> view.state().sources().get(SRC) != null
                && view.state().sources().get(SRC).connection() == LiveView.Connection.LIVE, "admitted to its scope");
        for (int i = 1; i <= 10; i++) {
            e.getStream(FED).push(obs(i), 1_000L * i);
        }
        await(() -> h.records() == 10, "all ten fed into the export");
        await(() -> provider.service().exporter().counters().getOrDefault("withheld", 0L) == 10,
                "every observation withheld: " + provider.service().exporter().counters());
        Thread.sleep(500);
        assertTrue(view.state().records().isEmpty(), "nothing leaves for a peer the policy grants nothing");
        assertEquals(Set.of(consumer.service().peerId()), roles, "judged for the subscriber's PeerID");
    }

    @Test
    void underAnActivePolicyAPeerGrantedTheWildcardReceivesEveryFedRecordAndAnotherReceivesNone()
            throws Exception {
        AtomicReference<String> granted = new AtomicReference<>();
        Set<String> roles = ConcurrentHashMap.newKeySet();
        StatementVisibility seam = new StatementVisibility() {
            @Override
            public boolean enforcementActive() {
                return true;
            }

            @Override
            public Set<String> labelsOf(Statement statement) {
                return Set.of();   // stream statements carry no stored labels
            }

            @Override
            public boolean visible(Set<String> labels, String role) {
                roles.add(role);
                // as the host answers (GovernanceToolHandler.visible) for a policy that grants "*" to one PeerID
                // and nothing to any other: unlabelled is visible only to that PeerID
                return labels.isEmpty() && role.equals(granted.get());
            }
        };
        CQELSEngine e = engine("feed-policy-wildcard", true);
        P2pPlugin provider = plugin(e, Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED)),
                PluginContext.of(seam));
        LiveViewExporter.ExportHandle h = provider.service().exporter().exports().get(0);
        P2pPlugin grantedConsumer = consumer(provider, false);
        granted.set(grantedConsumer.service().peerId());
        P2pPlugin otherConsumer = consumer(provider, false);
        LiveView grantedView = grantedConsumer.service().subscriber().view();
        LiveView otherView = otherConsumer.service().subscriber().view();
        for (LiveView v : List.of(grantedView, otherView)) {
            await(() -> v.state().sources().get(SRC) != null
                    && v.state().sources().get(SRC).connection() == LiveView.Connection.LIVE, "admitted to its scope");
        }
        for (int i = 1; i <= 10; i++) {
            e.getStream(FED).push(obs(i), 1_000L * i);
        }
        await(() -> h.records() == 10, "all ten fed into the export");
        await(() -> values(grantedView).equals(range(1, 10)) && caughtUp(grantedView, h),
                "the granted peer receives every fed record: " + values(grantedView));
        await(() -> provider.service().exporter().counters().getOrDefault("withheld", 0L) == 10,
                "every observation withheld from the other peer: " + provider.service().exporter().counters());
        Thread.sleep(500);
        assertTrue(otherView.state().records().isEmpty(), "nothing leaves for the peer the policy grants nothing");
        assertEquals(range(1, 10), values(grantedView), "the granted peer keeps every fed record");
        assertEquals(10L, provider.service().exporter().counters().getOrDefault("withheld", 0L),
                "withheld counts the records for the other peer only");
        assertEquals(Set.of(grantedConsumer.service().peerId(), otherConsumer.service().peerId()), roles,
                "judged for each subscriber's PeerID");
    }

    // ── stop and restart ──────────────────────────────────────────────────────────────────────────────────

    @Test
    void stopStopsTheFeedBeforeTheExporterClosesAndARestartIsANewGenerationThatConsumersResnapshot(
            @TempDir Path dir) throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }
        Map<String, String> env = Map.of(P2pConfig.ENV_LV_EXPORTS, fedExport("stream:" + FED),
                P2pConfig.ENV_LISTEN, "/ip4/127.0.0.1/tcp/" + port,
                P2pConfig.ENV_KEY_FILE, dir.resolve("provider.key").toString());
        CQELSEngine e = engine("feed-restart", true);
        P2pPlugin first = plugin(e, env);
        LiveViewExporter.ExportHandle h1 = first.service().exporter().exports().get(0);
        P2pPlugin consumer = consumer(first, false);
        LiveView view = consumer.service().subscriber().view();
        for (int i = 1; i <= 3; i++) {
            e.getStream(FED).push(obs(i), 1_000L * i);
        }
        await(() -> h1.records() == 3 && caughtUp(view, h1), "first generation delivered");

        StreamFeed feed = first.service().feed();
        AtomicReference<String> atFeedStop = new AtomicReference<>();
        first.service().feedClosedProbe = () -> atFeedStop.set("feederAlive=" + feed.feederAlive()
                + " exporterOpen=" + (first.service().exporter() != null));
        first.close();
        plugins.remove(first);
        assertEquals("feederAlive=false exporterOpen=true", atFeedStop.get(),
                "the feed stage stops the feeder while the exporter is still open");
        assertEquals("{\"stopped\":true}", status(first));
        e.getStream(FED).push(obs(99), 99_000);   // after stop: the disposed tap takes nothing
        assertEquals(0, feed.queued(), "a tap still subscribed would have queued the element");
        assertEquals(3, h1.records());

        P2pPlugin second = plugin(e, env);
        LiveViewExporter.ExportHandle h2 = second.service().exporter().exports().get(0);
        assertNotEquals(h1.gen(), h2.gen(), "a restart is a new generation");
        e.getStream(FED).push(obs(4), 4_000);
        await(() -> h2.records() == 1 && caughtUp(view, h2), "the consumer re-snapshots the new generation");
        assertEquals(Set.of(4), values(view), "the old generation's records are gone from the view");
    }
}
