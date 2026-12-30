package org.cqels.p2p.query;

import org.cqels.engine.store.CountingSailWrapper;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.impl.EmptyBindingSet;
import org.eclipse.rdf4j.query.impl.IteratingTupleQueryResult;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.Sail;
import org.eclipse.rdf4j.sail.SailConnection;
import org.eclipse.rdf4j.sail.SailException;
import org.eclipse.rdf4j.sail.helpers.SailConnectionWrapper;
import org.eclipse.rdf4j.sail.helpers.SailWrapper;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.eclipse.rdf4j.sail.nativerdf.NativeStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The peer-query evaluator with no network, on both stores a provider runs on: the engine's
 * {@code CountingSailWrapper(MemoryStore)} and the {@code NativeStore} the MCP server injects with
 * {@code rdfStorePath}. Data: graph A listed, graph B not, triples in the null context and in the policy graph.
 */
@Timeout(120)
class PeerQueryEvaluatorTest {

    static final ValueFactory VF = SimpleValueFactory.getInstance();
    static final IRI A = QueryAnswers.A;
    static final IRI B = VF.createIRI("urn:g:B");
    static final IRI POLICY = VF.createIRI("cqels://memory/policy");
    static final IRI P = VF.createIRI("urn:p");

    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final List<Repository> repos = new ArrayList<>();

    @AfterEach
    void tearDown() {
        timer.shutdownNow();
        repos.forEach(Repository::shutDown);
    }

    /** Collects frames like the stream does: nothing after the first terminal frame. */
    static final class Collector implements PeerQueryEvaluator.Output {
        final List<String> frames = new ArrayList<>();
        final ByteArrayOutputStream body = new ByteArrayOutputStream();
        final List<Long> lateWrites = new ArrayList<>();
        long terminalAt;
        boolean ended;

        @Override
        public synchronized void header(String kind) throws IOException {
            check();
            frames.add("H OK " + kind);
        }

        @Override
        public synchronized void body(byte[] bytes, int offset, int length) throws IOException {
            check();
            frames.add("B " + length);
            body.write(bytes, offset, length);
        }

        @Override
        public synchronized void end(long rows, long bytes) {
            terminal("E END " + rows + " " + bytes);
        }

        @Override
        public synchronized void error(String code, String reason) {
            terminal("X " + code);
        }

        private void check() throws IOException {
            if (ended) {
                lateWrites.add(System.nanoTime());
                throw new IOException("ended");
            }
        }

        private void terminal(String f) {
            if (ended) {
                lateWrites.add(System.nanoTime());
                return;
            }
            ended = true;
            terminalAt = System.nanoTime();
            frames.add(f);
        }

        synchronized boolean terminated() {
            return ended;
        }

        synchronized String last() {
            return frames.isEmpty() ? "" : frames.get(frames.size() - 1);
        }

        String text() {
            return body.toString(StandardCharsets.UTF_8);
        }
    }

    private Map<String, Repository> stores(Path dir) {
        Repository mem = new SailRepository(new CountingSailWrapper(new MemoryStore(), 0));
        Repository nat = new SailRepository(new NativeStore(dir.toFile()));
        Map<String, Repository> m = new LinkedHashMap<>();
        m.put("memory", mem);
        m.put("native", nat);
        for (Repository r : m.values()) {
            r.init();
            repos.add(r);
            try (RepositoryConnection c = r.getConnection()) {
                c.add(VF.createIRI("urn:A:s"), P, VF.createLiteral("inA"), A);
                c.add(VF.createIRI("urn:A:s"), VF.createIRI("urn:lang"), VF.createLiteral("chat", "fr"), A);
                c.add(VF.createIRI("urn:A:s"), VF.createIRI("urn:num"), VF.createLiteral("42", XSD.INTEGER), A);
                c.add(VF.createIRI("urn:A:s"), VF.createIRI("urn:blank"), VF.createBNode("x1"), A);
                c.add(VF.createBNode("x1"), P, VF.createLiteral("ünïcødé \"quoted\"\nline"), A);
                c.add(VF.createIRI("urn:B:s"), P, VF.createLiteral("inB"), B);
                c.add(VF.createIRI("urn:A:s"), P, VF.createLiteral("inBtoo"), B);
                c.add(VF.createIRI("urn:N:s"), P, VF.createLiteral("inNull"));
                c.add(VF.createIRI("urn:P:s"), P, VF.createLiteral("inPolicy"), POLICY);
            }
        }
        return m;
    }

    private Collector run(Repository repo, String text, long deadlineMs, long maxBytes) {
        return run(repo, text, deadlineMs, maxBytes, new Collector());
    }

    private Collector run(Repository repo, String text, long deadlineMs, long maxBytes, Collector out) {
        new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(
                new PeerQueryRequest("sparql", deadlineMs, maxBytes, List.of("srj", "nt"), text), deadlineMs, maxBytes,
                out).run();
        return out;
    }

    private static final List<String> ISOLATION = List.of(
            "SELECT * { ?s ?p ?o }",
            "SELECT * { GRAPH ?g { ?s ?p ?o } }",
            "SELECT * { GRAPH <urn:g:B> { ?s ?p ?o } }",
            "SELECT * { GRAPH <cqels://memory/policy> { ?s ?p ?o } }",
            "SELECT * { GRAPH <http://rdf4j.org/schema/rdf4j#nil> { ?s ?p ?o } }",
            "SELECT * { GRAPH <http://www.openrdf.org/schema/sesame#nil> { ?s ?p ?o } }",
            "SELECT * FROM <urn:g:B> { ?s ?p ?o }",
            "SELECT * FROM NAMED <urn:g:B> { GRAPH ?g { ?s ?p ?o } }",
            "SELECT * FROM <urn:g:B> FROM NAMED <urn:g:B> { { ?s ?p ?o } UNION { GRAPH ?g { ?s ?p ?o } } }",
            "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }",
            "CONSTRUCT { ?s ?p ?o } FROM NAMED <urn:g:B> WHERE { GRAPH ?g { ?s ?p ?o } }",
            "DESCRIBE <urn:B:s>",
            "DESCRIBE <urn:N:s>",
            "DESCRIBE <urn:P:s>",
            "ASK { GRAPH <urn:g:B> { ?s ?p ?o } }",
            "ASK FROM NAMED <urn:g:B> { GRAPH ?g { ?s ?p \"inB\" } }",
            "ASK { ?s ?p \"inNull\" }",
            "SELECT * { ?s <urn:p>* ?o }",
            "SELECT * { ?s <urn:p>? ?o }",
            "SELECT * { ?s !<urn:zz> ?o }",
            "SELECT * { ?s (<urn:p>|^<urn:p>)+ ?o }",
            "SELECT * { GRAPH ?g { } }",
            "SELECT * { GRAPH ?g { ?s <urn:p>? ?o } }",
            "SELECT (COUNT(*) AS ?n) { ?s ?p ?o }");

    @Test
    void aGraphNotListedTheNullContextAndThePolicyGraphAreInvisibleOnBothStores(@TempDir Path dir) {
        stores(dir).forEach((store, repo) -> {
            for (String q : ISOLATION) {
                Collector out = run(repo, q, 10_000, 1 << 20);
                String body = out.text();
                assertTrue(out.last().startsWith("E END"), store + " " + q + ": " + out.frames);
                for (String hidden : List.of("urn:B:", "inB", "urn:N:", "inNull", "urn:P:", "inPolicy", "urn:g:B")) {
                    assertFalse(body.contains(hidden), store + " " + q + " shows " + hidden + ": " + body);
                }
                if (q.startsWith("ASK")) {
                    assertTrue(body.contains("false"), store + " " + q + ": " + body);
                }
            }
            assertTrue(run(repo, "SELECT * { GRAPH ?g { ?s ?p ?o } }", 10_000, 1 << 20).text().contains("urn:g:A"),
                    store + ": the listed graph is visible to GRAPH ?g");
            assertTrue(run(repo, "SELECT * FROM <urn:g:B> { ?s ?p ?o }", 10_000, 1 << 20).text().contains("inA"),
                    store + ": FROM is overridden by the listed graph");
        });
    }

    @Test
    void aZeroLengthPathAnchoredOnAResourceOfAnUnlistedGraphReadsNothingFromIt(@TempDir Path dir) {
        stores(dir).forEach((store, repo) -> {
            for (String q : List.of("SELECT * { <urn:B:s> <urn:p>* ?o }", "SELECT * { <urn:N:s> <urn:p>* ?o }",
                    "SELECT * { <urn:P:s> <urn:p>? ?o }", "SELECT * { ?s <urn:p>* <urn:N:s> }",
                    "SELECT * { <urn:N:s> (<urn:p>|^<urn:p>)* ?o }")) {
                Collector out = run(repo, q, 10_000, 1 << 20);
                assertTrue(out.last().startsWith("E END 1 "), store + " " + q + " is the anchor alone: " + out.frames);
                for (String hidden : List.of("inB", "inNull", "inPolicy", "inBtoo")) {
                    assertFalse(out.text().contains(hidden), store + " " + q + " shows " + hidden + ": " + out.text());
                }
            }
        });
    }

    @Test
    void aCountOverAllTriplesCountsOnlyTheListedGraph(@TempDir Path dir) {
        stores(dir).forEach((store, repo) -> {
            String body = run(repo, "SELECT (COUNT(*) AS ?n) { ?s ?p ?o }", 10_000, 1 << 20).text();
            assertTrue(body.contains("\"value\":\"5\""), store + ": graph A holds five triples: " + body);
        });
    }

    private static final List<String> DIFFERENTIAL = List.of(
            "SELECT ?s ?p ?o { ?s ?p ?o }",
            "SELECT ?o (COUNT(*) AS ?n) { ?s ?p ?o } GROUP BY ?o",
            "SELECT * { GRAPH ?g { ?s ?p ?o } }",
            "SELECT ?x { VALUES ?x { 1 1 2 } }",
            "ASK { ?s <urn:lang> \"chat\"@fr }",
            "ASK { ?s <urn:lang> \"chat\" }",
            "CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }",
            "DESCRIBE <urn:A:s>");

    @Test
    void theAnswerEqualsADirectEvaluationOverTheListedGraphsWithEveryTermIntact(@TempDir Path dir) throws Exception {
        for (Map.Entry<String, Repository> s : stores(dir).entrySet()) {
            for (String q : DIFFERENTIAL) {
                Collector out = run(s.getValue(), q, 10_000, 1 << 20);
                assertTrue(out.last().startsWith("E END"), s.getKey() + " " + q + ": " + out.frames);
                String kind = out.frames.get(0).substring("H OK ".length());
                assertEquals(q.startsWith("CONSTRUCT") || q.startsWith("DESCRIBE") ? "nt" : "srj", kind, q);
                assertEquals("E END " + QueryAnswers.rows(s.getValue(), q, List.of(A)) + " " + out.body.size(),
                        out.last(), q);
                QueryAnswers.assertSameAnswer(QueryAnswers.direct(s.getValue(), q, List.of(A)),
                        QueryAnswers.parse(kind, out.body.toByteArray(), q.startsWith("ASK")), s.getKey() + " " + q);
            }
        }
    }

    @Test
    void serviceInAnyFormIsRefusedWithoutAnOutboundConnection(@TempDir Path dir) throws Exception {
        try (ServerSocket endpoint = new ServerSocket(0)) {
            AtomicInteger accepts = new AtomicInteger();
            Thread acceptor = new Thread(() -> {
                while (!endpoint.isClosed()) {
                    try (Socket s = endpoint.accept()) {
                        accepts.incrementAndGet();
                    } catch (IOException e) {
                        return;
                    }
                }
            });
            acceptor.setDaemon(true);
            acceptor.start();
            String url = "http://127.0.0.1:" + endpoint.getLocalPort() + "/sparql";
            Repository repo = stores(dir).get("memory");
            for (String q : List.of(
                    "SELECT * { SERVICE <" + url + "> { ?s ?p ?o } }",
                    "SELECT * { SERVICE SILENT <" + url + "> { ?s ?p ?o } }",
                    "SELECT * { VALUES ?x { <" + url + "> } SERVICE ?x { ?s ?p ?o } }",
                    "ASK { ?a ?b ?c OPTIONAL { SERVICE SILENT <" + url + "> { ?a ?b ?d } } }",
                    "CONSTRUCT { ?s ?p ?o } WHERE { SERVICE <" + url + "> { ?s ?p ?o } }",
                    "ASK { FILTER EXISTS { SERVICE <" + url + "> { ?s ?p ?o } } }",
                    "SELECT * { ?a ?b ?c FILTER NOT EXISTS { SERVICE SILENT <" + url + "> { ?a ?b ?c } } }",
                    "SELECT * { { SELECT * { SERVICE <" + url + "> { ?s ?p ?o } } } }")) {
                Collector out = run(repo, q, 5_000, 1 << 20);
                assertEquals(List.of("X service-refused"), out.frames, q);
            }
            Thread.sleep(300);
            assertEquals(0, accepts.get(), "no request reached the SERVICE endpoint");
        }
    }

    @Test
    void anUpdateOrAnythingElseThatIsNotAQueryIsInvalid(@TempDir Path dir) {
        Repository repo = stores(dir).get("memory");
        for (String q : List.of("INSERT DATA { <urn:x> <urn:y> <urn:z> }", "CLEAR ALL", "SELECT nonsense {",
                "DELETE WHERE { ?s ?p ?o }")) {
            assertEquals(List.of("X invalid"), run(repo, q, 5_000, 1 << 20).frames, q);
        }
        try (RepositoryConnection c = repo.getConnection()) {
            assertEquals(9, c.size(), "nothing was written or cleared");
        }
    }

    @Test
    void aBodyPastTheCapIsTooLargeNeverAShortAnswer(@TempDir Path dir) {
        Repository repo = stores(dir).get("memory");
        String q = "SELECT ?s ?p ?o { ?s ?p ?o }";
        long whole = run(repo, q, 5_000, 1 << 20).body.size();
        Collector capped = run(repo, q, 5_000, whole - 1);
        assertEquals("X too-large", capped.last(), capped.frames.toString());
        assertTrue(capped.body.size() <= whole - 1, "never a byte past the cap: " + capped.body.size());
        assertFalse(capped.frames.stream().anyMatch(f -> f.startsWith("E")), "no END: " + capped.frames);
        assertEquals("E END 5 " + whole, run(repo, q, 5_000, whole).last(), "exactly at the cap is whole");
    }

    /**
     * On the in-memory store RDF4J's own limit and the timer's close stop even a step that yields no row. A
     * persistent store has no such cut: {@link #onAPersistentStoreTheDeadlineNeverReachesTheQueryFromAnotherThread}.
     */
    @Test
    void aSlowQueryEndsInTimeoutAtTheDeadlineWithNothingAfterItAndItsThreadReturns(@TempDir Path dir) {
        Repository repo = stores(dir).get("memory");
        QueryAnswers.loadSlow(repo);
        long t0 = System.nanoTime();
        Collector out = run(repo, QueryAnswers.SLOW, 1_000, 1 << 20);
        long returnedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertEquals("X timeout", out.last(), out.frames.toString());
        long terminalMs = TimeUnit.NANOSECONDS.toMillis(out.terminalAt - t0);
        assertTrue(terminalMs >= 900 && terminalMs < 5_000, "X at " + terminalMs + " ms");
        assertTrue(returnedMs < 5_000, "the evaluating thread returned after " + returnedMs + " ms");
        assertTrue(out.lateWrites.isEmpty(), "nothing was sent after X timeout");
    }

    /**
     * Over {@link QueryAnswers#loadSlow}'s data, for minutes: each pair of ?b and ?d has exactly one ?f, so a row is
     * never more than about 2,000 candidates after the last one.
     */
    static final String ROWS = "SELECT * { ?a <urn:slow> ?b . ?c <urn:slow> ?d . ?e <urn:slow> ?f "
            + "FILTER(?b + ?d + ?f IN (999, 1999)) }";

    /**
     * RDF4J's time limit closes a query's iterators from a timer thread, which a NativeStore's B-tree
     * iterators were not safe for before RDF4J 5.3.3. On a store whose base sail is not a MemoryStore the deadline
     * sends {@code X timeout} on time, sets no RDF4J limit, closes nothing from the timer, and the evaluating thread
     * stops at the next row and closes the result itself. That stop is counted in rows, not timed: how long the next
     * row takes is the runner's speed.
     */
    @Test
    void onAPersistentStoreTheDeadlineNeverReachesTheQueryFromAnotherThread(@TempDir Path dir) throws Exception {
        Repository nat = stores(dir).get("native");
        QueryAnswers.loadSlow(nat);
        List<String> seen = Collections.synchronizedList(new ArrayList<>());
        Collector out = new Collector();
        AtomicInteger rows = new AtomicInteger();
        AtomicInteger rowsAfterTimeout = new AtomicInteger();
        Repository recorded = recording(nat, seen, () -> {
            rows.incrementAndGet();
            if (out.terminated()) {
                rowsAfterTimeout.incrementAndGet();
            }
        });
        long t0 = System.nanoTime();
        run(recorded, ROWS, 1_000, 8 << 20, out);
        timer.shutdown();   // the deadline's task has ended: what it did, a close included, is recorded
        assertTrue(timer.awaitTermination(30, TimeUnit.SECONDS), "the deadline's task ended");
        assertEquals("X timeout", out.last(), out.frames.toString());
        long terminalMs = TimeUnit.NANOSECONDS.toMillis(out.terminalAt - t0);
        assertTrue(terminalMs >= 900 && terminalMs < 5_000, "X at " + terminalMs + " ms");
        assertTrue(rows.get() > 0, "the rows are counted");
        assertTrue(rowsAfterTimeout.get() <= 1, "rows read after X timeout: " + rowsAfterTimeout.get());
        assertTrue(out.lateWrites.isEmpty(), "nothing was sent after X timeout");
        String worker = Thread.currentThread().getName();
        assertFalse(seen.isEmpty(), "the result was closed");
        assertTrue(seen.stream().allMatch(("close on " + worker)::equals),
                "no RDF4J limit, and only the evaluating thread closes: " + seen);
    }

    /**
     * The evaluating thread can see the deadline's stop and fail before the deadline's thread has gone on to
     * answer; that failure must not take the timeout's place. The moment is too short to hold open from outside, so
     * four evaluations at a time are stopped within their first microseconds, over and over for two seconds. On the
     * code before the fix about twenty of fifty thousand tries hit it on a fast machine; a slow one makes few tries and
     * can miss it. It never fails for want of a hit. No store is behind the evaluations: it would leave too few tries.
     */
    @Test
    void theDeadlineAnswersTimeoutWhateverTheEvaluatingThreadMakesOfTheStop() throws Exception {
        Repository repo = endless();
        Map<String, Integer> answers = new ConcurrentHashMap<>();
        PeerQueryEvaluator.Output out = new PeerQueryEvaluator.Output() {
            @Override
            public void header(String kind) {
            }

            @Override
            public void body(byte[] bytes, int offset, int length) {
            }

            @Override
            public void end(long rows, long bytes) {
                answers.merge("END", 1, Integer::sum);
            }

            @Override
            public void error(String code, String reason) {
                answers.merge(code, 1, Integer::sum);
            }
        };
        PeerQueryRequest request = new PeerQueryRequest("sparql", 1_000, 1 << 30, List.of("srj"),
                "SELECT * { ?s ?p ?o }");
        AtomicInteger tries = new AtomicInteger();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        ExecutorService workers = Executors.newFixedThreadPool(4);
        List<ScheduledExecutorService> timers = new ArrayList<>();
        try {
            List<Future<?>> done = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                ScheduledExecutorService own = Executors.newSingleThreadScheduledExecutor();
                timers.add(own);
                PeerQueryEvaluator evaluator = new PeerQueryEvaluator(repo, List.of(A), withinMicros(own, 100));
                done.add(workers.submit(() -> {
                    do {
                        tries.incrementAndGet();
                        evaluator.evaluation(request, 1_000, 1 << 30, out).run();
                    } while (System.nanoTime() < end);
                }));
            }
            for (Future<?> f : done) {
                f.get(30, TimeUnit.SECONDS);
            }
            for (ScheduledExecutorService t : timers) {   // run() can return while its timeout is still being sent
                t.shutdown();
                assertTrue(t.awaitTermination(30, TimeUnit.SECONDS), "the deadline's last task ended");
            }
        } finally {
            workers.shutdownNow();
            timers.forEach(ExecutorService::shutdownNow);
        }
        assertEquals(Map.of("timeout", tries.get()), answers);
    }

    /**
     * A step that yields no row cannot be cut short on a persistent store. {@code X timeout} still goes out at
     * the deadline with nothing after it, and the worker is still evaluating then: it keeps its slot until the step
     * ends. The test interrupts it afterwards, as the node's shutdown does.
     */
    @Test
    void onAPersistentStoreARowlessStepKeepsItsWorkerPastTheTimeout(@TempDir Path dir) throws Exception {
        Repository nat = stores(dir).get("native");
        QueryAnswers.loadSlow(nat);
        Collector out = new Collector();
        Thread worker = new Thread(new PeerQueryEvaluator(nat, List.of(A), timer).evaluation(
                new PeerQueryRequest("sparql", 1_000, 1 << 20, List.of("srj"), QueryAnswers.SLOW), 1_000, 1 << 20,
                out));
        long t0 = System.nanoTime();
        worker.start();
        try {
            while (!out.terminated() && System.nanoTime() - t0 < TimeUnit.SECONDS.toNanos(5)) {
                Thread.sleep(10);
            }
            assertEquals("X timeout", out.last(), out.frames.toString());
            long terminalMs = TimeUnit.NANOSECONDS.toMillis(out.terminalAt - t0);
            assertTrue(terminalMs >= 900 && terminalMs < 5_000, "X at " + terminalMs + " ms");
            Thread.sleep(200);
            assertTrue(worker.isAlive(), "the step that yields no row is still running");
            assertTrue(out.lateWrites.isEmpty(), "nothing was sent after X timeout");
        } finally {
            worker.interrupt();
            worker.join(30_000);
        }
        assertFalse(worker.isAlive(), "the interrupted worker returned");
        assertTrue(out.lateWrites.isEmpty(), "nothing was sent after X timeout");
    }

    @Test
    void onlyAMemoryStoreUnderItsWrappersGetsRdf4jsLimit(@TempDir Path dir) {
        Map<String, Repository> stores = stores(dir);
        assertTrue(PeerQueryEvaluator.toleratesTimerClose(stores.get("memory")));
        assertFalse(PeerQueryEvaluator.toleratesTimerClose(stores.get("native")));
        assertFalse(PeerQueryEvaluator.toleratesTimerClose(recording(stores.get("memory"), new ArrayList<>(), () -> { })),
                "a repository it cannot see into is treated as persistent");
    }

    /**
     * {@code repo}, recording each RDF4J time limit set on a SELECT and each close of its result, with the thread, and
     * running {@code onRow} after each row read from it.
     */
    private static Repository recording(Repository repo, List<String> seen, Runnable onRow) {
        return proxy(Repository.class, repo, (m, args, r) -> {
            if (m.getName().equals("getConnection")) {
                return proxy(RepositoryConnection.class, (RepositoryConnection) r, (cm, cargs, c) -> {
                    if (cm.getName().equals("prepareQuery") && c instanceof TupleQuery tq && cargs.length == 2
                            && cargs[0] == QueryLanguage.SPARQL) {
                        return proxy(TupleQuery.class, tq, (qm, qargs, q) -> {
                            if (qm.getName().equals("setMaxExecutionTime")) {
                                seen.add("maxExecutionTime " + qargs[0]);
                            }
                            if (qm.getName().equals("evaluate") && q instanceof TupleQueryResult tr) {
                                return proxy(TupleQueryResult.class, tr, (rm, rargs, x) -> {
                                    if (rm.getName().equals("close")) {
                                        seen.add("close on " + Thread.currentThread().getName());
                                    } else if (rm.getName().equals("next")) {
                                        onRow.run();
                                    }
                                    return x;
                                });
                            }
                            return q;
                        });
                    }
                    return c;
                });
            }
            return r;
        });
    }

    /** What a proxied call returns, given the delegate's own result {@code r} (computed first). */
    interface After {
        Object apply(java.lang.reflect.Method m, Object[] args, Object r) throws Throwable;
    }

    private static <T> T proxy(Class<T> type, T delegate, After after) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (p, m, args) -> {
            Object r;
            try {
                r = m.invoke(delegate, args);
            } catch (InvocationTargetException e) {
                throw e.getCause();
            }
            return after.apply(m, args == null ? new Object[0] : args, r);
        }));
    }

    /**
     * RDF4J 5 asserts its own state in {@code FilterIteration}; a close from the deadline's thread while the
     * evaluating thread is inside it trips that when assertions are on. Here a result over a MemoryStore throws the
     * same error once the deadline has ended the response: the evaluation returns, and the asker has its timeout.
     */
    @Test
    void anAssertionOfAMemoryStoreAfterTheDeadlineIsTheTimeoutNotAThrow() {
        Collector out = new Collector();
        Repository repo = throwingFromHasNext(new MemoryStore(), out::terminated, 5_000);
        assertTrue(PeerQueryEvaluator.toleratesTimerClose(repo));
        new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(
                new PeerQueryRequest("sparql", 300, 1 << 20, List.of("srj"), "SELECT * { ?s ?p ?o }"), 300, 1 << 20,
                out).run();
        assertEquals("X timeout", out.last(), out.frames.toString());
        assertEquals(1, out.frames.stream().filter(f -> f.startsWith("X") || f.startsWith("E")).count(),
                out.frames.toString());
        assertTrue(out.lateWrites.isEmpty(), "nothing was sent after X timeout");
    }

    /** RDF4J's own limit can close the result before this evaluator's timer has run: still the timeout. */
    @Test
    void anAssertionOfAMemoryStorePastTheDeadlineBeforeTheTimerRanIsTheTimeout() {
        AtomicLong t0 = new AtomicLong();
        Repository repo = throwingFromHasNext(new MemoryStore(),
                () -> t0.get() != 0 && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0.get()) >= 700, 5_000);
        Collector out = new Collector();
        PeerQueryEvaluator.Evaluation e = new PeerQueryEvaluator(repo, List.of(A), lateBy(timer, 4_000)).evaluation(
                new PeerQueryRequest("sparql", 300, 1 << 20, List.of("srj"), "SELECT * { ?s ?p ?o }"), 300, 1 << 20,
                out);
        t0.set(System.nanoTime());
        e.run();
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0.get()) < 3_500, "the timer had not run yet");
        assertEquals("X timeout", out.last(), out.frames.toString());
    }

    /** As above while the node stops: {@code unavailable}, as for every failure from then on. */
    @Test
    void anAssertionOfAMemoryStorePastTheDeadlineWhileTheNodeStopsIsUnavailable() {
        AtomicLong t0 = new AtomicLong();
        Repository repo = throwingFromHasNext(new MemoryStore(),
                () -> t0.get() != 0 && TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0.get()) >= 700, 5_000);
        Collector out = new Collector();
        PeerQueryEvaluator evaluator = new PeerQueryEvaluator(repo, List.of(A), lateBy(timer, 4_000));
        PeerQueryEvaluator.Evaluation e = evaluator.evaluation(
                new PeerQueryRequest("sparql", 300, 1 << 20, List.of("srj"), "SELECT * { ?s ?p ?o }"), 300, 1 << 20,
                out);
        evaluator.stopping();
        t0.set(System.nanoTime());
        e.run();
        assertEquals("X unavailable", out.last(), out.frames.toString());
    }

    /** A cancel closes the result from the caller's thread too: the error then ends the evaluation without a frame. */
    @Test
    void anAssertionOfAMemoryStoreAfterACancelEndsTheEvaluationWithoutAFrame() throws Exception {
        AtomicBoolean inside = new AtomicBoolean();
        AtomicBoolean cancelled = new AtomicBoolean();
        Repository repo = throwingFromHasNext(new MemoryStore(), () -> {
            inside.set(true);
            return cancelled.get();
        }, 10_000);
        Collector out = new Collector();
        PeerQueryEvaluator.Evaluation e = new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(
                new PeerQueryRequest("sparql", 20_000, 1 << 20, List.of("srj"), "SELECT * { ?s ?p ?o }"), 20_000,
                1 << 20, out);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                e.run();
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        worker.start();
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!inside.get() && System.nanoTime() < end) {
            Thread.sleep(5);
        }
        assertTrue(inside.get(), "the evaluating thread reached the result");
        e.cancel();
        cancelled.set(true);
        worker.join(5_000);
        assertFalse(worker.isAlive(), "the evaluation returned after a cancel");
        assertEquals(null, thrown.get(), "nothing left run()");
        assertFalse(out.frames.stream().anyMatch(f -> f.startsWith("X") || f.startsWith("E")), out.frames.toString());
    }

    /** Before the deadline, with nothing stopped, the same error is a defect: answered {@code unavailable} and thrown. */
    @Test
    void anAssertionOfAMemoryStoreBeforeTheDeadlineIsUnavailableAndThrown() {
        Collector out = new Collector();
        Repository repo = throwingFromHasNext(new MemoryStore(), () -> true, 5_000);
        PeerQueryEvaluator.Evaluation e = new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(
                new PeerQueryRequest("sparql", 20_000, 1 << 20, List.of("srj"), "SELECT * { ?s ?p ?o }"), 20_000,
                1 << 20, out);
        assertThrows(AssertionError.class, e::run);
        assertEquals("X unavailable", out.last(), out.frames.toString());
    }

    /**
     * A persistent store's result is never closed from another thread, so there the error is not the
     * deadline's doing even after it: thrown, with the timeout the timer sent left as the only terminal frame.
     */
    @Test
    void anAssertionOfAPersistentStoreAfterTheDeadlineIsThrown(@TempDir Path dir) {
        Collector out = new Collector();
        Repository repo = throwingFromHasNext(new NativeStore(dir.toFile()), out::terminated, 5_000);
        assertFalse(PeerQueryEvaluator.toleratesTimerClose(repo));
        PeerQueryEvaluator.Evaluation e = new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(
                new PeerQueryRequest("sparql", 300, 1 << 20, List.of("srj"), "SELECT * { ?s ?p ?o }"), 300, 1 << 20,
                out);
        assertThrows(AssertionError.class, e::run);
        assertEquals("X timeout", out.last(), out.frames.toString());
        assertEquals(1, out.frames.stream().filter(f -> f.startsWith("X") || f.startsWith("E")).count(),
                out.frames.toString());
    }

    /**
     * A repository over {@code base} whose query results wait in {@code hasNext()} for {@code when} (at most
     * {@code maxMs}) and then throw as RDF4J 5's {@code FilterIteration.findNextElement} does.
     */
    private Repository throwingFromHasNext(Sail base, BooleanSupplier when, long maxMs) {
        Repository repo = new SailRepository(new SailWrapper(base) {
            @Override
            public SailConnection getConnection() throws SailException {
                return new SailConnectionWrapper(super.getConnection()) {
                    @Override
                    public CloseableIteration<? extends BindingSet> evaluate(TupleExpr expr, Dataset dataset,
                            BindingSet bindings, boolean includeInferred) throws SailException {
                        CloseableIteration<? extends BindingSet> rows = super.evaluate(expr, dataset, bindings,
                                includeInferred);
                        return new CloseableIteration<BindingSet>() {
                            @Override
                            public boolean hasNext() {
                                long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxMs);
                                while (!when.getAsBoolean() && System.nanoTime() < end) {
                                    try {
                                        Thread.sleep(5);
                                    } catch (InterruptedException interrupted) {
                                        Thread.currentThread().interrupt();
                                        break;
                                    }
                                }
                                throw new AssertionError("as RDF4J 5's FilterIteration.findNextElement");
                            }

                            @Override
                            public BindingSet next() {
                                return rows.next();
                            }

                            @Override
                            public void close() {
                                rows.close();
                            }
                        };
                    }
                };
            }
        });
        repo.init();
        repos.add(repo);
        return repo;
    }

    /** {@code timer}, running every scheduled task {@code extraMs} later than asked. */
    private static ScheduledExecutorService lateBy(ScheduledExecutorService timer, long extraMs) {
        return (ScheduledExecutorService) Proxy.newProxyInstance(ScheduledExecutorService.class.getClassLoader(),
                new Class<?>[] {ScheduledExecutorService.class}, (p, m, args) -> {
                    try {
                        if (m.getName().equals("schedule") && args.length == 3 && args[0] instanceof Runnable task) {
                            return timer.schedule(task, ((TimeUnit) args[2]).toMillis((Long) args[1]) + extraMs,
                                    TimeUnit.MILLISECONDS);
                        }
                        return m.invoke(timer, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    /** A repository with no store: every query is a SELECT whose rows are empty and never end. */
    private static Repository endless() {
        CloseableIteration<BindingSet> rows = new CloseableIteration<>() {
            @Override
            public boolean hasNext() {
                return true;
            }

            @Override
            public BindingSet next() {
                return EmptyBindingSet.getInstance();
            }

            @Override
            public void close() {
            }
        };
        TupleQuery query = (TupleQuery) Proxy.newProxyInstance(TupleQuery.class.getClassLoader(),
                new Class<?>[] {TupleQuery.class}, (p, m, args) ->
                        m.getName().equals("evaluate") ? new IteratingTupleQueryResult(List.of("s"), rows) : null);
        RepositoryConnection connection = (RepositoryConnection) Proxy.newProxyInstance(
                RepositoryConnection.class.getClassLoader(), new Class<?>[] {RepositoryConnection.class},
                (p, m, args) -> m.getName().equals("prepareQuery") ? query : null);
        return (Repository) Proxy.newProxyInstance(Repository.class.getClassLoader(), new Class<?>[] {Repository.class},
                (p, m, args) -> m.getName().equals("getConnection") ? connection : null);
    }

    /** {@code timer}, running every scheduled task at a random moment within the next {@code micros} microseconds. */
    private static ScheduledExecutorService withinMicros(ScheduledExecutorService timer, int micros) {
        return (ScheduledExecutorService) Proxy.newProxyInstance(ScheduledExecutorService.class.getClassLoader(),
                new Class<?>[] {ScheduledExecutorService.class}, (p, m, args) -> timer.schedule((Runnable) args[0],
                        ThreadLocalRandom.current().nextInt(micros), TimeUnit.MICROSECONDS));
    }

    @Test
    void aCancelStopsTheEvaluationWithoutAFrame(@TempDir Path dir) throws Exception {
        Repository repo = stores(dir).get("memory");
        QueryAnswers.loadSlow(repo);
        Collector out = new Collector();
        PeerQueryEvaluator.Evaluation e = new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(
                new PeerQueryRequest("sparql", 20_000, 1 << 20, List.of("srj"), QueryAnswers.SLOW), 20_000, 1 << 20, out);
        Thread worker = new Thread(e);
        worker.start();
        Thread.sleep(500);
        long t0 = System.nanoTime();
        e.cancel();
        worker.join(5_000);
        assertFalse(worker.isAlive(), "the evaluation returned after a cancel");
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0) < 5_000);
        assertFalse(out.frames.stream().anyMatch(f -> f.startsWith("X") || f.startsWith("E")), out.frames.toString());
    }

    @Test
    void aCancelBeforeTheEvaluationStartsEndsItAtOnceWithoutAFrame(@TempDir Path dir) {
        Repository repo = stores(dir).get("memory");
        QueryAnswers.loadSlow(repo);
        // an ASK has no result to close: before this, a cancel that came first waited out the execution time limit
        String slowAsk = "ASK" + QueryAnswers.SLOW.substring("SELECT *".length());
        Collector out = new Collector();
        PeerQueryEvaluator.Evaluation e = new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(
                new PeerQueryRequest("sparql", 20_000, 1 << 20, List.of("srj"), slowAsk), 20_000, 1 << 20, out);
        e.cancel();
        long t0 = System.nanoTime();
        e.run();
        long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertTrue(ms < 10_000, "returned after " + ms + " ms, not at the 20 s limit");
        assertEquals(List.of(), out.frames);
    }

    @Test
    void aStoppedTimerEndsTheEvaluationAsUnavailableWithoutThrowing(@TempDir Path dir) {
        Repository repo = stores(dir).get("memory");
        ScheduledExecutorService stopped = Executors.newSingleThreadScheduledExecutor();
        stopped.shutdownNow();   // the node is stopping: its timer refuses the deadline
        Collector out = new Collector();
        new PeerQueryEvaluator(repo, List.of(A), stopped).evaluation(
                new PeerQueryRequest("sparql", 5_000, 1 << 20, List.of("srj"), "ASK {}"), 5_000, 1 << 20, out).run();
        assertEquals(List.of("X unavailable"), out.frames);
    }

    @Test
    void theExecutionTimeLimitRoundsUpToWholeSecondsAndIsNeverZero() {
        assertEquals(1, PeerQueryEvaluator.seconds(1));
        assertEquals(1, PeerQueryEvaluator.seconds(1_000));
        assertEquals(2, PeerQueryEvaluator.seconds(1_001));
        assertEquals(30, PeerQueryEvaluator.seconds(30_000));
    }

    @Test
    void anAnswerNotAcceptedOrAnotherLanguageIsUnsupported(@TempDir Path dir) {
        Repository repo = stores(dir).get("memory");
        Collector out = new Collector();
        new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(new PeerQueryRequest("sparql", 5_000, 1 << 20,
                List.of("srj"), "CONSTRUCT WHERE { ?s ?p ?o }"), 5_000, 1 << 20, out).run();
        assertEquals(List.of("X unsupported"), out.frames);
        Collector cq = new Collector();
        new PeerQueryEvaluator(repo, List.of(A), timer).evaluation(new PeerQueryRequest("cqels", 5_000, 1 << 20,
                List.of("srj"), "SELECT * { ?s ?p ?o }"), 5_000, 1 << 20, cq).run();
        assertEquals(List.of("X unsupported"), cq.frames);
    }
}
