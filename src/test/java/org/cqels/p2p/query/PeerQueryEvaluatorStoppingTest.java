package org.cqels.p2p.query;

import org.cqels.engine.store.CountingSailWrapper;
import org.eclipse.rdf4j.common.iteration.CloseableIteration;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.query.BindingSet;
import org.eclipse.rdf4j.query.Dataset;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The node's shutdown ({@code PeerQueryServer.close()}: {@code stopping()}, then the timer's and the workers'
 * {@code shutdownNow()}) reaches a running evaluation only as an interrupt. It never stops the evaluation itself, so
 * an RDF4J iterator {@code AssertionError} that the interrupt trips arrives with the evaluation not stopped and its
 * deadline far off. Here the result's {@code hasNext()} tells the test the worker is inside it, waits there, and
 * throws that error where RDF4J's arises: when the interrupt reaches it (the node stops) or when the test releases
 * it (no shutdown). No sleep synchronises anything.
 */
@Timeout(60)
class PeerQueryEvaluatorStoppingTest {

    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService workers = Executors.newSingleThreadExecutor();
    private final List<Repository> repos = new ArrayList<>();

    @AfterEach
    void tearDown() throws InterruptedException {
        timer.shutdownNow();
        workers.shutdownNow();
        workers.awaitTermination(10, TimeUnit.SECONDS);
        repos.forEach(Repository::shutDown);
    }

    /** One response: the terminal frame's code and reason, and how many terminal frames were sent. */
    static class Terminal implements PeerQueryEvaluator.Output {
        final List<String> terminals = new ArrayList<>();

        @Override
        public void header(String kind) {
        }

        @Override
        public void body(byte[] bytes, int offset, int length) {
        }

        @Override
        public synchronized void end(long rows, long bytes) {
            terminals.add("E END " + rows);
        }

        @Override
        public synchronized void error(String code, String reason) {
            terminals.add("X " + code + " " + reason);
        }

        synchronized List<String> frames() {
            return List.copyOf(terminals);
        }
    }

    @ParameterizedTest(name = "{0} store, node stopping: {1}")
    @CsvSource({"memory, true", "memory, false", "native, true", "native, false"})
    void anIteratorAssertionIsTheStopDuringAShutdownAndADefectOutsideOne(String store, boolean shutdown,
            @TempDir Path dir) throws Exception {
        CountDownLatch inside = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        Sail base = store.equals("memory") ? new CountingSailWrapper(new MemoryStore(), 0)
                : new NativeStore(dir.toFile());
        Repository repo = throwingWhenLeft(base, inside, release, interrupted);
        // the branch CI failed on is the MemoryStore's, where a close from another thread is tolerated
        assertEquals(store.equals("memory"), PeerQueryEvaluator.toleratesTimerClose(repo));

        PeerQueryEvaluator evaluator = new PeerQueryEvaluator(repo, List.of(QueryAnswers.A), timer);
        Terminal out = new Terminal();
        // a deadline far past every wait below: neither the timer nor RDF4J's limit can end it first, however slow
        PeerQueryEvaluator.Evaluation evaluation = evaluator.evaluation(
                new PeerQueryRequest("sparql", 120_000, 1 << 20, List.of("srj"), "SELECT * { ?s ?p ?o }"), 120_000,
                1 << 20, out);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        workers.execute(() -> {
            try {
                evaluation.run();
            } catch (Throwable t) {
                thrown.set(t);
            }
        });
        assertTrue(inside.await(30, TimeUnit.SECONDS), "the worker reached the result's hasNext()");

        if (shutdown) {   // as PeerQueryServer.close() does, in its order: no Evaluation.stop, no cancel
            evaluator.stopping();
            timer.shutdownNow();
            workers.shutdownNow();
        } else {
            release.countDown();
        }
        workers.shutdown();
        assertTrue(workers.awaitTermination(30, TimeUnit.SECONDS), "the evaluation returned");

        if (shutdown) {
            assertTrue(interrupted.get(), "the shutdown's interrupt is what ended the wait in hasNext()");
            assertEquals(List.of("X unavailable the node is stopping"), out.frames());
            assertNull(thrown.get(), "a shutdown that went normally throws nothing from the worker");
        } else {
            assertFalse(interrupted.get(), "the release, not an interrupt, ended the wait in hasNext()");
            assertEquals(List.of("X unavailable evaluation failed: AssertionError"), out.frames());
            assertInstanceOf(AssertionError.class, thrown.get(), "a real assertion failure is still thrown");
        }
    }

    /**
     * RDF4J's own iterators can answer the shutdown's interrupt by ending, with no exception. Here the
     * interrupt lands as the header goes out, before the first row is read, so the answer would be short a row.
     */
    @ParameterizedTest(name = "{0} store: {1}")
    @CsvSource({
        "memory, srj, SELECT * { ?s ?p ?o FILTER(isLiteral(?o)) }",
        "native, srj, SELECT * { ?s ?p ?o FILTER(isLiteral(?o)) }",
        "memory, nt, CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o FILTER(isLiteral(?o)) }",
        "native, nt, CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o FILTER(isLiteral(?o)) }"})
    void anAnswerTheShutdownCutShortIsNotReportedAsComplete(String store, String kind, String query,
            @TempDir Path dir) throws Exception {
        Repository repo = withOneTriple(store, dir);
        PeerQueryEvaluator evaluator = new PeerQueryEvaluator(repo, List.of(QueryAnswers.A), timer);
        Terminal out = new Terminal() {
            @Override
            public void header(String k) {
                evaluator.stopping();   // PeerQueryServer.close(), in its order
                Thread.currentThread().interrupt();
            }
        };
        runOnWorker(evaluator.evaluation(new PeerQueryRequest("sparql", 120_000, 1 << 20, List.of(kind), query),
                120_000, 1 << 20, out));
        assertEquals(List.of("X unavailable the node is stopping"), out.frames());
    }

    /** An {@code ASK} has no header before its evaluation, so the interrupt is there from the start. */
    @ParameterizedTest(name = "{0} store")
    @CsvSource({"memory", "native"})
    void anAskTheShutdownCutShortIsNotReportedAsComplete(String store, @TempDir Path dir) throws Exception {
        Repository repo = withOneTriple(store, dir);
        PeerQueryEvaluator evaluator = new PeerQueryEvaluator(repo, List.of(QueryAnswers.A), timer);
        Terminal out = new Terminal();
        PeerQueryEvaluator.Evaluation evaluation = evaluator.evaluation(new PeerQueryRequest("sparql", 120_000,
                1 << 20, List.of("srj"), "ASK { ?s ?p ?o FILTER(isLiteral(?o)) }"), 120_000, 1 << 20, out);
        runOnWorker(() -> {
            evaluator.stopping();
            Thread.currentThread().interrupt();
            evaluation.run();
        });
        assertEquals(List.of("X unavailable the node is stopping"), out.frames());
    }

    /** A store that is shut down first interrupts the evaluation too, and nothing has called stopping(). */
    @Test
    void anAnswerAnyInterruptCutShortIsNotReportedAsComplete(@TempDir Path dir) throws Exception {
        PeerQueryEvaluator evaluator = new PeerQueryEvaluator(withOneTriple("memory", dir), List.of(QueryAnswers.A),
                timer);
        Terminal out = new Terminal() {
            @Override
            public void header(String k) {
                Thread.currentThread().interrupt();
            }
        };
        runOnWorker(evaluator.evaluation(new PeerQueryRequest("sparql", 120_000, 1 << 20, List.of("srj"),
                "SELECT * { ?s ?p ?o FILTER(isLiteral(?o)) }"), 120_000, 1 << 20, out));
        assertEquals(List.of("X unavailable the evaluation was interrupted"), out.frames());
    }

    /**
     * On a MemoryStore, RDF4J's own limit closes the result from its timer, and a result closed just then ends
     * quietly. With this node's timer held up, only the clock says the answer may be short.
     */
    @Test
    void anAnswerThatEndsPastTheDeadlineIsATimeoutThoughTheTimerIsLate(@TempDir Path dir) throws Exception {
        CountDownLatch busy = new CountDownLatch(1);
        timer.execute(() -> {
            try {
                busy.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        PeerQueryEvaluator evaluator = new PeerQueryEvaluator(withOneTriple("memory", dir), List.of(QueryAnswers.A),
                timer);
        Terminal out = new Terminal() {
            @Override
            public void header(String k) {
                long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
                while (System.nanoTime() < end) {
                    Thread.onSpinWait();   // past the 50 ms deadline, before RDF4J's limit of a whole second
                }
            }
        };
        runOnWorker(evaluator.evaluation(new PeerQueryRequest("sparql", 50, 1 << 20, List.of("srj"),
                "SELECT * { ?s ?p ?o FILTER(isLiteral(?o)) }"), 50, 1 << 20, out));
        busy.countDown();
        assertEquals(List.of("X timeout deadline of 50 ms passed"), out.frames());
    }

    private void runOnWorker(Runnable task) throws InterruptedException {
        workers.execute(task);
        workers.shutdown();
        assertTrue(workers.awaitTermination(30, TimeUnit.SECONDS), "the evaluation returned");
    }

    private Repository withOneTriple(String store, Path dir) {
        Repository repo = new SailRepository(store.equals("memory") ? new CountingSailWrapper(new MemoryStore(), 0)
                : new NativeStore(dir.toFile()));
        repo.init();
        repos.add(repo);
        addOneTriple(repo);
        return repo;
    }

    private static void addOneTriple(Repository repo) {
        try (RepositoryConnection c = repo.getConnection()) {
            c.add(SimpleValueFactory.getInstance().createIRI("urn:A:s"),
                    SimpleValueFactory.getInstance().createIRI("urn:p"),
                    SimpleValueFactory.getInstance().createLiteral("inA"), QueryAnswers.A);
        }
    }

    /**
     * A repository over {@code base} whose query results, in {@code hasNext()}, count {@code inside} down and wait for
     * {@code release} or an interrupt (which sets {@code interrupted}), then throw as RDF4J 5's
     * {@code FilterIteration.findNextElement} does.
     */
    private Repository throwingWhenLeft(Sail base, CountDownLatch inside, CountDownLatch release,
            AtomicBoolean interrupted) {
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
                                inside.countDown();
                                try {
                                    if (!release.await(30, TimeUnit.SECONDS)) {
                                        throw new IllegalStateException("neither released nor interrupted");
                                    }
                                } catch (InterruptedException e) {
                                    interrupted.set(true);
                                    Thread.currentThread().interrupt();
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
        addOneTriple(repo);
        return repo;
    }
}
