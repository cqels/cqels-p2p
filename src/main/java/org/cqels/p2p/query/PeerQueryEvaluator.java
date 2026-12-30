package org.cqels.p2p.query;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.query.BooleanQuery;
import org.eclipse.rdf4j.query.GraphQuery;
import org.eclipse.rdf4j.query.GraphQueryResult;
import org.eclipse.rdf4j.query.MalformedQueryException;
import org.eclipse.rdf4j.query.Query;
import org.eclipse.rdf4j.query.QueryInterruptedException;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.query.algebra.Service;
import org.eclipse.rdf4j.query.algebra.TupleExpr;
import org.eclipse.rdf4j.query.algebra.helpers.AbstractQueryModelVisitor;
import org.eclipse.rdf4j.query.impl.SimpleDataset;
import org.eclipse.rdf4j.query.parser.ParsedGraphQuery;
import org.eclipse.rdf4j.query.parser.ParsedQuery;
import org.eclipse.rdf4j.query.parser.QueryParserUtil;
import org.eclipse.rdf4j.query.resultio.sparqljson.SPARQLBooleanJSONWriter;
import org.eclipse.rdf4j.query.resultio.sparqljson.SPARQLResultsJSONWriter;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.RDFWriter;
import org.eclipse.rdf4j.rio.Rio;
import org.eclipse.rdf4j.rio.helpers.BasicWriterSettings;
import org.eclipse.rdf4j.sail.Sail;
import org.eclipse.rdf4j.sail.StackableSail;
import org.eclipse.rdf4j.sail.memory.MemoryStore;

import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Evaluates one peer query on the provider's repository, reading only the operator's graphs: the dataset's default
 * and named graphs are both exactly that list, which overrides any {@code FROM} or {@code FROM NAMED} of the text
 * (a graph not listed is invisible to plain patterns, to {@code GRAPH ?g} and to {@code GRAPH <iri>}). The text is
 * parsed first: an update or anything else that is not a query is {@code invalid}, and a {@code SERVICE} anywhere in
 * the algebra is {@code service-refused} before anything is evaluated. SELECT and ASK answer as SPARQL JSON results
 * ({@code srj}), CONSTRUCT and DESCRIBE as N-Triples ({@code nt}).
 *
 * <p>The deadline sends {@code X timeout} on time. How it stops the evaluation depends on the store. RDF4J
 * stops a query at its time limit by closing the query's iterators from a timer thread while the evaluating thread
 * is still inside them; before RDF4J 5.3.3 a NativeStore's B-tree iterators were not safe for that. This class
 * still treats every store but a {@code MemoryStore} as it did then: only where the base sail is a
 * {@code MemoryStore} does the evaluation carry RDF4J's limit and the deadline close the result. On any other
 * repository the evaluating thread stops at the next row and closes the result itself; a step that yields no row
 * (or an ASK) runs to its end, and its worker stays taken until then. With assertions enabled, RDF4J 5 can answer
 * a close from another thread on a {@code MemoryStore} (this evaluation's deadline or cancel, or RDF4J's own limit)
 * with an {@code AssertionError} in the evaluating thread. Once the evaluation is stopped or its deadline has passed
 * that error ends the evaluation as the stop does; while the node is stopping, whose interrupt can trip it on any
 * store, it is answered {@code unavailable} / the node is stopping and not thrown; in every other case it is
 * answered {@code unavailable} and thrown.
 *
 * <p>An evaluation that returns normally may still have been cut short, since RDF4J's iterators can answer an
 * interrupt or a close by ending as if out of rows. It is therefore answered {@code unavailable} when the node
 * is stopping or the thread was interrupted, and on a {@code MemoryStore} {@code timeout} when its deadline has passed,
 * even if it had in fact finished. On any other repository nothing closes the result from another thread, so only the
 * timer's {@code X timeout} decides there.
 */
public final class PeerQueryEvaluator {

    /** Where one response goes. After a terminal frame ({@code E} or {@code X}) nothing more is sent. */
    public interface Output {
        /** Sends {@code H}. @throws IOException once the response has ended */
        void header(String kind) throws IOException;

        /** Sends one {@code B} chunk and returns once it is written. @throws IOException once the response has ended */
        void body(byte[] bytes, int offset, int length) throws IOException;

        /** Sends {@code E}, unless the response has already ended. */
        void end(long rows, long bytes);

        /** Sends {@code X}, unless the response has already ended. */
        void error(String code, String reason);
    }

    private final Repository repository;
    private final SimpleDataset dataset = new SimpleDataset();
    private final ScheduledExecutorService timer;
    private final boolean timerClose;
    private volatile boolean stopping;

    /**
     * @param graphs the graphs a peer may read
     * @param timer  runs each evaluation's deadline: it sends {@code X timeout}, and on a {@code MemoryStore} closes
     *               the query result (an ASK has none to close: it stops at RDF4J's execution time limit, the
     *               deadline in whole seconds)
     */
    public PeerQueryEvaluator(Repository repository, List<IRI> graphs, ScheduledExecutorService timer) {
        this.repository = repository;
        this.timer = timer;
        this.timerClose = toleratesTimerClose(repository);
        for (IRI g : graphs) {
            dataset.addDefaultGraph(g);
            dataset.addNamedGraph(g);
        }
    }

    /**
     * One evaluation, to be {@link Evaluation#run run} on a worker thread.
     *
     * @param deadlineMs the deadline the responder grants, from when the evaluation starts
     * @param maxBytes   the largest body sent; past it the response is {@code X too-large}, never a short answer
     */
    public Evaluation evaluation(PeerQueryRequest request, long deadlineMs, long maxBytes, Output out) {
        return new Evaluation(request, deadlineMs, maxBytes, out);
    }

    /** Whether the algebra holds a {@code SERVICE} node, whatever its endpoint (a variable included) or SILENT. */
    static boolean hasService(TupleExpr expr) {
        boolean[] found = {false};
        expr.visit(new AbstractQueryModelVisitor<RuntimeException>() {
            @Override
            public void meet(Service node) {
                found[0] = true;
            }
        });
        return found[0];
    }

    /** Whether a close from another thread is known to be harmless: only where the base sail is a MemoryStore. */
    static boolean toleratesTimerClose(Repository repository) {
        if (!(repository instanceof SailRepository sailRepository)) {
            return false;
        }
        Sail sail = sailRepository.getSail();
        while (sail instanceof StackableSail stackable) {
            sail = stackable.getBaseSail();
        }
        return sail instanceof MemoryStore;
    }

    /**
     * The node is stopping: from now on an evaluation that ends, or fails, is answered {@code unavailable}, even if it
     * had read everything. A request refused before it is evaluated keeps its own code, and a response that has already
     * ended stays as it was sent.
     */
    public void stopping() {
        stopping = true;
    }

    /** {@code setMaxExecutionTime} counts whole seconds and reads 0 as no limit: round up, at least 1. */
    static int seconds(long deadlineMs) {
        return (int) Math.max(1, Math.min(Integer.MAX_VALUE, (deadlineMs + 999) / 1000));
    }

    public final class Evaluation implements Runnable {
        private final PeerQueryRequest request;
        private final long deadlineMs;
        private final long maxBytes;
        private final Output out;
        /**
         * The response has ended. {@link #run} sets it only once {@link #evaluate} is over, so while that runs it means
         * stopped: one state, so a thread that sees the stop cannot still claim the response for itself.
         */
        private final AtomicBoolean ended = new AtomicBoolean();
        private volatile AutoCloseable result;

        private Evaluation(PeerQueryRequest request, long deadlineMs, long maxBytes, Output out) {
            this.request = request;
            this.deadlineMs = deadlineMs;
            this.maxBytes = maxBytes;
            this.out = out;
        }

        @Override
        public void run() {
            ScheduledFuture<?> deadline = null;
            Chunks body = new Chunks();
            long startNanos = System.nanoTime();
            try {
                deadline = timer.schedule(() -> stop("timeout", "deadline of " + deadlineMs + " ms passed"), deadlineMs,
                        TimeUnit.MILLISECONDS);
                long rows = evaluate(body);
                // RDF4J's iterators can answer an interrupt, or a close by RDF4J's own limit, by ending as if out of
                // rows, so what looks complete may be cut short. stopping is set before the shutdown's
                // interrupt, so a cut by it always sees it; a store shut down first interrupts without stopping.
                if (stopping || Thread.currentThread().isInterrupted()) {
                    // read again: the shutdown may have come between the two checks above
                    fail("unavailable", stopping ? "the node is stopping" : "the evaluation was interrupted");
                    return;
                }
                if (timerClose && pastDeadline(startNanos)) {
                    fail("timeout", "deadline of " + deadlineMs + " ms passed");
                    return;
                }
                body.flush();
                if (ended.compareAndSet(false, true)) {
                    out.end(rows, body.total);
                }
            } catch (PeerQueryException e) {
                fail(e.code(), e.reason());
            } catch (RejectedExecutionException e) {
                fail("unavailable", "the node is stopping");   // its timer is shut down: no deadline could be kept
            } catch (Exception e) {
                if (stopping) {   // interrupted by the node's shutdown, whatever the store made of the interrupt
                    fail("unavailable", "the node is stopping");
                } else if (body.overCap) {
                    fail("too-large", "response over " + maxBytes + " bytes");
                } else if (e instanceof QueryInterruptedException) {
                    fail("timeout", "deadline of " + deadlineMs + " ms passed");
                } else {
                    fail("unavailable", "evaluation failed: " + e.getClass().getSimpleName());
                }
            } catch (AssertionError e) {
                // RDF4J 5 asserts an iterator's state in hasNext() and next(). Where the result takes a close from
                // another thread (timerClose: this evaluation's timer or cancel, RDF4J's own limit), that close trips
                // it while this thread is inside: once stopped or past the deadline the error is that close.
                // The node's shutdown reaches this thread only as an interrupt and never stops the evaluation
                // itself, so ended and the deadline say nothing then. As in the Exception branch, the shutdown
                // comes first, whatever the store made of the interrupt, on every store: the interrupt reaches a
                // persistent store's iterators too, though nothing else closes them from another thread.
                // PeerQueryServer.close() must call stopping() before shutdownNow(): the interrupt then happens
                // after the write, so an error the interrupt trips always sees stopping set.
                if (stopping) {
                    fail("unavailable", "the node is stopping");
                } else if (!timerClose || !(ended.get() || pastDeadline(startNanos))) {
                    fail("unavailable", "evaluation failed: " + e.getClass().getSimpleName());
                    throw e;
                } else {
                    fail("timeout", "deadline of " + deadlineMs + " ms passed");
                }
            } finally {
                if (deadline != null) {
                    deadline.cancel(false);
                }
                close();
            }
        }

        private boolean pastDeadline(long startNanos) {
            return System.nanoTime() - startNanos >= TimeUnit.MILLISECONDS.toNanos(deadlineMs);
        }

        /** The asker has gone: stop without an answer. */
        public void cancel() {
            stop(null, null);
        }

        /**
         * From the timer or the event loop: end the response with {@code code} (none for a cancel). On a
         * {@code MemoryStore} close the result too; elsewhere the evaluating thread stops at the next row.
         */
        private void stop(String code, String reason) {
            if (ended.compareAndSet(false, true) && code != null) {
                out.error(code, reason);
            }
            if (timerClose) {
                close();
            }
        }

        private void fail(String code, String reason) {
            if (ended.compareAndSet(false, true)) {
                out.error(code, reason);
            }
        }

        private void close() {
            AutoCloseable r = result;
            if (r != null) {
                try {
                    r.close();
                } catch (Exception ignored) {
                    // the result is being abandoned: its own failure to close changes nothing for the asker
                }
            }
        }

        private long evaluate(Chunks body) throws Exception {
            if (!"sparql".equals(request.lang())) {
                throw new PeerQueryException("unsupported", "query language " + request.lang());
            }
            ParsedQuery parsed;
            try {
                parsed = QueryParserUtil.parseQuery(QueryLanguage.SPARQL, request.text(), null);
            } catch (MalformedQueryException | IllegalArgumentException e) {
                throw new PeerQueryException("invalid", "not a SPARQL query");
            }
            if (hasService(parsed.getTupleExpr())) {
                throw new PeerQueryException("service-refused", "SERVICE is not evaluated for a peer");
            }
            String kind = parsed instanceof ParsedGraphQuery ? PeerQueryRequest.NT : PeerQueryRequest.SRJ;
            if (!request.accept().contains(kind)) {
                throw new PeerQueryException("unsupported", "the answer is " + kind + ", not accepted");
            }
            if (ended.get()) {   // cancelled before it started; an ASK below has no result a later cancel could close
                return 0;
            }
            try (RepositoryConnection c = repository.getConnection()) {
                Query q = c.prepareQuery(QueryLanguage.SPARQL, request.text());
                q.setDataset(dataset);
                if (timerClose) {
                    q.setMaxExecutionTime(seconds(deadlineMs));
                }
                if (q instanceof BooleanQuery bq) {
                    boolean answer = bq.evaluate();
                    out.header(kind);
                    new SPARQLBooleanJSONWriter(body).handleBoolean(answer);
                    return 1;
                }
                if (q instanceof TupleQuery tq) {
                    try (TupleQueryResult r = tq.evaluate()) {
                        result = r;
                        if (ended.get()) {
                            return 0;
                        }
                        out.header(kind);
                        SPARQLResultsJSONWriter w = new SPARQLResultsJSONWriter(body);
                        w.getWriterConfig().set(BasicWriterSettings.PRETTY_PRINT, false);
                        w.startQueryResult(r.getBindingNames());
                        long rows = 0;
                        while (!ended.get() && r.hasNext()) {
                            w.handleSolution(r.next());
                            rows++;
                        }
                        w.endQueryResult();
                        return rows;
                    }
                }
                try (GraphQueryResult r = ((GraphQuery) q).evaluate()) {
                    result = r;
                    if (ended.get()) {
                        return 0;
                    }
                    out.header(kind);
                    RDFWriter w = Rio.createWriter(RDFFormat.NTRIPLES, body);
                    w.startRDF();
                    long rows = 0;
                    while (!ended.get() && r.hasNext()) {
                        w.handleStatement(r.next());
                        rows++;
                    }
                    w.endRDF();
                    return rows;
                }
            }
        }

        /** Cuts the body into {@code B} chunks; refuses (without sending) any byte past {@code maxBytes}. */
        private final class Chunks extends OutputStream {
            private final byte[] buf = new byte[QueryLimits.CHUNK_BYTES];
            private int n;
            long total;
            boolean overCap;

            @Override
            public void write(int b) throws IOException {
                write(new byte[] {(byte) b}, 0, 1);
            }

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                if (ended.get()) {   // a closed result can end its iteration quietly: write nothing after a stop
                    throw new IOException("stopped");
                }
                if (total + len > maxBytes) {
                    overCap = true;
                    throw new IOException("response over " + maxBytes + " bytes");
                }
                total += len;
                while (len > 0) {
                    int k = Math.min(len, buf.length - n);
                    System.arraycopy(b, off, buf, n, k);
                    n += k;
                    off += k;
                    len -= k;
                    if (n == buf.length) {
                        flush();
                    }
                }
            }

            @Override
            public void flush() throws IOException {
                if (ended.get()) {
                    throw new IOException("stopped");
                }
                if (n > 0) {
                    out.body(buf, 0, n);
                    n = 0;
                }
            }
        }
    }
}
