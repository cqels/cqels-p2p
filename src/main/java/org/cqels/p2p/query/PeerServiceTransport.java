package org.cqels.p2p.query;

import io.libp2p.core.multiformats.Multiaddr;
import org.cqels.engine.federation.ServiceInvocation;
import org.cqels.engine.federation.ServiceTransport;
import org.cqels.engine.federation.ServiceTransportException;
import org.cqels.engine.federation.ServiceTransportException.Kind;
import org.cqels.p2p.relay.HubRelayTransport;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A peer as an operator-named {@code SERVICE} target: the federation runtime's transport for
 * {@code SERVICE <urn:cqels:peer:NAME>}, where {@code NAME} is a peer declared in {@code CQELS_P2P_QUERY_PEERS}. Each
 * invocation is one {@code /cqels/query/1.0} request through {@link PeerQueryClient}, carrying the query text the
 * engine built, the time left until the invocation's absolute deadline and its remaining byte budget.
 *
 * <p><b>Admission, with no I/O.</b> The engine admits such an endpoint only when its federation settings name the exact
 * IRI; {@link #admit} then refuses a name not declared in {@code CQELS_P2P_QUERY_PEERS}, which is never resolved any
 * other way (a peer is never a {@code SERVICE} target because it is a peer). A refused name dials nothing.</p>
 *
 * <p><b>Identity.</b> The remote sees this node's PeerID, the identity of its libp2p host; the evaluation's principal and
 * any credential of the caller are never sent.</p>
 *
 * <p><b>Failures</b> are classified by the {@code /cqels/query/1.0} code:</p>
 * <ul>
 *   <li>transient: {@code busy}, {@code timeout}, {@code unavailable}, {@code truncated} (no {@code END}, or a byte
 *       count that does not match), {@code unreachable};</li>
 *   <li>definitive: {@code unauthorised} and {@code policy-active} (both a refusal of this node's identity, the
 *       analogue of HTTP 401 and 403), {@code service-refused}, {@code invalid}, {@code unsupported}, an answer that is
 *       not SPARQL JSON results, and any other code;</li>
 *   <li>{@code too-large}: refused on this side when the asker set it, or the responder set it against the byte
 *       budget sent; definitive when the responder set it after the budget sent was cut to
 *       {@link QueryLimits#RESPONSE_CEILING_BYTES}. The message says which limit it was, as far as that can be
 *       told;</li>
 *   <li>a failure of this node's own (an unexpected exception from the client) is a local definitive failure, as an
 *       unchecked exception from a transport is to the engine, and is not counted against the peer.</li>
 * </ul>
 * <p>A {@code timeout} is the evaluation's deadline only when the invocation is bounded by it and it has passed.</p>
 * <p>Once {@link #close closed}, every request is refused, and a request in flight that then fails is refused rather
 * than counted against its peer.</p>
 */
public final class PeerServiceTransport implements ServiceTransport, AutoCloseable {

    /** The endpoint IRI prefix this transport is registered for. */
    public static final String PREFIX = "urn:cqels:peer:";

    /** What the wait on an answer may run past the invocation's deadline, a backstop only: the client closes at it. */
    private static final long BACKSTOP_NANOS = TimeUnit.SECONDS.toNanos(1);

    private final Map<String, Multiaddr> peers;
    private final Querier client;
    private final Map<String, Counters> counters;
    private final AtomicLong refusedUndeclared = new AtomicLong();
    private volatile boolean closed;

    /**
     * @param peers  {@code CQELS_P2P_QUERY_PEERS}, by name; empty refuses every name
     * @param client the client that asks them, or null when {@code peers} is empty
     */
    public PeerServiceTransport(Map<String, Multiaddr> peers, PeerQueryClient client) {
        this(peers, client == null ? null : (Querier) client::query);
    }

    /** How a request is sent: {@link PeerQueryClient}'s absolute-deadline query, or a test's stand-in. */
    interface Querier {
        CompletableFuture<PeerQueryResult> query(Multiaddr addr, String text, Instant deadline, long maxBytes);
    }

    PeerServiceTransport(Map<String, Multiaddr> peers, Querier client) {
        if (!peers.isEmpty() && client == null) {
            throw new IllegalArgumentException("a client is needed to ask the declared peers");
        }
        this.peers = Map.copyOf(peers);
        this.client = client;
        Map<String, Counters> c = new LinkedHashMap<>();
        new TreeSet<>(peers.keySet()).forEach(name -> c.put(name, new Counters(peerIdOf(peers.get(name)))));
        this.counters = Collections.unmodifiableMap(c);
    }

    private static String peerIdOf(Multiaddr addr) {
        return HubRelayTransport.targetOf(addr).toBase58();
    }

    @Override
    public void admit(String endpointIri) throws ServiceTransportException {
        name(endpointIri);
    }

    /** The declared peer {@code endpointIri} names; refused, and counted, when it names none or this is closed. */
    private String name(String endpointIri) throws ServiceTransportException {
        if (closed) {
            throw new ServiceTransportException(Kind.REFUSED, null, "the peer transport is closed");
        }
        String name = endpointIri.startsWith(PREFIX) ? endpointIri.substring(PREFIX.length()) : null;
        if (name == null || !peers.containsKey(name)) {
            refusedUndeclared.incrementAndGet();
            throw new ServiceTransportException(Kind.REFUSED, null,
                    "it names no peer declared in CQELS_P2P_QUERY_PEERS; nothing was dialled");
        }
        return name;
    }

    @Override
    public byte[] select(ServiceInvocation invocation) throws ServiceTransportException {
        String name = name(invocation.endpointIri());
        Counters c = counters.get(name);
        long budget = invocation.maxBytes();
        if (budget <= 0) {   // the engine refuses this before calling; nothing is dialled
            c.refused.incrementAndGet();
            throw new ServiceTransportException(Kind.REFUSED, null, "no response bytes are left in the evaluation's budget");
        }
        if (Thread.currentThread().isInterrupted()) {   // nothing dialled, nothing counted; the flag stays set
            throw new ServiceTransportException(Kind.INTERRUPTED, null, "interrupted before asking peer " + name);
        }
        c.requests.incrementAndGet();
        long maxBytes = Math.min(budget, QueryLimits.RESPONSE_CEILING_BYTES);
        CompletableFuture<PeerQueryResult> answer = client.query(peers.get(name), invocation.queryText(),
                invocation.deadline(), maxBytes);
        PeerQueryResult r;
        try {
            r = answer.get(remainingNanos(invocation.deadline()) + BACKSTOP_NANOS, TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            answer.cancel(true);   // closes the stream
            Thread.currentThread().interrupt();
            c.interrupted.incrementAndGet();
            throw new ServiceTransportException(Kind.INTERRUPTED, null, "interrupted while asking peer " + name);
        } catch (TimeoutException e) {
            answer.cancel(true);
            throw counted(c, failure(new PeerQueryException("timeout", "no whole answer by the deadline"), invocation,
                    maxBytes < budget));
        } catch (ExecutionException e) {
            throw counted(c, failure(e.getCause(), invocation, maxBytes < budget));
        }
        if (!PeerQueryRequest.SRJ.equals(r.kind())) {
            throw counted(c, new ServiceTransportException(Kind.DEFINITIVE, "invalid",
                    "the peer answered " + r.kind() + ", not SPARQL JSON results"));
        }
        c.answered.incrementAndGet();
        c.bytes.addAndGet(r.body().length);
        return r.body();
    }

    private static long remainingNanos(Instant deadline) {
        try {
            return Math.max(0, Duration.between(Instant.now(), deadline).toNanos());
        } catch (ArithmeticException e) {
            return Long.MAX_VALUE / 4;
        }
    }

    /** Counts {@code e} against its peer; once this transport is closed, a failure is a refusal of its own instead. */
    ServiceTransportException counted(Counters c, ServiceTransportException e) {
        if (closed && e.kind() != Kind.REFUSED) {
            c.refused.incrementAndGet();
            return new ServiceTransportException(Kind.REFUSED, null, "the peer transport closed during the request");
        }
        (e.local() && e.kind() == Kind.DEFINITIVE ? c.localFailures : switch (e.kind()) {
            case TRANSIENT -> c.transientFailures;
            case DEFINITIVE -> c.definitiveFailures;
            case REFUSED -> c.refused;
            case INTERRUPTED -> c.interrupted;
        }).incrementAndGet();
        return e;
    }

    /**
     * The class of a failure the client gave; an unknown code is definitive, and a cause
     * that is not a {@link PeerQueryException} is a local definitive failure.
     *
     * @param budgetCut whether the {@code maxBytes} sent was cut below the invocation's remaining budget to
     *                  {@link QueryLimits#RESPONSE_CEILING_BYTES}
     */
    static ServiceTransportException failure(Throwable cause, ServiceInvocation invocation, boolean budgetCut) {
        if (!(cause instanceof PeerQueryException q)) {
            return new ServiceTransportException(Kind.DEFINITIVE, null, "the peer query failed on this node with "
                    + (cause == null ? "no cause" : cause.getClass().getName()), true, false, false);
        }
        String code = q.code();
        String message = q.reason();
        return switch (code) {
            case "busy", "unavailable", "truncated", "unreachable" ->
                    new ServiceTransportException(Kind.TRANSIENT, code, message);
            case "timeout" -> new ServiceTransportException(Kind.TRANSIENT, code, message, false,
                    invocation.evaluationBound() && !Instant.now().isBefore(invocation.deadline()), false);
            case "unauthorised", "policy-active" ->
                    new ServiceTransportException(Kind.DEFINITIVE, code, message, false, false, true);
            case "too-large" -> tooLarge(q, invocation, budgetCut);
            default -> new ServiceTransportException(Kind.DEFINITIVE, code, message);
        };
    }

    /** {@code too-large}, its message naming the limit as far as it can be told. */
    private static ServiceTransportException tooLarge(PeerQueryException q, ServiceInvocation invocation,
            boolean budgetCut) {
        long sent = Math.min(invocation.maxBytes(), QueryLimits.RESPONSE_CEILING_BYTES);
        if (q.fromPeer()) {
            // the peer's own limit, its limit on the query text, or the budget sent: its code does not say which
            return budgetCut
                    ? new ServiceTransportException(Kind.DEFINITIVE, q.code(), "the peer refused as too large (the "
                            + "budget sent, cut to the asker's ceiling of " + sent + " bytes, its own limit or its limit "
                            + "on the query text): " + q.reason())
                    : new ServiceTransportException(Kind.REFUSED, q.code(), "the peer refused as too large (the byte "
                            + "budget sent, " + sent + " bytes, its own limit or its limit on the query text): "
                            + q.reason());
        }
        if (q.reason().startsWith("response over ")) {   // PeerQueryClient's bound on the body
            return new ServiceTransportException(Kind.REFUSED, q.code(), budgetCut
                    ? "the answer passed the asker's ceiling of " + sent + " bytes"
                    : "the answer passed the evaluation's remaining byte budget of " + sent + " bytes");
        }
        return new ServiceTransportException(Kind.REFUSED, q.code(), "refused as too large (" + q.reason() + ")");
    }

    /**
     * Refuses every later request, and turns a request in flight that then fails into a refusal of its own. Call it
     * before the host stops, so the requests it cuts are not counted against their peers. Idempotent.
     */
    @Override
    public void close() {
        closed = true;
    }

    /** Whether {@link #close} has been called. */
    public boolean closed() {
        return closed;
    }

    /** Admissions and requests refused because the endpoint named no declared peer. */
    public long refusedUndeclared() {
        return refusedUndeclared.get();
    }

    /** The counters of each declared peer, by name, sorted. */
    public Map<String, Counters> counters() {
        return counters;
    }

    /** One declared peer's counters: requests sent, and how each ended. */
    public static final class Counters {
        private final String peerId;
        private final AtomicLong requests = new AtomicLong();
        private final AtomicLong answered = new AtomicLong();
        private final AtomicLong transientFailures = new AtomicLong();
        private final AtomicLong definitiveFailures = new AtomicLong();
        private final AtomicLong refused = new AtomicLong();
        private final AtomicLong interrupted = new AtomicLong();
        private final AtomicLong localFailures = new AtomicLong();
        private final AtomicLong bytes = new AtomicLong();

        Counters(String peerId) {
            this.peerId = peerId;
        }

        /** The PeerID the operator's address names. */
        public String peerId() {
            return peerId;
        }

        /** Requests handed to the client: each one dials. */
        public long requests() {
            return requests.get();
        }

        /** Requests that returned a whole SPARQL JSON answer. */
        public long answered() {
            return answered.get();
        }

        public long transientFailures() {
            return transientFailures.get();
        }

        public long definitiveFailures() {
            return definitiveFailures.get();
        }

        /** Requests refused on this side: no budget left, an answer over it, or this transport closed. */
        public long refused() {
            return refused.get();
        }

        public long interrupted() {
            return interrupted.get();
        }

        /** Requests that failed on this node itself, not counted against the peer. */
        public long localFailures() {
            return localFailures.get();
        }

        /** Body bytes of the answered requests. */
        public long bytes() {
            return bytes.get();
        }
    }
}
