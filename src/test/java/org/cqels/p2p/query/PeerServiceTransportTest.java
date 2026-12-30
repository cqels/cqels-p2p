package org.cqels.p2p.query;

import io.libp2p.core.Host;
import io.libp2p.core.Stream;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.embedded.EmbeddedChannel;
import org.cqels.engine.federation.FederationPrincipal;
import org.cqels.engine.federation.ServiceInvocation;
import org.cqels.engine.federation.ServiceTransportException;
import org.cqels.engine.federation.ServiceTransportException.Kind;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link PeerServiceTransport} against a scripted peer, and the absolute-deadline overload of
 * {@link PeerQueryClient}. Each failure code lands in its class, an undeclared name is
 * refused with nothing dialled, and an answer that has not arrived by the deadline ends there, with the stream closed.
 */
@Timeout(120)
class PeerServiceTransportTest {

    private static final String TEXT = "SELECT * WHERE { ?s ?p ?o\n}";
    private static final FederationPrincipal WHO = FederationPrincipal.authenticated("alice-1537");
    private static final String SRJ = "{\"head\":{\"vars\":[\"s\"]},\"results\":{\"bindings\":[]}}";

    /** What one asker did at a scripted peer: each test has an asker of its own, so a PeerID of its own. */
    private static final class Track {
        final AtomicInteger streams = new AtomicInteger();
        final AtomicInteger closedStreams = new AtomicInteger();
        final AtomicReference<String> lastHeader = new AtomicReference<>();
        final AtomicReference<String> lastRequest = new AtomicReference<>();
    }

    /** The scripted peer, shared by the tests (a fresh pair of hosts per test cost about 4 s each). */
    private static Host peer;
    /** What the scripted peers do with the next request, on the stream's event loop; reset before each test. */
    private static final AtomicReference<Consumer<ChannelHandlerContext>> script = new AtomicReference<>();
    private static final Map<String, Track> TRACKS = new ConcurrentHashMap<>();

    private final List<Host> hosts = new ArrayList<>();
    /** Streams the scripted peer was opened by this test's asker, and how many of them have closed. */
    private AtomicInteger streams;
    private AtomicInteger closedStreams;
    /** The request header, and the whole request payload, of the last request this test's asker sent the peer. */
    private AtomicReference<String> lastHeader;
    private AtomicReference<String> lastRequest;
    private Host asker;
    private PeerServiceTransport transport;

    @BeforeAll
    static void startPeer() throws Exception {
        peer = start(scripted());
    }

    @AfterAll
    static void stopPeer() throws Exception {
        peer.stop().get(10, TimeUnit.SECONDS);
    }

    @BeforeEach
    void setUp() throws Exception {
        script.set(null);
        asker = host(null);
        Track t = TRACKS.computeIfAbsent(asker.getPeerId().toBase58(), k -> new Track());
        streams = t.streams;
        closedStreams = t.closedStreams;
        lastHeader = t.lastHeader;
        lastRequest = t.lastRequest;
        transport = transport(Map.of("p", addr(peer)));
    }

    @AfterEach
    void tearDown() throws Exception {
        for (Host h : hosts) {
            h.stop().get(10, TimeUnit.SECONDS);
        }
    }

    private PeerServiceTransport transport(Map<String, Multiaddr> peers) {
        return new PeerServiceTransport(peers, new PeerQueryClient(asker));
    }

    /** Runs {@link #script} on every request once it has arrived; counts streams and their closing, by asker. */
    private static StrictProtocolBinding<Stream> scripted() {
        return new StrictProtocolBinding<Stream>(PeerQueryProtocol.PROTOCOL_ID,
                new ProtocolHandler<Stream>(Long.MAX_VALUE, Long.MAX_VALUE) {
                    @Override
                    protected CompletableFuture<Stream> onStartResponder(Stream stream) {
                        Track track = TRACKS.computeIfAbsent(stream.remotePeerId().toBase58(), k -> new Track());
                        track.streams.incrementAndGet();
                        stream.pushHandler(new ChannelInboundHandlerAdapter() {
                            private boolean answered;

                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                                ByteBuf in = (ByteBuf) msg;
                                if (!answered && in.readableBytes() > 5) {
                                    String payload = in.toString(in.readerIndex() + 5, in.readableBytes() - 5,
                                            StandardCharsets.UTF_8);
                                    track.lastRequest.set(payload);
                                    track.lastHeader.set(payload.substring(0, Math.max(0, payload.indexOf('\n'))));
                                }
                                in.release();
                                if (!answered) {
                                    answered = true;
                                    Consumer<ChannelHandlerContext> s = script.get();
                                    if (s != null) {
                                        s.accept(ctx);
                                    }
                                }
                            }

                            @Override
                            public void channelInactive(ChannelHandlerContext ctx) {
                                track.closedStreams.incrementAndGet();
                                ctx.fireChannelInactive();
                            }
                        });
                        return CompletableFuture.completedFuture(stream);
                    }
                }) { };
    }

    /** A host of this test only, stopped after it. */
    private Host host(StrictProtocolBinding<?> binding) throws Exception {
        Host h = start(binding);
        hosts.add(h);
        return h;
    }

    private static Host start(StrictProtocolBinding<?> binding) throws Exception {
        HostBuilder b = new HostBuilder().keyType(KeyType.ED25519).listen("/ip4/127.0.0.1/tcp/0");
        if (binding != null) {
            b.protocol(binding);
        }
        Host h = b.build();
        h.start().get(30, TimeUnit.SECONDS);
        return h;
    }

    private static Multiaddr addr(Host h) {
        return Multiaddr.fromString(h.listenAddresses().get(0) + "/p2p/" + h.getPeerId().toBase58());
    }

    private static ServiceInvocation invocation(String name, long ms, boolean evaluationBound, long maxBytes) {
        return new ServiceInvocation(PeerServiceTransport.PREFIX + name, TEXT, Instant.now().plusMillis(ms),
                evaluationBound, maxBytes, WHO);
    }

    private static ServiceInvocation invocation() {
        return invocation("p", 10_000, false, 1 << 20);
    }

    private ServiceTransportException failure(ServiceInvocation inv) {
        return assertThrows(ServiceTransportException.class, () -> transport.select(inv));
    }

    private ServiceTransportException failure(Consumer<ChannelHandlerContext> answer) {
        script.set(answer);
        return failure(invocation());
    }

    private static Consumer<ChannelHandlerContext> err(String line) {
        return ctx -> ctx.writeAndFlush(QueryFrame.encode(QueryFrame.ERROR, line));
    }

    private static Consumer<ChannelHandlerContext> answer(String kind, String body) {
        byte[] b = body.getBytes(StandardCharsets.UTF_8);
        return ctx -> {
            ctx.write(QueryFrame.encode(QueryFrame.HEADER, "OK " + kind));
            ctx.write(QueryFrame.encode(QueryFrame.BODY, b, 0, b.length));
            ctx.writeAndFlush(QueryFrame.encode(QueryFrame.END, "END 0 " + b.length));
        };
    }

    // ------------------------------------------------------------------ the deadline overload

    @Test
    void theDeadlineOverloadClosesTheStreamAtTheDeadlineWithNoGrace() throws Exception {
        script.set(ctx -> { });   // reads the request and never answers
        long start = System.nanoTime();
        CompletableFuture<PeerQueryResult> f = new PeerQueryClient(asker).query(addr(peer), TEXT,
                Instant.now().plusMillis(800), 1 << 20);
        ExecutionException e = assertThrows(ExecutionException.class, () -> f.get(30, TimeUnit.SECONDS));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertTrue(e.getCause() instanceof PeerQueryException q && q.code().equals("timeout"), e.getCause().toString());
        assertTrue(elapsedMs >= 750, "not before the deadline: " + elapsedMs + " ms");
        // the relative method waits the deadline plus GRACE_MS (10 s); this one ends at the deadline
        assertTrue(elapsedMs < 800 + 3_000, "at the deadline, not " + elapsedMs + " ms");
        for (int i = 0; i < 100 && closedStreams.get() < 1; i++) {
            Thread.sleep(20);
        }
        assertEquals(1, closedStreams.get(), "the stream is closed at the deadline");
        String[] h = lastHeader.get().split(" ");
        long askedMs = Long.parseLong(h[3]);
        assertTrue(askedMs > 0 && askedMs <= 800, "the peer is asked for the time left: " + lastHeader.get());
    }

    @Test
    void theRelativeMethodStillWaitsItsGracePastTheDeadline() throws Exception {
        script.set(ctx -> { });
        CompletableFuture<PeerQueryResult> f = new PeerQueryClient(asker).query(addr(peer), TEXT, 300, 1 << 20);
        Thread.sleep(300 + 1_500);
        assertFalse(f.isDone(), "unchanged for the existing callers: the wait is the deadline plus GRACE_MS");
        assertEquals(0, closedStreams.get());
        f.cancel(true);
    }

    @Test
    void aDeadlineAlreadyPassedFailsWithNothingDialled() throws Exception {
        CompletableFuture<PeerQueryResult> f = new PeerQueryClient(asker).query(addr(peer), TEXT,
                Instant.now().minusMillis(1), 1 << 20);
        ExecutionException e = assertThrows(ExecutionException.class, () -> f.get(5, TimeUnit.SECONDS));
        assertEquals("timeout", ((PeerQueryException) e.getCause()).code());
        Thread.sleep(500);   // a dial started anyway would have connected by now (a few ms on loopback)
        assertEquals(0, streams.get());
        assertTrue(asker.getNetwork().getConnections().isEmpty(), "nothing dialled");
    }

    @Test
    void aRequestTheAskerGaveUpOnWhileConnectingNeverReachesThePeer() throws Exception {
        // cancelled as soon as it is issued, so before the connection, which is set up asynchronously, is up; a
        // deadline firing during the connection takes the same path (the answer is done when the connection is)
        CompletableFuture<PeerQueryResult> cancelled = new PeerQueryClient(asker).query(addr(peer), TEXT,
                Instant.now().plusSeconds(10), 1 << 20);
        cancelled.cancel(true);
        for (int i = 0; i < 250 && asker.getNetwork().getConnections().isEmpty(); i++) {
            Thread.sleep(20);   // until the connection the dial started is up
        }
        assertFalse(asker.getNetwork().getConnections().isEmpty(), "the dial itself went ahead");
        Thread.sleep(500);
        assertEquals(0, streams.get(), "no stream, so no request, reached the peer");
    }

    // ------------------------------------------------------------------ admission

    @Test
    void anUndeclaredNameIsRefusedWithNothingDialled() throws Exception {
        for (String iri : List.of("urn:cqels:peer:nobody", "urn:cqels:peer:", "urn:cqels:peer:P", "urn:cqels:peer:p/x",
                "urn:other:p", PeerServiceTransport.PREFIX + addr(peer))) {
            ServiceTransportException e = assertThrows(ServiceTransportException.class, () -> transport.admit(iri), iri);
            assertEquals(Kind.REFUSED, e.kind(), iri);
            assertTrue(e.getMessage().contains("CQELS_P2P_QUERY_PEERS"), e.getMessage());
            ServiceTransportException s = assertThrows(ServiceTransportException.class, () -> transport.select(
                    new ServiceInvocation(iri, TEXT, Instant.now().plusSeconds(5), false, 1 << 20, WHO)), iri);
            assertEquals(Kind.REFUSED, s.kind(), iri);
        }
        transport.admit("urn:cqels:peer:p");   // the declared one is admitted
        assertEquals(12, transport.refusedUndeclared());
        assertEquals(0, transport.counters().get("p").requests());
        assertEquals(0, streams.get(), "no stream");
        assertTrue(asker.getNetwork().getConnections().isEmpty(), "no dial");
    }

    @Test
    void aClosedTransportRefusesWithNothingDialled() {
        transport.close();
        assertEquals(Kind.REFUSED, assertThrows(ServiceTransportException.class,
                () -> transport.admit("urn:cqels:peer:p")).kind());
        assertEquals(Kind.REFUSED, failure(invocation()).kind());
        assertEquals(0, streams.get());
        assertEquals(0, transport.counters().get("p").requests());
    }

    @Test
    void withNoDeclaredPeerEveryNameIsRefused() {
        PeerServiceTransport none = new PeerServiceTransport(Map.of(), (PeerQueryClient) null);
        assertEquals(Kind.REFUSED, assertThrows(ServiceTransportException.class,
                () -> none.admit("urn:cqels:peer:p")).kind());
        assertTrue(none.counters().isEmpty());
    }

    // ------------------------------------------------------------------ answers and failures

    @Test
    void aWholeSrjAnswerIsReturnedAsSentAndCounted() throws Exception {
        script.set(answer("srj", SRJ));
        byte[] body = transport.select(invocation());
        assertArrayEquals(SRJ.getBytes(StandardCharsets.UTF_8), body);
        PeerServiceTransport.Counters c = transport.counters().get("p");
        assertEquals(1, c.requests());
        assertEquals(1, c.answered());
        assertEquals(body.length, c.bytes());
        assertEquals(peer.getPeerId().toBase58(), c.peerId());
        String[] h = lastHeader.get().split(" ");
        assertEquals(String.valueOf(1 << 20), h[4], "the remaining byte budget is the maxBytes asked");
    }

    /** {code sent in ERR, kind, credential refused}. */
    private static final List<Object[]> ERR_CODES = List.of(
            new Object[]{"busy", Kind.TRANSIENT, false},
            new Object[]{"timeout", Kind.TRANSIENT, false},
            new Object[]{"unavailable", Kind.TRANSIENT, false},
            new Object[]{"unauthorised", Kind.DEFINITIVE, true},
            new Object[]{"policy-active", Kind.DEFINITIVE, true},
            new Object[]{"service-refused", Kind.DEFINITIVE, false},
            new Object[]{"invalid", Kind.DEFINITIVE, false},
            new Object[]{"unsupported", Kind.DEFINITIVE, false},
            new Object[]{"busy2", Kind.DEFINITIVE, false},           // a code this node does not know
            new Object[]{"truncated", Kind.TRANSIENT, false},        // one the asker sets, here sent by the peer
            new Object[]{"unreachable", Kind.TRANSIENT, false});

    @Test
    void eachErrCodeLandsInItsClass() {
        Map<String, String> wrong = new LinkedHashMap<>();
        for (Object[] row : ERR_CODES) {
            String code = (String) row[0];
            ServiceTransportException e = failure(err("ERR " + code + " the reason"));
            if (e.kind() != row[1] || e.credentialRefused() != (boolean) row[2] || !code.equals(e.code())
                    || e.local() || e.evaluationDeadline()) {
                wrong.put(code, e.kind() + " credentialRefused=" + e.credentialRefused() + " code=" + e.code()
                        + " local=" + e.local() + " evaluationDeadline=" + e.evaluationDeadline());
            }
        }
        assertTrue(wrong.isEmpty(), wrong.toString());
        PeerServiceTransport.Counters c = transport.counters().get("p");
        assertEquals(ERR_CODES.size(), c.requests());
        assertEquals(5, c.transientFailures());
        assertEquals(6, c.definitiveFailures());
        assertEquals(0, c.answered());
    }

    @Test
    void aResponseWithoutItsEndIsTransient() {
        ServiceTransportException e = failure(ctx -> {
            ctx.writeAndFlush(QueryFrame.encode(QueryFrame.HEADER, "OK srj"));
            ctx.executor().schedule(() -> {
                ctx.close();
            }, 200, TimeUnit.MILLISECONDS);
        });
        assertEquals(Kind.TRANSIENT, e.kind());
        assertEquals("truncated", e.code());
    }

    @Test
    void aPeerThatCannotBeReachedIsTransient() throws Exception {
        Host gone = host(scripted());
        Multiaddr at = addr(gone);
        gone.stop().get(10, TimeUnit.SECONDS);
        hosts.remove(gone);
        transport = transport(Map.of("gone", at));
        ServiceTransportException e = failure(invocation("gone", 10_000, false, 1 << 20));
        assertEquals(Kind.TRANSIENT, e.kind());
        assertEquals("unreachable", e.code());
    }

    @Test
    void aPeerThatDoesNotServeTheProtocolIsDefinitive() throws Exception {
        transport = transport(Map.of("plain", addr(host(null))));
        ServiceTransportException e = failure(invocation("plain", 10_000, false, 1 << 20));
        assertEquals(Kind.DEFINITIVE, e.kind());
        assertEquals("unsupported", e.code());
    }

    @Test
    void anAnswerThatIsNotSparqlJsonResultsIsDefinitive() {
        ServiceTransportException e = failure(answer("nt", "<urn:a> <urn:b> <urn:c> .\n"));
        assertEquals(Kind.DEFINITIVE, e.kind());
        assertEquals("invalid", e.code());
    }

    @Test
    void tooLargeIsTheEvaluationsByteCapUnlessThePeerSetItAfterTheBudgetSentWasCut() {
        // the asker's own bound: the body passes the budget sent
        script.set(answer("srj", SRJ));
        ServiceTransportException asker = failure(invocation("p", 10_000, false, 10));
        assertEquals(Kind.REFUSED, asker.kind());
        assertTrue(asker.local());
        // the peer's, against the budget as sent
        ServiceTransportException peerAtBudget = failure(err("ERR too-large response over 10 bytes"));
        assertEquals(Kind.REFUSED, peerAtBudget.kind());
        // the peer's, when the budget sent was cut to the asker's ceiling: the peer's own limit, not the evaluation's
        script.set(err("ERR too-large response over 8388608 bytes"));
        ServiceTransportException peerCut = failure(invocation("p", 10_000, false,
                QueryLimits.RESPONSE_CEILING_BYTES + 1));
        assertEquals(Kind.DEFINITIVE, peerCut.kind());
        assertEquals("too-large", peerCut.code());
        assertEquals(String.valueOf(QueryLimits.RESPONSE_CEILING_BYTES), lastHeader.get().split(" ")[4]);
        PeerServiceTransport.Counters c = transport.counters().get("p");
        assertEquals(2, c.refused());
        assertEquals(1, c.definitiveFailures());
    }

    @Test
    void tooLargeSaysWhichLimitItWasAsFarAsThatCanBeTold() {
        ServiceInvocation budget = invocation("p", 10_000, false, 1_000);
        ServiceInvocation big = invocation("p", 10_000, false, QueryLimits.RESPONSE_CEILING_BYTES + 1);
        long ceiling = QueryLimits.RESPONSE_CEILING_BYTES;
        // {exception, invocation, budget cut, kind, the message's start}
        Object[][] cases = {
                {new PeerQueryException("too-large", "response over 1000 bytes"), budget, false, Kind.REFUSED,
                        "the answer passed the evaluation's remaining byte budget of 1000 bytes"},
                {new PeerQueryException("too-large", "response over " + ceiling + " bytes"), big, true, Kind.REFUSED,
                        "the answer passed the asker's ceiling of " + ceiling + " bytes"},
                {new PeerQueryException("too-large", "frame of 70000 bytes exceeds 65537"), budget, false, Kind.REFUSED,
                        "refused as too large (frame of 70000 bytes exceeds 65537)"},
                {new PeerQueryException("too-large", "query text over 65536 bytes", null, true), budget, false,
                        Kind.REFUSED, "the peer refused as too large (the byte budget sent, 1000 bytes, its own limit "
                        + "or its limit on the query text): query text over 65536 bytes"},
                {new PeerQueryException("too-large", "response over 8388608 bytes", null, true), big, true,
                        Kind.DEFINITIVE, "the peer refused as too large (the budget sent, cut to the asker's ceiling of "
                        + ceiling + " bytes, its own limit or its limit on the query text)"}};
        for (Object[] c : cases) {
            ServiceTransportException e = PeerServiceTransport.failure((Throwable) c[0], (ServiceInvocation) c[1],
                    (boolean) c[2]);
            assertEquals(c[3], e.kind(), e.getMessage());
            assertEquals("too-large", e.code());
            assertTrue(e.getMessage().startsWith((String) c[4]), e.getMessage());
        }
    }

    @Test
    void aCauseThatIsNotAPeerQueryFailureIsALocalDefinitiveFailure() {
        ServiceTransportException e = PeerServiceTransport.failure(new IllegalStateException("a bug"), invocation(),
                false);
        assertEquals(Kind.DEFINITIVE, e.kind());
        assertTrue(e.local(), "not the peer's: SILENT does not cover it");
        assertEquals(null, e.code());
        assertTrue(e.getMessage().contains(IllegalStateException.class.getName()), e.getMessage());
    }

    @Test
    void aLocalFailureThroughSelectIsCountedAsLocalNotAgainstThePeer() {
        PeerServiceTransport t = new PeerServiceTransport(Map.of("p", addr(peer)),
                (addr, text, deadline, maxBytes) -> CompletableFuture.failedFuture(new IllegalStateException("a bug")));
        ServiceTransportException e = assertThrows(ServiceTransportException.class, () -> t.select(invocation()));
        assertEquals(Kind.DEFINITIVE, e.kind());
        assertTrue(e.local(), "this node's own failure");
        PeerServiceTransport.Counters c = t.counters().get("p");
        assertEquals(1, c.requests());
        assertEquals(1, c.localFailures());
        assertEquals(0, c.definitiveFailures(), "not counted against the peer");
        assertEquals(0, c.transientFailures());
    }

    @Test
    void aReaderWhoseAnswerIsDoneWritesNoRequestWhenItIsAdded() {
        // the stream opened during the negotiation, after the deadline or a cancel: the deferred write is skipped
        PeerQueryClient.Reader given = new PeerQueryClient.Reader(new byte[]{'Q'}, 100, List.of("srj"));
        given.answer.completeExceptionally(new PeerQueryException("timeout", "the asker gave up"));
        EmbeddedChannel late = new EmbeddedChannel(given);
        late.runPendingTasks();
        assertTrue(late.outboundMessages().isEmpty(), "no request written");
        late.finishAndReleaseAll();
        // the control: a reader still waiting writes its request
        EmbeddedChannel live = new EmbeddedChannel(new PeerQueryClient.Reader(new byte[]{'Q'}, 100, List.of("srj")));
        live.runPendingTasks();
        ByteBuf written = live.readOutbound();
        assertTrue(written != null && written.readableBytes() > 0, "the request is written");
        written.release();
        live.finishAndReleaseAll();
    }

    @Test
    void aTimeoutIsTheEvaluationsDeadlineOnlyOnceThatDeadlineHasPassed() {
        // the peer's own cap fired, the evaluation's deadline still ahead: covered by SILENT
        script.set(err("ERR timeout the granted deadline passed"));
        ServiceTransportException fromPeer = failure(invocation("p", 10_000, true, 1 << 20));
        assertEquals(Kind.TRANSIENT, fromPeer.kind());
        assertFalse(fromPeer.evaluationDeadline(), "the evaluation's deadline has not passed");
        // the asker's own bound (the 24 h ceiling, say) before an evaluation-bound deadline further away
        ServiceTransportException ceiling = PeerServiceTransport.failure(
                new PeerQueryException("timeout", "no whole answer within 86400000 ms"),
                invocation("p", 10_000, true, 1 << 20), false);
        assertFalse(ceiling.evaluationDeadline(), "the evaluation's deadline has not passed");
        // once it has passed, a timeout from either side is the evaluation's deadline
        ServiceInvocation passed = new ServiceInvocation(PeerServiceTransport.PREFIX + "p", TEXT,
                Instant.now().minusMillis(1), true, 1 << 20, WHO);
        assertTrue(PeerServiceTransport.failure(new PeerQueryException("timeout", "x"), passed, false)
                .evaluationDeadline());
        assertTrue(PeerServiceTransport.failure(new PeerQueryException("timeout", "x", null, true), passed, false)
                .evaluationDeadline());
    }

    @Test
    void aThreadAlreadyInterruptedDialsNothingAndCountsNothing() throws Exception {
        script.set(answer("srj", SRJ));
        Thread.currentThread().interrupt();
        ServiceTransportException e;
        try {
            e = assertThrows(ServiceTransportException.class, () -> transport.select(invocation()));
        } finally {
            assertTrue(Thread.interrupted(), "the flag is left set");   // and cleared here
        }
        assertEquals(Kind.INTERRUPTED, e.kind());
        Thread.sleep(500);
        assertEquals(0, streams.get());
        assertTrue(asker.getNetwork().getConnections().isEmpty(), "nothing dialled");
        PeerServiceTransport.Counters c = transport.counters().get("p");
        assertEquals(0, c.requests());
        assertEquals(0, c.interrupted());
    }

    @Test
    void noAnswerByAnEvaluationBoundDeadlineIsTheEvaluationsDeadline() {
        script.set(ctx -> { });
        long start = System.nanoTime();
        ServiceTransportException bound = failure(invocation("p", 600, true, 1 << 20));
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        assertEquals(Kind.TRANSIENT, bound.kind());
        assertEquals("timeout", bound.code());
        assertTrue(bound.evaluationDeadline(), "the evaluation's deadline bounded it");
        assertTrue(elapsedMs < 600 + 3_000, "ends at the deadline: " + elapsedMs + " ms");
        // bounded by the request timeout instead: a transient failure the engine may silence
        ServiceTransportException timeout = failure(invocation("p", 600, false, 1 << 20));
        assertEquals(Kind.TRANSIENT, timeout.kind());
        assertFalse(timeout.evaluationDeadline());
    }

    @Test
    void anInterruptEndsTheRequestClosesTheStreamAndKeepsTheFlag() throws Exception {
        script.set(ctx -> { });
        AtomicReference<ServiceTransportException> caught = new AtomicReference<>();
        AtomicReference<Boolean> flag = new AtomicReference<>();
        CountDownLatch done = new CountDownLatch(1);
        Thread t = new Thread(() -> {
            try {
                transport.select(invocation("p", 20_000, false, 1 << 20));
            } catch (ServiceTransportException e) {
                caught.set(e);
            } finally {
                flag.set(Thread.currentThread().isInterrupted());
                done.countDown();
            }
        });
        t.start();
        for (int i = 0; i < 250 && lastHeader.get() == null; i++) {
            Thread.sleep(20);   // until the request has reached the peer
        }
        t.interrupt();
        assertTrue(done.await(5, TimeUnit.SECONDS), "ends on the interrupt, well before the deadline");
        assertEquals(Kind.INTERRUPTED, caught.get().kind());
        assertTrue(flag.get(), "the interrupt flag is left set");
        for (int i = 0; i < 250 && closedStreams.get() < 1; i++) {
            Thread.sleep(20);
        }
        assertEquals(1, closedStreams.get(), "the stream is closed");
        assertEquals(1, transport.counters().get("p").interrupted());
    }

    @Test
    void aRequestInFlightWhenTheTransportClosesIsRefusedNotCountedAgainstThePeer() throws Exception {
        script.set(ctx -> { });
        CompletableFuture<ServiceTransportException> f = CompletableFuture.supplyAsync(
                () -> assertThrows(ServiceTransportException.class,
                        () -> transport.select(invocation("p", 1_000, false, 1 << 20))));
        for (int i = 0; i < 250 && lastHeader.get() == null; i++) {
            Thread.sleep(20);
        }
        transport.close();
        ServiceTransportException e = f.get(10, TimeUnit.SECONDS);
        assertEquals(Kind.REFUSED, e.kind());
        PeerServiceTransport.Counters c = transport.counters().get("p");
        assertEquals(1, c.refused());
        assertEquals(0, c.transientFailures());
    }

    @Test
    void theRequestIsTheHeaderAndTheEnginesTextAloneNeverThePrincipal() throws Exception {
        script.set(answer("srj", SRJ));
        transport.select(invocation());
        String[] h = lastHeader.get().split(" ");
        assertEquals(List.of("QUERY", "1", "sparql"), List.of(h[0], h[1], h[2]), lastHeader.get());
        assertEquals(lastHeader.get() + "\n" + TEXT, lastRequest.get());
        assertFalse(lastRequest.get().contains(WHO.id()));
    }
}
