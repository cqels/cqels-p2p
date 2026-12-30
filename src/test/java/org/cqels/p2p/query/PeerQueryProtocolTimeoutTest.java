package org.cqels.p2p.query;

import io.libp2p.core.Host;
import io.libp2p.core.Stream;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.cqels.engine.store.CountingSailWrapper;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;
import org.eclipse.rdf4j.sail.nativerdf.NativeStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * The asking side of {@code /cqels/query/1.0} accepts only a whole response: one that stops after {@code H}, is reset
 * mid-body, carries a frame longer than a chunk or a body past the request's {@code maxBytes}, or ends with an
 * {@code END} whose byte count does not match what arrived, is an error, never a short answer. And the responder
 * stops an evaluation whose asker resets the stream, freeing its slot well before the deadline.
 */
@Timeout(60)
class PeerQueryProtocolTimeoutTest {

    private final List<Host> hosts = new ArrayList<>();
    private final List<Repository> repos = new ArrayList<>();
    private PeerQueryServer server;

    @AfterEach
    void tearDown() throws Exception {
        if (server != null) {
            server.close();
        }
        for (Host h : hosts) {
            h.stop().get(10, TimeUnit.SECONDS);
        }
        repos.forEach(Repository::shutDown);
    }

    /** Answers every request with {@code script}, run on the stream's event loop once the request has arrived. */
    private static StrictProtocolBinding<Stream> scripted(Consumer<ChannelHandlerContext> script) {
        return new StrictProtocolBinding<Stream>(PeerQueryProtocol.PROTOCOL_ID,
                new ProtocolHandler<Stream>(Long.MAX_VALUE, Long.MAX_VALUE) {
                    @Override
                    protected CompletableFuture<Stream> onStartResponder(Stream stream) {
                        stream.pushHandler(new ChannelInboundHandlerAdapter() {
                            private boolean answered;

                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                                ((ByteBuf) msg).release();
                                if (!answered) {
                                    answered = true;
                                    script.accept(ctx);
                                }
                            }
                        });
                        return CompletableFuture.completedFuture(stream);
                    }
                }) { };
    }

    private Host host(StrictProtocolBinding<?> binding) throws Exception {
        HostBuilder b = new HostBuilder().keyType(KeyType.ED25519).listen("/ip4/127.0.0.1/tcp/0");
        if (binding != null) {
            b.protocol(binding);
        }
        Host h = b.build();
        h.start().get(30, TimeUnit.SECONDS);
        hosts.add(h);
        return h;
    }

    private static Multiaddr addr(Host h) {
        return Multiaddr.fromString(h.listenAddresses().get(0) + "/p2p/" + h.getPeerId().toBase58());
    }

    private static PeerQueryException failure(CompletableFuture<?> f) {
        ExecutionException e = assertThrows(ExecutionException.class, () -> f.get(30, TimeUnit.SECONDS));
        assertTrue(e.getCause() instanceof PeerQueryException, "a peer-query failure: " + e.getCause());
        return (PeerQueryException) e.getCause();
    }

    private String askScripted(Consumer<ChannelHandlerContext> script, long maxBytes) throws Exception {
        Host peer = host(scripted(script));
        Host asker = host(null);
        return failure(new PeerQueryClient(asker).query(addr(peer), "ASK {}", 5_000, maxBytes)).code();
    }

    private static ByteBuf frames(ByteBuf... parts) {
        ByteBuf all = Unpooled.buffer();
        for (ByteBuf p : parts) {
            all.writeBytes(p);
            p.release();
        }
        return all;
    }

    private static ByteBuf body(int n) {
        return QueryFrame.encode(QueryFrame.BODY, new byte[n], 0, n);
    }

    @Test
    void aResponseThatStopsAfterItsHeaderIsAnErrorWhenTheStreamCloses() throws Exception {
        assertEquals("truncated", askScripted(ctx -> {
            ctx.writeAndFlush(QueryFrame.encode(QueryFrame.HEADER, "OK srj"));
            ctx.executor().schedule(() -> {
                ctx.close();
            }, 300, TimeUnit.MILLISECONDS);
        }, 1 << 20));
    }

    @Test
    void aStreamResetMidBodyIsAnError() throws Exception {
        assertEquals("truncated", askScripted(ctx -> {
            ctx.writeAndFlush(frames(QueryFrame.encode(QueryFrame.HEADER, "OK srj"), body(100)));
            ctx.executor().schedule(() -> {
                ctx.channel().close();   // closing the child channel resets the stream
            }, 300, TimeUnit.MILLISECONDS);
        }, 1 << 20));
    }

    @Test
    void anEndWhoseByteCountDoesNotMatchIsAnError() throws Exception {
        assertEquals("truncated", askScripted(ctx -> ctx.writeAndFlush(frames(
                QueryFrame.encode(QueryFrame.HEADER, "OK srj"), body(10),
                QueryFrame.encode(QueryFrame.END, "END 1 11"))), 1 << 20));
    }

    @Test
    void aFrameLongerThanAChunkIsRefusedFromItsPrefix() throws Exception {
        assertEquals("too-large", askScripted(ctx -> ctx.writeAndFlush(frames(
                QueryFrame.encode(QueryFrame.HEADER, "OK srj"),
                Unpooled.buffer().writeInt(QueryLimits.CHUNK_BYTES + 2).writeByte(QueryFrame.BODY))), 1 << 20));
    }

    @Test
    void aBodyPastTheRequestsMaxBytesIsAnErrorNotATruncatedAnswer() throws Exception {
        assertEquals("too-large", askScripted(ctx -> ctx.writeAndFlush(frames(
                QueryFrame.encode(QueryFrame.HEADER, "OK srj"), body(60), body(60),
                QueryFrame.encode(QueryFrame.END, "END 1 120"))), 100));
    }

    @Test
    void aBodyPastTheAskersCeilingIsTooLargeWhateverMaxBytesAsks() throws Exception {
        int chunks = (int) (QueryLimits.RESPONSE_CEILING_BYTES / QueryLimits.CHUNK_BYTES) + 1;
        assertEquals("too-large", askScripted(ctx -> {
            ctx.write(QueryFrame.encode(QueryFrame.HEADER, "OK srj"));
            ByteBuf payload = Unpooled.wrappedBuffer(new byte[QueryLimits.CHUNK_BYTES]);   // one chunk, sent many times
            for (int i = 0; i < chunks; i++) {
                ctx.write(Unpooled.wrappedBuffer(Unpooled.buffer(5).writeInt(1 + QueryLimits.CHUNK_BYTES)
                        .writeByte(QueryFrame.BODY), payload.retainedDuplicate()));
            }
            payload.release();
            ctx.writeAndFlush(QueryFrame.encode(QueryFrame.END, "END 1 " + (long) chunks * QueryLimits.CHUNK_BYTES));
        }, Long.MAX_VALUE));
    }

    @Test
    void anErrCodeOtherThanLowerCaseLettersAndHyphensIsInvalid() throws Exception {
        for (String err : List.of("ERR Busy over", "ERR busy\u001b[2J over", "ERR <b>busy</b> over", "ERR  busy",
                "ERR " + "x".repeat(33))) {
            assertEquals("invalid", askScripted(ctx -> ctx.writeAndFlush(QueryFrame.encode(QueryFrame.ERROR, err)),
                    1 << 20), err);
        }
        assertEquals("policy-active", askScripted(ctx -> ctx.writeAndFlush(
                QueryFrame.encode(QueryFrame.ERROR, "ERR policy-active an access policy is in force")), 1 << 20));
        assertEquals("busy2", askScripted(ctx -> ctx.writeAndFlush(   // a later code with a digit is kept
                QueryFrame.encode(QueryFrame.ERROR, "ERR busy2 over")), 1 << 20));
    }

    @Test
    void anErrReasonIsShownWithoutControlCharactersAndCutShort() throws Exception {
        Host peer = host(scripted(ctx -> ctx.writeAndFlush(QueryFrame.encode(QueryFrame.ERROR,
                "ERR busy over\u001b[2J\r\n# peer=forged\u0085" + "y".repeat(1_000)))));
        Host asker = host(null);
        PeerQueryException e = failure(new PeerQueryClient(asker).query(addr(peer), "ASK {}", 5_000, 1 << 20));
        assertEquals("busy", e.code());
        assertTrue(e.reason().startsWith("over?[2J??# peer=forged?y"), e.reason());
        assertTrue(e.reason().length() <= PeerQueryClient.MAX_REASON_CHARS + 1, "length " + e.reason().length());
        assertTrue(e.reason().chars().noneMatch(Character::isISOControl), e.reason());
    }

    @Test
    void aHeaderThatIsNotExactlyOkAcceptedKindIsInvalid() throws Exception {
        for (String header : List.of("OK srj\n#x", "OK srj extra", "OK xml", "OK  srj", "OK", "OKsrj", "OK srj ")) {
            assertEquals("invalid", askScripted(ctx -> ctx.writeAndFlush(frames(
                    QueryFrame.encode(QueryFrame.HEADER, header), body(1),
                    QueryFrame.encode(QueryFrame.END, "END 1 1"))), 1 << 20), header);
        }
    }

    @Test
    void anEndThatIsNotExactlyEndRowsBytesIsInvalid() throws Exception {
        for (String end : List.of("END 1 1 ", "END 1  1", "END -1 1", "END 1")) {
            assertEquals("invalid", askScripted(ctx -> ctx.writeAndFlush(frames(
                    QueryFrame.encode(QueryFrame.HEADER, "OK srj"), body(1),
                    QueryFrame.encode(QueryFrame.END, end))), 1 << 20), end);
        }
    }

    @Test
    void anEmptyBodyFrameIsInvalid() throws Exception {
        // a provider could otherwise send empty frames without end: the byte bound would never trip
        assertEquals("invalid", askScripted(ctx -> ctx.writeAndFlush(frames(
                QueryFrame.encode(QueryFrame.HEADER, "OK srj"), body(0), body(1),
                QueryFrame.encode(QueryFrame.END, "END 1 1"))), 1 << 20));
    }

    @Test
    void anAllowedPeerWhoseRequestNeverCompletesIsClosedAtTheRequestTimeout() throws Exception {
        Repository repo = new SailRepository(new CountingSailWrapper(new MemoryStore(), 0));
        repo.init();
        repos.add(repo);
        Host asker = host(null);
        server = new PeerQueryServer(Set.of(asker.getPeerId()), repo, List.of(QueryAnswers.A), QueryLimits.defaults(),
                () -> false, null, 300);
        Host provider = host(PeerQueryProtocol.responder(server));
        Raw raw = raw(provider, asker, Unpooled.buffer().writeInt(100).writeByte(QueryFrame.REQUEST));
        raw.ended().get(10, TimeUnit.SECONDS);
        assertEquals(1, server.requestTimeouts());
        assertTrue(!raw.frame().isDone(), "closed without a frame");
        assertEquals(Map.of(), server.refused());
    }

    @Test
    void aRequestThatArrivesAfterTheServerClosedIsUnavailableNotBusy() throws Exception {
        Repository repo = new SailRepository(new CountingSailWrapper(new MemoryStore(), 0));
        repo.init();
        repos.add(repo);
        Host asker = host(null);
        PeerQueryServer closed = new PeerQueryServer(Set.of(asker.getPeerId()), repo, List.of(QueryAnswers.A),
                QueryLimits.defaults(), () -> false, null, 10_000);
        Host provider = host(PeerQueryProtocol.responder(closed));
        closed.close();   // the node stops its query workers before its host: a request can land in between
        PeerQueryException e = failure(new PeerQueryClient(asker).query(addr(provider), "ASK {}", 5_000, 1 << 20));
        assertEquals("unavailable", e.code(), e.reason());
    }

    @Test
    void aWholeScriptedResponseIsAnswered() throws Exception {
        Host peer = host(scripted(ctx -> ctx.writeAndFlush(frames(QueryFrame.encode(QueryFrame.HEADER, "OK srj"),
                body(60), body(40), QueryFrame.encode(QueryFrame.END, "END 3 100")))));
        Host asker = host(null);
        PeerQueryResult r = new PeerQueryClient(asker).query(addr(peer), "ASK {}", 5_000, 100).get(30, TimeUnit.SECONDS);
        assertEquals(100, r.body().length);
        assertEquals(3, r.rows());
        assertEquals(peer.getPeerId().toBase58(), r.peerId());
    }

    @Test
    void anAskerThatResetsTheStreamStopsTheEvaluationAndFreesItsSlot() throws Exception {
        Repository repo = new SailRepository(new CountingSailWrapper(new MemoryStore(), 0));
        repo.init();
        QueryAnswers.loadSlow(repo);
        Host asker = host(null);
        server = new PeerQueryServer(Set.of(asker.getPeerId()), repo, List.of(QueryAnswers.A),
                QueryLimits.defaults(), () -> false, null, 10_000);
        Host provider = host(PeerQueryProtocol.responder(server));
        byte[] request = new PeerQueryRequest("sparql", 20_000, 1 << 20, List.of("srj"), QueryAnswers.SLOW)
                .encode();
        CompletableFuture<Void> header = new CompletableFuture<>();
        Stream s = asker.getNetwork().connect(provider.getPeerId(), addr(provider))
                .thenCompose(c -> c.muxerSession().createStream(PeerQueryProtocol.initiator(stream ->
                        new ChannelInboundHandlerAdapter() {
                            @Override
                            public void handlerAdded(ChannelHandlerContext ctx) {
                                ctx.executor().execute(() -> ctx.writeAndFlush(
                                        QueryFrame.encode(QueryFrame.REQUEST, request, 0, request.length)));
                            }

                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                                ((ByteBuf) msg).release();
                                header.complete(null);
                            }
                        })).getController()).get(10, TimeUnit.SECONDS);
        // reset while the worker is inside the evaluation, past its header: no later write would notice the reset
        header.get(10, TimeUnit.SECONDS);
        await(() -> server.active() == 1, "the evaluation to run");
        Thread.sleep(200);
        long t0 = System.nanoTime();
        s.reset();
        await(() -> server.active() == 0, "the slot to free after the reset");
        long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertTrue(ms < 5_000, "freed " + ms + " ms after the reset, far before the 20 s deadline");
        assertEquals(0, server.served());
        assertEquals(Set.of(), server.refused().keySet(), "nothing was answered to a peer that left");
        repo.shutDown();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void closingTheServerStopsARunningEvaluationWithoutWaitingForItsDeadline(boolean nativeStore, @TempDir Path dir)
            throws Exception {
        Repository repo = nativeStore ? new SailRepository(new NativeStore(dir.toFile()))
                : new SailRepository(new CountingSailWrapper(new MemoryStore(), 0));
        repo.init();
        QueryAnswers.loadSlow(repo);
        Host asker = host(null);
        server = new PeerQueryServer(Set.of(asker.getPeerId()), repo, List.of(QueryAnswers.A),
                QueryLimits.defaults(), () -> false, null, 10_000);
        Host provider = host(PeerQueryProtocol.responder(server));
        CompletableFuture<PeerQueryResult> answer = new PeerQueryClient(asker).query(addr(provider), QueryAnswers.SLOW,
                20_000, 1 << 20);
        await(() -> server.active() == 1, "the evaluation to run");
        Thread.sleep(200);
        long t0 = System.nanoTime();
        server.close();
        long ms = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertEquals(0, server.active());
        assertTrue(ms < 5_000, "closed " + ms + " ms after the call, far before the 20 s deadline");
        server = null;
        PeerQueryException stopped = failure(answer);   // a stopping node, not a deadline the asker could raise
        assertEquals("unavailable", stopped.code(), stopped.reason());
        assertTrue(stopped.reason().contains("stopping"), stopped.reason());
        repo.shutDown();
    }

    /** What a raw asker saw: the text of the first frame, and when its stream was closed or half-closed under it. */
    private record Raw(CompletableFuture<String> frame, CompletableFuture<Long> ended) {
    }

    /** Sends {@code bytes} on a fresh stream to {@code provider} and keeps the stream open, as a hostile asker would. */
    private Raw raw(Host provider, Host asker, ByteBuf bytes) throws Exception {
        Raw raw = new Raw(new CompletableFuture<>(), new CompletableFuture<>());
        asker.getNetwork().connect(provider.getPeerId(), addr(provider))
                .thenCompose(c -> c.muxerSession().createStream(PeerQueryProtocol.initiator(stream ->
                        new ChannelInboundHandlerAdapter() {
                            private final ByteBuf cumulation = Unpooled.buffer();

                            @Override
                            public void handlerAdded(ChannelHandlerContext ctx) {
                                ctx.executor().execute(() -> ctx.writeAndFlush(bytes));
                            }

                            @Override
                            public void channelRead(ChannelHandlerContext ctx, Object msg) {
                                cumulation.writeBytes((ByteBuf) msg);
                                ((ByteBuf) msg).release();
                                try {
                                    QueryFrame f = QueryFrame.next(cumulation, 1 << 20);
                                    if (f != null) {
                                        raw.frame().complete(f.text());
                                    }
                                } catch (PeerQueryException e) {
                                    raw.frame().complete("unreadable " + e.code());
                                }
                            }

                            @Override
                            public void channelInactive(ChannelHandlerContext ctx) {
                                raw.ended().complete(System.nanoTime());
                                ctx.fireChannelInactive();
                            }
                        })).getController()).get(10, TimeUnit.SECONDS);
        return raw;
    }

    private PeerQueryServer strangerServer() {
        Repository repo = new SailRepository(new CountingSailWrapper(new MemoryStore(), 0));
        repo.init();
        repos.add(repo);
        return new PeerQueryServer(Set.of(), repo, List.of(QueryAnswers.A), QueryLimits.defaults(), () -> false, null,
                10_000);
    }

    @Test
    void aStrangerWithAnOverLimitPrefixOrAnUnfinishedFrameIsUnauthorisedNotTooLargeNorTimedOut() throws Exception {
        server = strangerServer();
        Host provider = host(PeerQueryProtocol.responder(server));
        Host stranger = host(null);
        // a prefix far over the limit: were the text read first, the answer would be too-large
        Raw over = raw(provider, stranger, Unpooled.buffer().writeInt(Integer.MAX_VALUE).writeByte(QueryFrame.REQUEST));
        assertEquals("ERR unauthorised peer not allowed", over.frame().get(10, TimeUnit.SECONDS));
        // a frame that never finishes: were the text awaited, nothing would arrive before the request timeout
        Raw unfinished = raw(provider, stranger, Unpooled.buffer().writeInt(100).writeByte(QueryFrame.REQUEST));
        assertEquals("ERR unauthorised peer not allowed", unfinished.frame().get(5, TimeUnit.SECONDS));
        assertEquals(Map.of("unauthorised", 2L), server.refused());
        assertEquals(0, server.requestTimeouts());
    }

    @Test
    void aRefusedStreamIsEndedByTheResponderWithoutWaitingOutTheLinger() throws Exception {
        server = strangerServer();
        Host provider = host(PeerQueryProtocol.responder(server));
        Host stranger = host(null);
        Raw raw = raw(provider, stranger, Unpooled.buffer().writeInt(Integer.MAX_VALUE).writeByte(QueryFrame.REQUEST));
        assertEquals("ERR unauthorised peer not allowed", raw.frame().get(10, TimeUnit.SECONDS));
        long seen = System.nanoTime();
        long ended = raw.ended().get(PeerQueryServer.RESPONDER_LINGER_MS / 2, TimeUnit.MILLISECONDS);
        assertTrue(TimeUnit.NANOSECONDS.toMillis(ended - seen) < PeerQueryServer.RESPONDER_LINGER_MS / 2);
    }

    private static void await(java.util.function.BooleanSupplier c, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!c.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("timed out waiting for " + what);
            }
            Thread.sleep(10);
        }
    }
}
