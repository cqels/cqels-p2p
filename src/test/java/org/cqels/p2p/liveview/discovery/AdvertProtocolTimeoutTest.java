package org.cqels.p2p.liveview.discovery;

import io.libp2p.core.Host;
import io.libp2p.core.Stream;
import io.libp2p.core.StreamPromise;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multistream.ProtocolBinding;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The listener side of {@code /cqels/lv/adverts/1.0} bounds a request it has not fully read: a peer that negotiates
 * the protocol and then sends nothing, or only part of a community frame, has its stream closed after the request
 * timeout, counted in {@link AdvertProtocol#requestTimeouts}; a complete request is answered and never counted.
 */
@Timeout(60)
class AdvertProtocolTimeoutTest {

    private static final long TIMEOUT_MS = 300;

    /** Negotiates the advert protocol and writes {@code bytes} (possibly none), never more; the controller is the stream. */
    private static final class Stalling extends StrictProtocolBinding<Stream> {
        Stalling(byte[] bytes) {
            super(AdvertProtocol.PROTOCOL_ID, new ProtocolHandler<Stream>(Long.MAX_VALUE, Long.MAX_VALUE) {
                @Override
                protected CompletableFuture<Stream> onStartInitiator(Stream stream) {
                    stream.pushHandler(new ChannelInboundHandlerAdapter() {
                        @Override
                        public void handlerAdded(ChannelHandlerContext ctx) {
                            if (bytes.length > 0) {
                                // deferred like AdvertProtocol's own write, past the negotiation handler
                                ctx.executor().execute(() -> ctx.writeAndFlush(Unpooled.wrappedBuffer(bytes)));
                            }
                        }
                    });
                    return CompletableFuture.completedFuture(stream);
                }
            });
        }
    }

    private static Host host(ProtocolBinding<?> binding) throws Exception {
        Host h = new HostBuilder().keyType(KeyType.ED25519).protocol(binding).listen("/ip4/127.0.0.1/tcp/0").build();
        h.start().get(30, TimeUnit.SECONDS);
        return h;
    }

    private static void stall(Host client, Host server) throws Exception {
        Multiaddr addr = server.listenAddresses().get(0);
        StreamPromise<Stream> p = client.newStream(List.of(AdvertProtocol.PROTOCOL_ID), server.getPeerId(), addr);
        Stream s = p.getController().get(10, TimeUnit.SECONDS);
        s.closeFuture().get(10, TimeUnit.SECONDS);   // closed by the listener's request timeout
    }

    @Test
    void aSilentOrPartialRequestIsClosedAndCountedAndACompleteOneIsAnswered() throws Exception {
        AdvertProtocol listener = new AdvertProtocol("c", c -> CompletableFuture.completedFuture("c".equals(c) ? new byte[] {7} : null), 1024, TIMEOUT_MS);
        Host server = host(listener);
        Host silent = host(new Stalling(new byte[0]));
        Host partial = host(new Stalling(new byte[] {0, 0, 0, 10, 'a', 'b'}));   // 10 bytes announced, 2 sent
        AdvertProtocol asker = new AdvertProtocol("c", c -> CompletableFuture.completedFuture(null), 1024, TIMEOUT_MS);
        Host complete = host(asker);
        try {
            stall(silent, server);
            assertEquals(1, listener.requestTimeouts(), "no request at all");
            stall(partial, server);
            assertEquals(2, listener.requestTimeouts(), "half a request");

            StreamPromise<CompletableFuture<byte[]>> p = complete.newStream(List.of(AdvertProtocol.PROTOCOL_ID),
                    server.getPeerId(), server.listenAddresses().get(0));
            byte[] answer = p.getController().thenCompose(f -> f).get(10, TimeUnit.SECONDS);
            assertEquals(1, answer.length);
            Thread.sleep(3 * TIMEOUT_MS);
            assertEquals(2, listener.requestTimeouts(), "a complete request is not timed out");
        } finally {
            for (Host h : List.of(complete, partial, silent, server)) {
                h.stop().get(10, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void anAnswerComputedLaterIsWrittenAndOneThatNeverCompletesClosesTheStream() throws Exception {
        CompletableFuture<byte[]> later = new CompletableFuture<>();
        AdvertProtocol listener = new AdvertProtocol("c", c -> "c".equals(c) ? later : new CompletableFuture<>(),
                1024, TIMEOUT_MS);
        Host server = host(listener);
        Host asking = host(new AdvertProtocol("c", c -> CompletableFuture.completedFuture(null), 1024, TIMEOUT_MS));
        Host other = host(new AdvertProtocol("x", c -> CompletableFuture.completedFuture(null), 1024, TIMEOUT_MS));
        try {
            StreamPromise<CompletableFuture<byte[]>> asked = asking.newStream(List.of(AdvertProtocol.PROTOCOL_ID),
                    server.getPeerId(), server.listenAddresses().get(0));
            CompletableFuture<byte[]> answer = asked.getController().thenCompose(f -> f);
            Thread.sleep(TIMEOUT_MS / 3);
            assertFalse(answer.isDone(), "no answer before it is computed");
            later.complete(new byte[] {7, 8});
            assertArrayEquals(new byte[] {7, 8}, answer.get(10, TimeUnit.SECONDS));

            StreamPromise<CompletableFuture<byte[]>> unanswered = other.newStream(List.of(AdvertProtocol.PROTOCOL_ID),
                    server.getPeerId(), server.listenAddresses().get(0));
            CompletableFuture<byte[]> never = unanswered.getController().thenCompose(f -> f);
            ExecutionException e = assertThrows(ExecutionException.class, () -> never.get(10, TimeUnit.SECONDS));
            assertTrue(e.getCause() instanceof IllegalStateException, "closed without an answer: " + e.getCause());
        } finally {
            for (Host h : List.of(other, asking, server)) {
                h.stop().get(10, TimeUnit.SECONDS);
            }
        }
    }
}
