package org.cqels.p2p.query;

import io.libp2p.core.Stream;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;
import io.netty.channel.ChannelHandler;

import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/**
 * {@code /cqels/query/1.0}: one stream per query, the request ({@code Q}) then the response ({@code H},
 * {@code B}…, {@code E}, or {@code X}), no session state. A serving node registers the {@link #responder}; an asking
 * node opens each stream with its own {@link #initiator} binding on the connection's muxer, without registering it, so
 * a node that only asks serves nothing. The controller is the stream.
 */
public final class PeerQueryProtocol extends StrictProtocolBinding<Stream> {

    public static final String PROTOCOL_ID = "/cqels/query/1.0";

    private PeerQueryProtocol(Function<Stream, ChannelHandler> initiator, Function<Stream, ChannelHandler> responder) {
        super(PROTOCOL_ID, new ProtocolHandler<Stream>(Long.MAX_VALUE, Long.MAX_VALUE) {
            @Override
            protected CompletableFuture<Stream> onStartInitiator(Stream stream) {
                return start(stream, initiator);
            }

            @Override
            protected CompletableFuture<Stream> onStartResponder(Stream stream) {
                return start(stream, responder);
            }
        });
    }

    private static CompletableFuture<Stream> start(Stream stream, Function<Stream, ChannelHandler> role) {
        if (role == null) {
            stream.close();
            return CompletableFuture.failedFuture(new IllegalStateException(PROTOCOL_ID + ": role not served"));
        }
        stream.pushHandler(role.apply(stream));
        return CompletableFuture.completedFuture(stream);
    }

    /** The binding a serving node registers. */
    public static PeerQueryProtocol responder(PeerQueryServer server) {
        return new PeerQueryProtocol(null, server::handler);
    }

    /** The binding for one outbound query: {@code handler} writes the request and reads the response. */
    static PeerQueryProtocol initiator(Function<Stream, ChannelHandler> handler) {
        return new PeerQueryProtocol(handler, null);
    }
}
