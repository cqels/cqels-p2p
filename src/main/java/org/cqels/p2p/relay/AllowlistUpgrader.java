package org.cqels.p2p.relay;

import io.libp2p.core.Connection;
import io.libp2p.core.PeerId;
import io.libp2p.core.multistream.MultistreamProtocolKt;
import io.libp2p.core.mux.StreamMuxer;
import io.libp2p.core.security.SecureChannel;
import io.libp2p.transport.ConnectionUpgrader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Wraps a host's {@link ConnectionUpgrader} so that a connection, inbound or outbound, whose authenticated remote
 * PeerID is not in {@code allow} is closed right after the secure handshake. The muxer is never negotiated, so
 * such a peer opens no stream at all: no gossip, no live view, no relay. A hub with an allowlist uses it so that
 * the list covers everything the hub does, not only relaying.
 */
public final class AllowlistUpgrader extends ConnectionUpgrader {

    private static final Logger logger = LoggerFactory.getLogger(AllowlistUpgrader.class);

    private final ConnectionUpgrader delegate;
    private final Set<PeerId> allow;

    /** @param allow non-empty: the only PeerIDs that get past the handshake */
    public AllowlistUpgrader(ConnectionUpgrader delegate, Set<PeerId> allow) {
        // the superclass state is unused: both upgrade steps go to the delegate
        super(MultistreamProtocolKt.getMultistreamProtocolV1(), List.of(),
                MultistreamProtocolKt.getMultistreamProtocolV1(), List.of());
        if (allow.isEmpty()) {
            throw new IllegalArgumentException("an empty allowlist would refuse every peer");
        }
        this.delegate = delegate;
        this.allow = Set.copyOf(allow);
    }

    @Override
    public CompletableFuture<SecureChannel.Session> establishSecureChannel(Connection connection) {
        return delegate.establishSecureChannel(connection).thenApply(session -> {
            if (!allow.contains(session.getRemoteId())) {
                logger.debug("cqels-p2p: closing connection from {} ({}): not in the allowlist",
                        session.getRemoteId(), connection.remoteAddress());
                connection.close();
                throw new RelayProtocol.RelayException("peer not allowed: " + session.getRemoteId());
            }
            return session;
        });
    }

    @Override
    public CompletableFuture<StreamMuxer.Session> establishMuxer(Connection connection) {
        return delegate.establishMuxer(connection);
    }
}
