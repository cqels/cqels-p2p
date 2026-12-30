package org.cqels.p2p.query;

import org.cqels.engine.federation.FederationPrincipal;
import org.cqels.engine.federation.ServiceInvocation;

import java.time.Instant;

/** For tests outside this package: what only package-private members of {@link PeerServiceTransport} can do. */
public final class TransportAccess {

    private TransportAccess() {
    }

    /** Counts a failure of this node's own (an unexpected exception from the client) for {@code name}, as select does. */
    public static void recordLocalFailure(PeerServiceTransport transport, String name) {
        ServiceInvocation inv = new ServiceInvocation(PeerServiceTransport.PREFIX + name, "SELECT * WHERE { }",
                Instant.now().plusSeconds(10), false, 1 << 20, FederationPrincipal.authenticated("test"));
        transport.counted(transport.counters().get(name),
                PeerServiceTransport.failure(new IllegalStateException("a bug"), inv, false));
    }
}
