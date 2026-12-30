package org.cqels.p2p.liveview;

import io.libp2p.core.Stream;
import io.libp2p.core.multistream.StrictProtocolBinding;
import io.libp2p.protocol.ProtocolHandler;

import java.util.concurrent.CompletableFuture;

/**
 * The {@code /cqels/lv/1.0} binding added to the existing host's {@code HostBuilder} (pure Java, the probe-P1
 * pattern). Each stream gets one session, which reassembles frames itself ({@link LvFrame#nextFrame}):
 * the dialer a {@link SubscriberSession} (returned as the controller, bound by {@link LiveViewSubscriber}),
 * the listener an {@link ExporterSession}.
 */
public final class LiveViewProtocol extends StrictProtocolBinding<Object> {

    public static final String PROTOCOL_ID = "/cqels/lv/1.0";

    /** @param exporter this node's exports, or {@code null} to refuse every SUBSCRIBE (consumer-only node) */
    public LiveViewProtocol(LiveViewExporter exporter, LiveViewLimits limits) {
        super(PROTOCOL_ID, new Handler(exporter, limits));
    }

    private static final class Handler extends ProtocolHandler<Object> {
        private final LiveViewExporter exporter;
        private final LiveViewLimits limits;

        Handler(LiveViewExporter exporter, LiveViewLimits limits) {
            super(Long.MAX_VALUE, Long.MAX_VALUE);
            this.exporter = exporter;
            this.limits = limits;
        }

        @Override
        protected CompletableFuture<Object> onStartInitiator(Stream stream) {
            SubscriberSession session = new SubscriberSession(limits);
            stream.pushHandler(session);
            return CompletableFuture.completedFuture(session);
        }

        @Override
        protected CompletableFuture<Object> onStartResponder(Stream stream) {
            ExporterSession session = new ExporterSession(stream, exporter, limits);
            stream.pushHandler(session);
            return CompletableFuture.completedFuture(session);
        }
    }
}
