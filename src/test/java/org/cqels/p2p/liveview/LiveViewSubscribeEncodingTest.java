package org.cqels.p2p.liveview;

import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The framing rule: a source whose SUBSCRIBE cannot be encoded (a non-ASCII identifier, a
 * header past the cap) is refused before anything is dialed — {@link LiveViewSubscriber#subscribable} tells such
 * identifiers apart for discovery, and {@link LiveViewSubscriber#subscribe} refuses them.
 */
@Timeout(60)
class LiveViewSubscribeEncodingTest {

    @Test
    void anUnencodableSourceIsRefusedBeforeAnythingIsDialed() throws Exception {
        LiveViewLimits limits = LvTestHosts.limits(Map.of());
        SourceRef cafe = new SourceRef("urn:stream:café", "urn:stream:café/hw");
        try (LvTestHosts.Provider provider = new LvTestHosts.Provider(limits);
             LvTestHosts.Consumer consumer = new LvTestHosts.Consumer(limits)) {
            assertFalse(consumer.subscriber.subscribable(cafe));
            assertFalse(consumer.subscriber.subscribable(new SourceRef("urn:s", "urn:s/" + "x".repeat(1_100))));
            assertTrue(consumer.subscriber.subscribable(LiveViewBoundsTest.SRC));

            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> consumer.subscriber.subscribe(provider.address(), cafe));
            assertTrue(e.getMessage().contains("cannot be framed"), e.getMessage());
            consumer.subscriber.discovered(provider.address(), cafe, "g");   // discovery skips it, never throws
            assertTrue(consumer.subscriber.targets().isEmpty(), "nothing dialed: " + consumer.subscriber.targets());
        }
    }
}
