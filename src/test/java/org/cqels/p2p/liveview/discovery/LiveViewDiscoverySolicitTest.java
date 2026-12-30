package org.cqels.p2p.liveview.discovery;

import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.pubsub.MessageApi;
import io.libp2p.core.pubsub.PubsubPublisherApi;
import io.libp2p.core.pubsub.Topic;
import io.libp2p.core.pubsub.ValidationResult;
import io.libp2p.pubsub.PubsubMessage;
import io.libp2p.pubsub.gossip.Gossip;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import kotlin.Unit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * The solicit state machine, driven by a fake clock and direct calls: the gossip
 * validator's outcomes, the provider's answer window, and the consumer's retries and rounds. Discovery is not started
 * and no gossip traffic flows; a recording publisher stands in for gossip.
 */
@Timeout(60)
class LiveViewDiscoverySolicitTest {

    private static final String COMMUNITY = "c";
    private static final long T0 = 1_800_000_000_000L;

    private final AtomicLong clock = new AtomicLong(T0);
    private final List<Published> published = new CopyOnWriteArrayList<>();
    /** What a publish returns, by topic; completed unless a test replaces it. */
    private Function<Topic, CompletableFuture<Unit>> outcome = t -> CompletableFuture.completedFuture(Unit.INSTANCE);
    private Host host;
    private LiveViewDiscovery d;

    private record Published(String topic, byte[] bytes) {
    }

    @BeforeEach
    void setUp() throws Exception {
        Gossip gossip = new Gossip();
        host = new HostBuilder().keyType(KeyType.ED25519).protocol(gossip).listen("/ip4/127.0.0.1/tcp/0").build();
        host.start().get(30, TimeUnit.SECONDS);
        PubsubPublisherApi recording = new PubsubPublisherApi() {
            @Override
            public CompletableFuture<Unit> publish(ByteBuf data, Topic... topics) {
                return publishExt(data, null, null, topics);
            }

            @Override
            public CompletableFuture<Unit> publishExt(ByteBuf data, byte[] from, Long seqId, Topic... topics) {
                byte[] bytes = new byte[data.readableBytes()];
                data.readBytes(bytes);
                published.add(new Published(topics[0].getTopic(), bytes));
                return outcome.apply(topics[0]);
            }
        };
        List<LvAdvert.Capability> caps = List.of(new LvAdvert.Capability("urn:src:own", "urn:src:own/hw", "g",
                "urn:profile:hw", Set.of(LvAdvert.Op.SUBSCRIBE), Set.of(LvAdvert.FilterKind.ALL), 0));
        d = new LiveViewDiscovery(host, gossip, recording, COMMUNITY, new DiscoveryLimits(16 * 1024, 100, 4, 300_000),
                clock::get, () -> caps, () -> List.of("/ip4/127.0.0.1/tcp/4001/p2p/" + host.getPeerId().toBase58()),
                null, List.of());
    }

    @AfterEach
    void tearDown() throws Exception {
        d.close();
        host.stop().get(10, TimeUnit.SECONDS);
    }

    @Test
    void validatorRelaysOneSolicitPerSignerPerIntervalAndIgnoresForeignPayloads() {
        String a = LvAdvertCodecTest.peer();
        assertEquals(ValidationResult.Invalid, validate(null, COMMUNITY), "an unsigned solicit");
        assertEquals(ValidationResult.Ignore, validate(a, "other"), "another community: ignored, not invalid");
        assertEquals(ValidationResult.Ignore, validate(a, COMMUNITY + "x".repeat(300)),
                "a longer payload (a later build's extension) is ignored, not invalid");
        assertEquals(ValidationResult.Valid, validate(host.getPeerId().toBase58(), COMMUNITY), "its own solicit");

        assertEquals(ValidationResult.Valid, validate(a, COMMUNITY));
        clock.addAndGet(LiveViewDiscovery.SOLICIT_INTERVAL_MS - 1);
        assertEquals(ValidationResult.Ignore, validate(a, COMMUNITY), "a's second solicit inside the interval");
        clock.addAndGet(1);
        assertEquals(ValidationResult.Valid, validate(a, COMMUNITY), "a's solicit once the interval passed");
        assertEquals(3L, d.counters().get(LiveViewDiscovery.SOLICITS_DROPPED), "two foreign payloads, one repeat");

        // the per-signer record is bounded at maxTrackedPeers (4): a fifth signer evicts the eldest, a
        for (int i = 0; i < 4; i++) {
            assertEquals(ValidationResult.Valid, validate(LvAdvertCodecTest.peer(), COMMUNITY));
        }
        assertEquals(ValidationResult.Valid, validate(a, COMMUNITY), "a was evicted, so it is relayed again");
    }

    @Test
    void providerAnswersOnTheNextTickAndAtMostOncePerInterval() {
        d.tick();
        assertEquals(1, adverts().size(), "the first advert");
        long firstSeq = advertSeq(adverts().get(0));

        clock.addAndGet(1_000);
        d.tick();
        assertEquals(1, adverts().size(), "no renewal due and no solicit: nothing published");

        assertEquals(ValidationResult.Valid, validate(LvAdvertCodecTest.peer(), COMMUNITY));
        d.tick();
        assertEquals(2, adverts().size(), "a solicit is answered on the next tick");
        long answeredAt = clock.get();
        long secondSeq = advertSeq(adverts().get(1));
        assertEquals(true, secondSeq > firstSeq, "the answer is a fresh advert");
        assertEquals(1L, d.counters().get(LiveViewDiscovery.SOLICITS_ANSWERED));

        // another consumer's solicit inside the answer window waits for it to end, and is not lost
        clock.addAndGet(1_000);
        assertEquals(ValidationResult.Valid, validate(LvAdvertCodecTest.peer(), COMMUNITY));
        d.tick();
        clock.set(answeredAt + LiveViewDiscovery.SOLICIT_INTERVAL_MS - 1);
        d.tick();
        assertEquals(2, adverts().size(), "inside the window: not answered yet");
        clock.set(answeredAt + LiveViewDiscovery.SOLICIT_INTERVAL_MS);
        d.tick();
        assertEquals(3, adverts().size(), "answered when the window ends");
        assertEquals(2L, d.counters().get(LiveViewDiscovery.SOLICITS_ANSWERED));

        clock.addAndGet(LiveViewDiscovery.SOLICIT_INTERVAL_MS);
        d.tick();
        assertEquals(3, adverts().size(), "one answer per solicit: nothing more without a new one");
    }

    @Test
    void consumerRetriesEachSecondAndGivesUpAfterTheAttempts() {
        outcome = t -> t.getTopic().startsWith(LiveViewDiscovery.SOLICIT_PREFIX)
                ? CompletableFuture.failedFuture(new IllegalStateException("no peers on the topic"))
                : CompletableFuture.completedFuture(Unit.INSTANCE);
        d.scheduleSolicit();
        clock.addAndGet(LiveViewDiscovery.SOLICIT_DELAY_MS - 1);
        d.tick();
        assertEquals(0, solicits().size(), "not before the delay");
        for (int i = 1; i <= LiveViewDiscovery.SOLICIT_ATTEMPTS; i++) {
            clock.addAndGet(i == 1 ? 1 : 1_000);
            d.tick();
            assertEquals(i, solicits().size(), "attempt " + i);
            clock.addAndGet(500);
            d.tick();
            assertEquals(i, solicits().size(), "no attempt between seconds");
        }
        clock.addAndGet(10_000);
        d.tick();
        assertEquals(LiveViewDiscovery.SOLICIT_ATTEMPTS, solicits().size(), "given up after the attempts");
        assertEquals((long) LiveViewDiscovery.SOLICIT_ATTEMPTS, d.counters().get(LiveViewDiscovery.SOLICIT_FAILED));
        assertNull(d.counters().get(LiveViewDiscovery.SOLICITS_SENT));
        assertEquals(COMMUNITY, new String(solicits().get(0).bytes(), StandardCharsets.UTF_8));
    }

    @Test
    void anEarlierRoundsSuccessDoesNotCancelALaterConnectionsSolicit() {
        List<CompletableFuture<Unit>> pending = new ArrayList<>();
        outcome = t -> {
            if (!t.getTopic().startsWith(LiveViewDiscovery.SOLICIT_PREFIX)) {
                return CompletableFuture.completedFuture(Unit.INSTANCE);
            }
            CompletableFuture<Unit> f = new CompletableFuture<>();
            pending.add(f);
            return f;
        };
        d.scheduleSolicit();
        clock.addAndGet(LiveViewDiscovery.SOLICIT_DELAY_MS);
        d.tick();
        assertEquals(1, solicits().size(), "round 1 published, completion pending");

        d.scheduleSolicit();                                     // a new connection: round 2
        pending.get(0).complete(Unit.INSTANCE);                  // round 1 succeeds afterwards
        assertEquals(1L, d.counters().get(LiveViewDiscovery.SOLICITS_SENT));
        clock.addAndGet(LiveViewDiscovery.SOLICIT_DELAY_MS);
        d.tick();
        assertEquals(2, solicits().size(), "round 2 still publishes");

        pending.get(1).complete(Unit.INSTANCE);
        clock.addAndGet(5_000);
        d.tick();
        assertEquals(2, solicits().size(), "round 2's success ends it");
    }

    private ValidationResult validate(String signer, String payload) {
        byte[] from = signer == null ? null : PeerId.fromBase58(signer).getBytes();
        ByteBuf data = Unpooled.wrappedBuffer(payload.getBytes(StandardCharsets.UTF_8));
        MessageApi m = new MessageApi() {
            @Override
            public PubsubMessage getOriginalMessage() {
                return null;
            }

            @Override
            public ByteBuf getData() {
                return data;
            }

            @Override
            public byte[] getFrom() {
                return from;
            }

            @Override
            public Long getSeqId() {
                return 1L;
            }

            @Override
            public List<Topic> getTopics() {
                return List.of(new Topic(LiveViewDiscovery.SOLICIT_PREFIX + COMMUNITY));
            }
        };
        return d.validateSolicit(m).join();
    }

    private List<Published> adverts() {
        return published.stream().filter(p -> p.topic().startsWith(LiveViewDiscovery.TOPIC_PREFIX)).toList();
    }

    private List<Published> solicits() {
        return published.stream().filter(p -> p.topic().startsWith(LiveViewDiscovery.SOLICIT_PREFIX)).toList();
    }

    private static long advertSeq(Published p) {
        try {
            return LvAdvert.decode(p.bytes(), 16 * 1024).advertSeq();
        } catch (LvAdvert.AdvertException e) {
            throw new IllegalStateException(e);
        }
    }
}
