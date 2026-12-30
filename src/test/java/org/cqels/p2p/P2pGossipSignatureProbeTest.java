package org.cqels.p2p;

import com.google.protobuf.ByteString;
import io.libp2p.core.Host;
import io.libp2p.core.crypto.KeyKt;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.pubsub.MessageApi;
import io.libp2p.core.pubsub.PubsubPublisherApi;
import io.libp2p.core.pubsub.Topic;
import io.libp2p.pubsub.DefaultPubsubMessage;
import io.libp2p.pubsub.gossip.Gossip;
import io.libp2p.pubsub.gossip.GossipRouter;
import io.libp2p.pubsub.gossip.builders.GossipRouterBuilder;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import pubsub.pb.Rpc;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Probe: does a jvm-libp2p 1.3.5 gossipsub subscriber verify message signatures? A sender with its
 * own {@link GossipRouter} publishes, in order, an unsigned message, a message whose {@code from}/{@code key}
 * name the sender but whose signature is garbage, and a correctly signed marker. Every receiver gets the marker,
 * so the order of the stream proves what it would have delivered of the two before it.
 *
 * <p>Answer: NO by default. {@code new Gossip()} builds its router with {@code GossipRouterBuilder}, whose
 * {@code messageValidator} defaults to {@code PubsubRouterKt.getNOP_ROUTER_VALIDATOR()}; inbound messages pass
 * {@code AbstractRouter}'s {@code messageValidator.validate} untouched and both forgeries are delivered. The
 * production router ({@link P2pService#newGossip}) sets {@code PubsubRouterKt.getSIGNATURE_ROUTER_VALIDATOR()},
 * which calls {@code PubsubCryptoKt.pubsubValidate} and drops both.
 */
@Timeout(90)
class P2pGossipSignatureProbeTest {

    private static final Topic TOPIC = new Topic("cqels/p2p/probe/signatures");

    @Test
    void theDefaultRouterDeliversForgedMessages() throws Exception {
        assertEquals(Set.of("unsigned", "forged", "marker"), deliveredTo(new Gossip()));
    }

    @Test
    void theProductionRouterDropsForgedMessages() throws Exception {
        assertEquals(Set.of("marker"), deliveredTo(P2pService.newGossip()));
    }

    private static Set<String> deliveredTo(Gossip receiverGossip) throws Exception {
        Set<String> delivered = ConcurrentHashMap.newKeySet();
        GossipRouter senderRouter = new GossipRouterBuilder().build();
        Gossip senderGossip = new Gossip(senderRouter);
        Host receiver = host(receiverGossip);
        Host sender = host(senderGossip);
        try {
            receiverGossip.subscribe((Consumer<MessageApi>) m -> delivered.add(text(m.getData())), TOPIC);
            senderGossip.subscribe((Consumer<MessageApi>) m -> { }, TOPIC);
            sender.getNetwork().connect(Multiaddr.fromString(dialable(receiver))).get(10, TimeUnit.SECONDS);
            PubsubPublisherApi signed = senderGossip.createPublisher(sender.getPrivKey(), 1);
            // warm-up: retry until the mesh forms (every publish before that fails NoPeersForOutboundMessage)
            publishUntil(signed, "warmup", () -> delivered.contains("warmup"));
            delivered.clear();

            senderGossip.createPublisher(null, 1_000).publish(buf("unsigned"), TOPIC).get(5, TimeUnit.SECONDS);
            Rpc.Message forged = Rpc.Message.newBuilder()
                    .setFrom(ByteString.copyFrom(sender.getPeerId().getBytes()))
                    .setKey(ByteString.copyFrom(KeyKt.marshalPublicKey(sender.getPrivKey().publicKey())))
                    .setSeqno(ByteString.copyFrom(new byte[] {0, 0, 0, 0, 0, 0, 7, (byte) 0xd0}))
                    .setData(ByteString.copyFromUtf8("forged"))
                    .addTopicIDs(TOPIC.getTopic())
                    .setSignature(ByteString.copyFrom(new byte[64]))
                    .build();
            senderRouter.publish(new DefaultPubsubMessage(forged)).get(5, TimeUnit.SECONDS);
            signed.publish(buf("marker"), TOPIC).get(5, TimeUnit.SECONDS);
            await(() -> delivered.contains("marker"));
            return Set.copyOf(delivered);
        } finally {
            sender.stop().get(10, TimeUnit.SECONDS);
            receiver.stop().get(10, TimeUnit.SECONDS);
        }
    }

    private static Host host(Gossip gossip) throws Exception {
        Host h = new HostBuilder().keyType(KeyType.ED25519).protocol(gossip).listen("/ip4/127.0.0.1/tcp/0").build();
        h.start().get(30, TimeUnit.SECONDS);
        return h;
    }

    private static String dialable(Host h) {
        String addr = h.listenAddresses().get(0).toString();
        return addr.contains("/p2p/") ? addr : addr + "/p2p/" + h.getPeerId().toBase58();
    }

    private static ByteBuf buf(String s) {
        return Unpooled.wrappedBuffer(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String text(ByteBuf b) {
        return b.toString(b.readerIndex(), b.readableBytes(), StandardCharsets.UTF_8);
    }

    private static void publishUntil(PubsubPublisherApi p, String payload, java.util.function.BooleanSupplier done)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                fail("the gossipsub mesh did not form within 30 s");
            }
            try {
                p.publish(buf(payload), TOPIC).get(2, TimeUnit.SECONDS);
            } catch (Exception e) {
                // NoPeersForOutboundMessageException until the mesh forms
            }
            Thread.sleep(200);
        }
    }

    private static void await(java.util.function.BooleanSupplier c) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!c.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "marker delivered within 30 s");
            Thread.sleep(10);
        }
    }
}
