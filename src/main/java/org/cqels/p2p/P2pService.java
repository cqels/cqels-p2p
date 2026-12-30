package org.cqels.p2p;

import io.libp2p.core.Host;
import io.libp2p.core.PeerId;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.crypto.PrivKey;
import io.libp2p.core.dsl.HostBuilder;
import io.libp2p.core.multiformats.Multiaddr;
import io.libp2p.core.multiformats.Protocol;
import io.libp2p.core.multistream.ProtocolBinding;
import io.libp2p.core.pubsub.MessageApi;
import io.libp2p.core.pubsub.PubsubPublisherApi;
import io.libp2p.core.pubsub.PubsubSubscription;
import io.libp2p.core.pubsub.Topic;
import io.libp2p.pubsub.PubsubRouterKt;
import io.libp2p.pubsub.gossip.Gossip;
import io.libp2p.pubsub.gossip.builders.GossipRouterBuilder;
import io.libp2p.transport.ConnectionUpgrader;
import io.libp2p.transport.tcp.TcpTransport;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.cqels.engine.CQELSEngine;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewExporter;
import org.cqels.p2p.liveview.LiveViewProtocol;
import org.cqels.p2p.liveview.LiveViewSubscriber;
import org.cqels.p2p.liveview.discovery.AdvertProtocol;
import org.cqels.p2p.liveview.discovery.AdvertTracker;
import org.cqels.p2p.liveview.discovery.LiveViewDiscovery;
import org.cqels.p2p.liveview.discovery.LiveViewDiscovery.StandingInterest;
import org.cqels.p2p.liveview.discovery.LvAdvert;
import org.cqels.p2p.liveview.feed.StreamFeed;
import org.cqels.p2p.query.PeerQueryClient;
import org.cqels.p2p.query.PeerQueryProtocol;
import org.cqels.p2p.query.PeerQueryResult;
import org.cqels.p2p.query.PeerQueryServer;
import org.cqels.p2p.query.PeerServiceTransport;
import org.cqels.p2p.relay.AllowlistUpgrader;
import org.cqels.p2p.relay.HubRelayTransport;
import org.cqels.p2p.relay.RelayHub;
import org.cqels.p2p.relay.RelayProtocol;
import org.cqels.plugin.spi.StatementVisibility;
import org.cqels.stream.StreamNames;
import org.eclipse.rdf4j.common.net.ParsedIRI;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

/**
 * Owns the jvm-libp2p lifecycle for the plugin: one host (TCP+Noise+mplex — HostBuilder's Standard
 * defaults, whose default muxer is mplex — with an explicit ed25519 PeerID),
 * gossipsub only (no DHT/rendezvous/DCUtR), one internal smoke topic proving the pubsub wiring. Every future
 * {@code .get()} carries an explicit timeout.
 *
 * <p>The live-view path runs on the same host: the {@code /cqels/lv/1.0} binding (with this node's
 * exporter) joins gossipsub on the one {@code HostBuilder}, and a {@link LiveViewSubscriber} starts after the
 * host when {@code CQELS_P2P_LV_SUBSCRIBE} names subscriptions.
 *
 * <p>So does discovery ({@link LiveViewDiscovery}: capability adverts on gossipsub, the
 * {@code /cqels/lv/adverts/1.0} repair binding, standing interest from {@code CQELS_P2P_LV_INTEREST}), a gossipsub
 * router that verifies message signatures ({@link #newGossip}), and the optional persisted identity
 * {@code CQELS_P2P_KEY_FILE}.
 */
final class P2pService {

    private static final Logger logger = LoggerFactory.getLogger(P2pService.class);

    /** Internal wiring-proof topic — NOT a tool surface; no RDF travels on it. */
    static final String SMOKE_TOPIC = "cqels/p2p/smoke";

    private static final long START_TIMEOUT_SECONDS = 30;
    private static final long DIAL_TIMEOUT_SECONDS = 10;
    private static final long STOP_TIMEOUT_SECONDS = 10;
    private static final long PUBLISH_TIMEOUT_SECONDS = 2;

    /** What this module does not claim, reported verbatim in {@code p2p_status}. */
    static final List<String> LIMITATIONS = List.of(
            "windowed-query correctness under corrections",
            "access labels re-read only when a record is written",
            "a role with no grant is admitted to an empty export",
            "revocation is not instantaneous and cannot recall delivered data",
            "a replace that hides a record is visible to the role as a withdrawal",
            "checkpoint or history persistence (a provider restart is a new gen)",
            "discovery beyond gossip adverts and static peers (no mDNS, rendezvous or DHT)",
            "NAT traversal only through a configured cqels relay hub: no hole punching, relayed traffic all flows through the hub",
            "a PeerID or an advert alone is not authorisation; authorisation is the host seam's visibility for the PeerID role, with no trust model between peers",
            "discovered sources are projection-only (never pushed to the engine bridge)",
            "a replicated store: no convergence or apply-order guarantee between nodes",
            "filters beyond ALL",
            "performance numbers",
            "a REP that changes t is a whole-record replace, not WDR+INS",
            "no skew rejection",
            "an env-declared export is fed only when it names an engine stream (stream:<name>), and only with what is pushed after the engine started",
            "no multi-hop",
            "body/statement limits not negotiated");

    private final P2pConfig config;
    private final CQELSEngine engine;
    private final StatementVisibility visibility;
    private final List<Consumer<byte[]>> smokeListeners = new CopyOnWriteArrayList<>();

    private Gossip gossip;
    private volatile Host host;
    private PubsubSubscription smokeSubscription;
    private PubsubPublisherApi publisher;
    private volatile LiveViewExporter exporter;
    private volatile LiveViewSubscriber subscriber;
    private volatile LiveViewDiscovery discovery;
    private AdvertProtocol advertBinding;
    private RelayProtocol relayBinding;
    private boolean keyLoaded;
    /** The distinct hubs of {@code CQELS_P2P_RELAY_VIA}. */
    private int relayHubs;
    /** The view whose engine-bridge streams the bridge-stream stage of {@link #stop} removes. */
    private LiveView bridgeView;
    /** Test probe: runs in stop()'s subscriber stage before {@code close()}; a throw fails that stage. */
    volatile Runnable subscriberCloseProbe;
    /** Test probe: the same for the discovery stage. */
    volatile Runnable discoveryCloseProbe;
    private boolean stopped;
    /** The feeds of the exports whose entry names an engine stream, or {@code null} when none does. */
    private volatile StreamFeed feed;
    private boolean feedStopped;
    /** Test probe: runs in stop()'s feed stage right after the feed closed; a throw fails that stage. */
    volatile Runnable feedClosedProbe;
    /** The responder of {@code /cqels/query/1.0}, or {@code null} when this node does not serve it. */
    private volatile PeerQueryServer queryServer;
    private volatile PeerQueryClient queryClient;
    /** {@code CQELS_P2P_QUERY_PEERS}: the operator's names for the peers this node may ask. */
    private Map<String, Multiaddr> queryPeers = Map.of();
    private int queryAllowed;
    private int queryGraphs;
    /** The {@code SERVICE <urn:cqels:peer:NAME>} transport over {@link #queryPeers}; set by start(). */
    private volatile PeerServiceTransport serviceTransport;
    /** Why the plugin did not register {@link #serviceTransport}, or {@code null} once it did. */
    private volatile String serviceTransportNotRegistered = "not registered yet";

    P2pService(P2pConfig config, CQELSEngine engine) {
        this(config, engine, null);
    }

    /** @param visibility the host's governance seam, or {@code null}: an active policy then refuses every export */
    P2pService(P2pConfig config, CQELSEngine engine, StatementVisibility visibility) {
        this.config = config;
        this.engine = engine;
        this.visibility = visibility;
    }

    void start() throws Exception {
        // Parse every live-view entry before anything binds, so a bad entry fails start with nothing to undo.
        // An exactly repeated entry in either list is deduplicated; two entries that conflict fail start.
        Map<String, SourceRef> exportsByStream = new LinkedHashMap<>();
        Map<String, String> profiles = new HashMap<>();
        Map<String, FeedDecl> feeds = new HashMap<>();       // exported stream IRI -> its feed, or none
        Map<String, String> fedFrom = new HashMap<>();       // engine stream -> the exported stream it feeds
        for (String entry : config.lvExports()) {
            int fields = entry.split("\\|", -1).length;
            String[] p = split(entry, fields >= 3 && fields <= 5 ? fields : 2, P2pConfig.ENV_LV_EXPORTS,
                    "<sourceIri>|<streamIri>[|<profileIri>[|stream:<engineStreamName>[|<retainMs>]]]");
            // "stream:x" also parses as an absolute IRI; a scheme is case-insensitive. An entry that does name a
            // feed kind in its fourth field has its profile where it belongs, and goes on to feed()
            if (p.length >= 3 && feedKind(p[2]) && !(p.length >= 4 && feedKind(p[3]))) {
                throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " third field is the profile; a feed is "
                        + "the fourth: <sourceIri>|<streamIri>|<profileIri>|" + FEED_STREAM + "<engineStreamName>: "
                        + entry);
            }
            for (int i = 0; i < Math.min(p.length, 3); i++) {
                absoluteIri(p[i], entry);   // an advert carries all three as IRIs: refuse here, not at every advert
            }
            SourceRef src = new SourceRef(p[0], p[1]);
            LiveView.requireFramable(src);
            SourceRef other = exportsByStream.putIfAbsent(p[1], src);
            if (other != null && !other.equals(src)) {
                throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " exports stream " + p[1]
                        + " under two sources: " + other.source() + " and " + p[0]);
            }
            String profile = p.length >= 3 ? p[2] : DEFAULT_PROFILE;
            String otherProfile = profiles.putIfAbsent(p[1], profile);
            if (otherProfile != null && !otherProfile.equals(profile)) {
                throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " exports stream " + p[1]
                        + " under two profiles: " + otherProfile + " and " + profile);
            }
            FeedDecl feed = p.length >= 4 ? feed(p, entry) : FeedDecl.NONE;
            FeedDecl otherFeed = feeds.putIfAbsent(p[1], feed);
            if (otherFeed != null && !otherFeed.equals(feed)) {
                throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " exports stream " + p[1]
                        + " under two feeds: " + otherFeed + " and " + feed);
            }
            if (feed.engineStream() != null) {
                String otherStream = fedFrom.putIfAbsent(feed.engineStream(), p[1]);
                if (otherStream != null && !otherStream.equals(p[1])) {
                    throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " feeds " + otherStream + " and "
                            + p[1] + " from one engine stream " + feed.engineStream());
                }
            }
        }
        List<SourceRef> exports = new ArrayList<>(exportsByStream.values());
        List<StandingInterest> interests = new ArrayList<>();
        for (String entry : config.lvInterest()) {
            String[] p = entry.split("\\|", -1);
            Set<LvAdvert.FilterKind> kinds = EnumSet.noneOf(LvAdvert.FilterKind.class);
            for (int i = 1; i < p.length; i++) {
                try {
                    kinds.add(LvAdvert.FilterKind.valueOf(p[i]));
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException(P2pConfig.ENV_LV_INTEREST + " filter kind is not one of "
                            + Arrays.toString(LvAdvert.FilterKind.values()) + ": " + entry, e);
                }
            }
            if (p[0].isBlank()) {
                throw new IllegalArgumentException(P2pConfig.ENV_LV_INTEREST + " entry is not <profileIri>[|<filterKind>…]: "
                        + entry);
            }
            interests.add(new StandingInterest(config.lvCommunity(), p[0],
                    kinds.isEmpty() ? Set.of(LvAdvert.FilterKind.ALL) : kinds));
        }
        List<String[]> subscriptions = new ArrayList<>();
        Map<String, String> engineStreams = new HashMap<>();
        Map<SourceRef, String> subscribed = new HashMap<>();
        for (String entry : config.lvSubscribe()) {
            String[] p = split(entry, 3, P2pConfig.ENV_LV_SUBSCRIBE, "<peerMultiaddr>|<sourceIri>|<streamIri>");
            if (HubRelayTransport.targetOf(Multiaddr.fromString(p[0])) == null) {
                throw new IllegalArgumentException(P2pConfig.ENV_LV_SUBSCRIBE + " address lacks /p2p/<PeerID> (after "
                        + "/p2p-circuit for a relay address): " + p[0]);
            }
            LiveView.requireFramable(new SourceRef(p[1], p[2]));
            String at = subscribed.putIfAbsent(new SourceRef(p[1], p[2]), p[0]);
            if (at != null && at.equals(p[0])) {
                continue;
            }
            if (at != null && HubRelayTransport.targetOf(Multiaddr.fromString(at))
                    .equals(HubRelayTransport.targetOf(Multiaddr.fromString(p[0])))) {
                // the same provider over another address (IPv4 and IPv6, a hub, say): the first address wins
                logger.warn("cqels-p2p: {} names {} {} at {} and again at {} (same peer): using the first",
                        P2pConfig.ENV_LV_SUBSCRIBE, p[1], p[2], at, p[0]);
                continue;
            }
            if (at != null) {   // the view keeps one cursor and generation per source
                throw new IllegalArgumentException(P2pConfig.ENV_LV_SUBSCRIBE + " names " + p[1] + " " + p[2]
                        + " at two providers: " + at + " and " + p[0]);
            }
            String other = engineStreams.putIfAbsent(LiveView.engineStreamName(p[2]), p[2]);
            if (config.lvEngineBridge() && other != null && !other.equals(p[2])) {
                throw new IllegalArgumentException("live-view streams " + other + " and " + p[2]
                        + " map to the same engine stream " + LiveView.engineStreamName(p[2]));
            }
            subscriptions.add(p);
        }
        List<String> listen = new ArrayList<>(List.of(config.listenAddr()));
        Set<PeerId> hubs = new HashSet<>();
        for (String via : config.relayVia()) {
            Multiaddr hub = Multiaddr.fromString(via);
            if (hub.getPeerId() == null || hub.has(Protocol.P2PCIRCUIT)) {
                throw new IllegalArgumentException(P2pConfig.ENV_RELAY_VIA
                        + " entry is not <hubMultiaddr>/p2p/<hubPeerId>: " + via);
            }
            if (!hubs.add(hub.getPeerId())) {   // a hub keeps one reservation per peer: two would evict each other
                logger.warn("cqels-p2p: {} names hub {} twice — reserving at the first address only, ignoring {}",
                        P2pConfig.ENV_RELAY_VIA, hub.getPeerId().toBase58(), via);
                continue;
            }
            listen.add(hub + "/p2p-circuit");
        }
        relayHubs = hubs.size();
        if (!config.relayHub() && !config.relayAllow().isEmpty()) {
            logger.warn("cqels-p2p: {} is set but {} is not true — the allowlist applies to a hub only and is ignored",
                    P2pConfig.ENV_RELAY_ALLOW, P2pConfig.ENV_RELAY_HUB);
        }
        Set<PeerId> relayAllow = new HashSet<>();
        // parsed on a hub only: an ignored allowlist must not fail start, so a typo there is not an error
        for (String id : config.relayHub() ? config.relayAllow() : List.<String>of()) {
            try {
                relayAllow.add(PeerId.fromBase58(id));
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(P2pConfig.ENV_RELAY_ALLOW + " entry is not a PeerID: " + id, e);
            }
        }
        Set<PeerId> queryAllow = new HashSet<>();
        List<IRI> graphs = new ArrayList<>();
        queryPeers = queryPeers();
        if (config.queryServe()) {
            for (String id : config.queryAllow()) {
                try {
                    queryAllow.add(PeerId.fromBase58(id));
                } catch (RuntimeException e) {
                    throw new IllegalArgumentException(P2pConfig.ENV_QUERY_ALLOW + " entry is not a PeerID: " + id, e);
                }
            }
            for (String g : new LinkedHashSet<>(config.queryGraphs())) {
                graphs.add(queryGraph(g));
            }
            // unlike a hub's allowlist, empty is not "any": serving needs an explicit who and an explicit what
            if (queryAllow.isEmpty() || graphs.isEmpty()) {
                throw new IllegalArgumentException(P2pConfig.ENV_QUERY_SERVE + " needs both "
                        + P2pConfig.ENV_QUERY_ALLOW + " and " + P2pConfig.ENV_QUERY_GRAPHS + " to be non-empty");
            }
        } else if (!config.queryAllow().isEmpty() || !config.queryGraphs().isEmpty()) {
            logger.warn("cqels-p2p: {} or {} is set but {} is not true — nothing is served and they are ignored",
                    P2pConfig.ENV_QUERY_ALLOW, P2pConfig.ENV_QUERY_GRAPHS, P2pConfig.ENV_QUERY_SERVE);
        }
        queryAllowed = queryAllow.size();
        queryGraphs = graphs.size();
        Map<PeerId, Long> perPeer = new HashMap<>();
        for (String[] p : subscriptions) {
            perPeer.merge(HubRelayTransport.peerOf(Multiaddr.fromString(p[0])), 1L, Long::sum);
        }
        perPeer.forEach((peer, n) -> {
            if (n > config.lvLimits().maxSubscriptionsPerPeer()) {
                logger.warn("cqels-p2p: {} names {} live-view sources at peer {}, more than this node's configured "
                                + "per-peer cap {} ({}; the provider's own cap applies): beyond the provider's cap "
                                + "the rest are refused with REJECT limit and retried until a slot frees",
                        P2pConfig.ENV_LV_SUBSCRIBE, n, peer.toBase58(), "CQELS_P2P_LV_MAX_SUBSCRIPTIONS_PER_PEER",
                        config.lvLimits().maxSubscriptionsPerPeer());
            }
        });
        P2pKeys.Loaded identity = config.keyFile() == null ? null : P2pKeys.loadOrCreate(Path.of(config.keyFile()));
        keyLoaded = identity != null && identity.loaded();
        exporter = new LiveViewExporter(config.lvLimits(), () -> P2pPlugin.policyActive(config, engine), visibility);
        List<StreamFeed.Spec> specs = new ArrayList<>();
        for (SourceRef src : exports) {
            LiveViewExporter.ExportHandle h = exporter.export(src);
            FeedDecl f = feeds.get(src.stream());
            if (f.engineStream() != null) {
                specs.add(new StreamFeed.Spec(h, f.engineStream(), f.retainMs()));
            }
        }
        // no thread and no tap yet: the taps attach once the engine has started (engineStarted)
        feed = specs.isEmpty() ? null : new StreamFeed(engine, specs, config.lvLimits().maxExportRecords(),
                config.lvLimits().maxExportBytes(), config.lvFeedQueue());
        LiveViewProtocol lvBinding = new LiveViewProtocol(exporter, config.lvLimits());
        advertBinding = new AdvertProtocol(config.lvCommunity(), c -> {
            LiveViewDiscovery d = discovery;
            return d == null ? CompletableFuture.completedFuture(null) : d.currentAsync(c);
        }, config.discoveryLimits().maxAdvertBytes(), config.lvLimits().handshakeTimeoutMs());
        gossip = newGossip();
        relayBinding = new RelayProtocol(config.relayHub() ? new RelayHub(relayAllow, config.relayBufferBytes(),
                config.relaySocketBufferBytes()) : null);
        List<ProtocolBinding<?>> bindings = new ArrayList<>(List.of(gossip, lvBinding, advertBinding, relayBinding));
        if (config.queryServe()) {   // registered only when serving: a dial for it elsewhere is refused as unsupported
            queryServer = new PeerQueryServer(queryAllow, engine.getRepository(), graphs, config.queryLimits(),
                    () -> P2pPlugin.policyActive(config, engine), visibility, config.lvLimits().handshakeTimeoutMs());
            bindings.add(PeerQueryProtocol.responder(queryServer));
        }
        HubRelayTransport[] relay = new HubRelayTransport[1];
        // a hub with an allowlist talks to nobody else: other peers are closed before any stream opens
        UnaryOperator<ConnectionUpgrader> gate = config.relayHub() && !relayAllow.isEmpty()
                ? u -> new AllowlistUpgrader(u, relayAllow) : u -> u;
        HostBuilder builder = new HostBuilder()
                .keyType(KeyType.ED25519)
                // an explicit transport list replaces the builder's TCP default, so TCP is named too
                .transport(u -> new TcpTransport(gate.apply(u)),
                        u -> relay[0] = new HubRelayTransport(gate.apply(u), relayBinding,
                                config.relaySocketBufferBytes()))
                .protocol(bindings.toArray(ProtocolBinding<?>[]::new))
                .listen(listen.toArray(String[]::new));
        if (identity != null) {
            PrivKey key = identity.key();
            builder.builderModifier(b -> b.getIdentity().setFactory(() -> key));
        }
        host = builder.build();
        relay[0].setHost(host);
        queryClient = queryPeers.isEmpty() ? null : new PeerQueryClient(host);
        serviceTransport = new PeerServiceTransport(queryPeers, queryClient);
        try {
            host.start().get(START_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            // Future.get clears the interrupt status when it throws — restore it before propagating so the
            // caller (P2pPlugin.initialize's transactional cleanup) can observe the interrupt and re-assert
            // it after teardown, instead of the interrupt being silently swallowed. Mirrors the dial path.
            Thread.currentThread().interrupt();
            throw e;
        }
        smokeSubscription = gossip.subscribe(this::onSmokeMessage, new Topic(SMOKE_TOPIC));
        publisher = gossip.createPublisher(host.getPrivKey(), System.currentTimeMillis());
        logger.info("cqels-p2p host started: peerId={} listen={}", host.getPeerId().toBase58(),
                host.listenAddresses());
        if (!subscriptions.isEmpty() || !interests.isEmpty()) {
            LiveView view = new LiveView(config.lvLimits(), config.lvEngineBridge() ? engine : null);
            subscriber = new LiveViewSubscriber(host, lvBinding, view, config.lvLimits());
            bridgeView = view;
            for (String[] p : subscriptions) {
                view.createBridgeStream(p[2]);   // before any record, so queries can be registered over it
            }
        }
        // before discovery, so a repair answer naming a configured source finds it configured and leaves it alone
        for (String[] p : subscriptions) {
            subscriber.subscribe(p[0], new SourceRef(p[1], p[2]));
        }
        // before the static dials, so the repair-on-connect handler asks the bootstrap peers too (and start() asks
        // the peers the subscriptions above already connected)
        LiveViewDiscovery d = new LiveViewDiscovery(host, gossip, publisher, config.lvCommunity(),
                config.discoveryLimits(), System::currentTimeMillis, () -> capabilities(profiles),
                this::advertisedAddresses, subscriber, interests);
        discovery = d;
        d.start();
        for (String peer : config.staticPeers()) {
            // Best-effort, bounded per peer: an unreachable static peer must never block startup.
            try {
                Multiaddr addr = Multiaddr.fromString(peer);
                // peerOf, not Network.connect(addr): a relay address names the hub first, the target last
                host.getNetwork().connect(HubRelayTransport.peerOf(addr), addr)
                        .get(DIAL_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                logger.info("cqels-p2p dialed static peer {}", peer);
            } catch (InterruptedException e) {
                // An interrupt is NOT a per-peer failure — it means this thread is being told to stop
                // (shutdown, test timeout). Continuing would return a "started" service on an interrupted
                // thread whose next blocking call fails immediately, leaking the live host. Abort startup:
                // the throw propagates to P2pPlugin.initialize's transactional cleanup, which stops the host.
                Thread.currentThread().interrupt();
                throw new IllegalStateException(
                        "cqels-p2p startup interrupted while dialing static peer " + peer, e);
            } catch (Exception e) {
                logger.warn("cqels-p2p failed to dial static peer {} — skipped", peer, e);
            }
        }
    }

    /** The feed of an export entry: an engine stream and the retention, or {@link #NONE}. */
    private record FeedDecl(String engineStream, long retainMs) {
        static final FeedDecl NONE = new FeedDecl(null, 0);

        @Override
        public String toString() {
            return engineStream == null ? "none" : retainMs == 0 ? engineStream : engineStream + "|" + retainMs;
        }
    }

    /** The feed kind every feed field names; the only one. */
    private static final String FEED_STREAM = "stream:";

    /** Whether a field starts with the feed kind in any case, the way a field left in the wrong place does. */
    private static boolean feedKind(String field) {
        return field.regionMatches(true, 0, FEED_STREAM, 0, FEED_STREAM.length());
    }

    /** Parse the fourth and fifth fields of an export entry, {@code stream:<engineStreamName>[|<retainMs>]}. */
    private static FeedDecl feed(String[] p, String entry) {
        if (!p[3].startsWith(FEED_STREAM)) {
            throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " feed is not " + FEED_STREAM
                    + "<engineStreamName>: " + entry);
        }
        String name = p[3].substring(FEED_STREAM.length()).trim();
        if (name.isEmpty()) {
            throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " feed names no engine stream: " + entry);
        }
        try {   // the engine's stream-name bound (StreamNames.requireWithinBound)
            StreamNames.requireWithinBound(name);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " feed engine stream: " + e.getMessage(), e);
        }
        long retainMs = 0;
        if (p.length == 5) {
            try {
                retainMs = Long.parseLong(p[4].trim());
            } catch (NumberFormatException e) {
                retainMs = -1;
            }
            if (retainMs <= 0) {
                throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " retainMs is not a positive integer: "
                        + entry);
            }
        }
        return new FeedDecl(name, retainMs);
    }

    /**
     * The engine has started: attach the feeds' taps and start the feeder (idempotent). Called from
     * {@code P2pPlugin.onEngineStarted}, or from {@code initialize} when the engine already runs; never before
     * the engine runs, since a tap attached then would take the pre-start elements away from the engine.
     */
    void engineStarted() {
        StreamFeed f = feed;
        if (f != null && !feedStopped) {
            f.attach();
        }
    }

    /** The profile an export advertises when its entry names none. */
    static final String DEFAULT_PROFILE = "urn:cqels:p2p:lv:profile:default";

    /** What the exporter supports, advertised exactly: op Subscribe (snapshot then live), filter ALL. */
    private List<LvAdvert.Capability> capabilities(Map<String, String> profiles) {
        List<LvAdvert.Capability> caps = new ArrayList<>();
        for (LiveViewExporter.ExportHandle h : exporter.exports()) {
            caps.add(new LvAdvert.Capability(h.source().source(), h.source().stream(), h.gen(),
                    profiles.getOrDefault(h.source().stream(), DEFAULT_PROFILE), Set.of(LvAdvert.Op.SUBSCRIBE),
                    Set.of(LvAdvert.FilterKind.ALL), h.advertisedRetainedFrom()));
        }
        return caps;
    }

    /**
     * The node's gossipsub router, verifying every inbound message signature. Probe P2: jvm-libp2p 1.3.5's
     * {@code new Gossip()} does not — {@code GossipRouterBuilder}'s {@code messageValidator} defaults to
     * {@code PubsubRouterKt.getNOP_ROUTER_VALIDATOR()} — so an unsigned or forged message would be delivered as if
     * its {@code from} sent it. Discovery keys adverts by that signer, so the router must check it.
     */
    static Gossip newGossip() {
        GossipRouterBuilder router = new GossipRouterBuilder();
        router.setMessageValidator(PubsubRouterKt.getSIGNATURE_ROUTER_VALIDATOR());
        return new Gossip(router.build());
    }

    private static final Pattern QUERY_PEER_NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9_-]*");
    /** Never readable by a peer: the access policy, and the names RDF4J gives the null context. */
    private static final Set<String> UNLISTABLE_GRAPHS = Set.of(P2pPlugin.POLICY_GRAPH,
            "http://rdf4j.org/schema/rdf4j#nil", "http://www.openrdf.org/schema/sesame#nil");

    /** {@code CQELS_P2P_QUERY_PEERS}: each {@code <name>=<multiaddr>}, the address naming its target's PeerID. */
    private Map<String, Multiaddr> queryPeers() {
        Map<String, Multiaddr> peers = new LinkedHashMap<>();
        for (String entry : config.queryPeers()) {
            int eq = entry.indexOf('=');
            String name = eq < 0 ? "" : entry.substring(0, eq).trim();
            if (!QUERY_PEER_NAME.matcher(name).matches()) {
                throw new IllegalArgumentException(P2pConfig.ENV_QUERY_PEERS + " entry is not <name>=<multiaddr>"
                        + " with a name of [A-Za-z0-9][A-Za-z0-9_-]*: " + entry);
            }
            Multiaddr addr;
            try {
                addr = Multiaddr.fromString(entry.substring(eq + 1).trim());
            } catch (RuntimeException e) {
                throw new IllegalArgumentException(P2pConfig.ENV_QUERY_PEERS + " entry has no valid multiaddr: " + entry, e);
            }
            if (HubRelayTransport.targetOf(addr) == null) {
                throw new IllegalArgumentException(P2pConfig.ENV_QUERY_PEERS + " address lacks /p2p/<PeerID> (after "
                        + "/p2p-circuit for a relay address): " + entry);
            }
            Multiaddr other = peers.putIfAbsent(name, addr);
            if (other != null && !other.equals(addr)) {
                throw new IllegalArgumentException(P2pConfig.ENV_QUERY_PEERS + " names " + name + " twice: " + other
                        + " and " + addr);
            }
        }
        return Map.copyOf(peers);
    }

    private static IRI queryGraph(String value) {
        boolean absolute;
        try {
            absolute = ParsedIRI.create(value).isAbsolute();
        } catch (IllegalArgumentException e) {
            absolute = false;
        }
        if (!absolute) {
            throw new IllegalArgumentException(P2pConfig.ENV_QUERY_GRAPHS + " entry is not an absolute IRI: " + value);
        }
        if (UNLISTABLE_GRAPHS.contains(value)) {
            throw new IllegalArgumentException(P2pConfig.ENV_QUERY_GRAPHS + " may not list " + value
                    + ": the access policy and the null context are never readable by a peer");
        }
        return SimpleValueFactory.getInstance().createIRI(value);
    }

    /**
     * Asks the peer the operator named {@code peer} in {@code CQELS_P2P_QUERY_PEERS} one SPARQL query.
     *
     * @throws IllegalArgumentException for a name that is not declared (a raw multiaddr included)
     */
    CompletableFuture<PeerQueryResult> query(String peer, String text, long timeoutMs, long maxBytes) {
        Multiaddr addr = queryPeers.get(peer);
        PeerQueryClient client = queryClient;
        if (addr == null || client == null) {
            throw new IllegalArgumentException("peer " + peer + " is not one of " + P2pConfig.ENV_QUERY_PEERS + ": "
                    + new TreeSet<>(queryPeers.keySet()));
        }
        return client.query(addr, text, timeoutMs, maxBytes);
    }

    /** The {@code SERVICE} transport over {@code CQELS_P2P_QUERY_PEERS}, for the plugin to register. */
    PeerServiceTransport serviceTransport() {
        return serviceTransport;
    }

    /** Records for {@code p2p_status} whether the plugin registered {@link #serviceTransport}: null if so, else why not. */
    void serviceTransportNotRegistered(String why) {
        serviceTransportNotRegistered = why;
    }

    /** Whether {@code CQELS_P2P_QUERY_PEERS} names any peer (the {@code query} tool is registered then). */
    boolean asksPeers() {
        return !queryPeers.isEmpty();
    }

    private static void absoluteIri(String value, String entry) {
        try {
            if (ParsedIRI.create(value).isAbsolute()) {
                return;
            }
        } catch (IllegalArgumentException e) {
            // falls through: not an IRI at all
        }
        throw new IllegalArgumentException(P2pConfig.ENV_LV_EXPORTS + " entry has " + value
                + ", not an absolute IRI: " + entry);
    }

    private static String[] split(String entry, int parts, String env, String shape) {
        String[] p = entry.split("\\|", -1);
        if (p.length != parts || Arrays.stream(p).anyMatch(String::isBlank)) {
            throw new IllegalArgumentException(env + " entry is not " + shape + ": " + entry);
        }
        return p;
    }

    private void onSmokeMessage(MessageApi message) {
        ByteBuf data = message.getData();
        byte[] payload = new byte[data.readableBytes()];
        data.getBytes(data.readerIndex(), payload);
        for (Consumer<byte[]> listener : smokeListeners) {
            listener.accept(payload);
        }
    }

    /**
     * Mesh status as a hand-rolled JSON string (mirrors the SPI's string-payload minimalism). PeerIDs are
     * base58 and multiaddrs are {@code /}-separated component paths — neither contains JSON-special
     * characters, so no escaping is needed; live-view IRIs and names go through {@link #json}.
     */
    String statusJson() {
        // one read of each: a racing or partly failed stop() nulls each field its stage closed, the others not
        LiveViewDiscovery discovery = this.discovery;
        Host host = this.host;
        LiveViewExporter exporter = this.exporter;
        LiveViewSubscriber subscriber = this.subscriber;
        if (host == null || discovery == null || exporter == null) {
            return "{\"stopped\":true}";   // after stop(), or a stop() that closed some stages: nothing whole to report
        }
        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"peerId\":\"").append(host.getPeerId().toBase58()).append('"');
        sb.append(",\"keyFile\":{\"configured\":").append(config.keyFile() != null)
                .append(",\"loaded\":").append(keyLoaded).append('}');
        sb.append(",\"listenAddresses\":[");
        List<Multiaddr> addresses = host.listenAddresses();
        for (int i = 0; i < addresses.size(); i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append('"').append(addresses.get(i)).append('"');
        }
        sb.append("],\"connectedPeers\":").append(host.getNetwork().getConnections().size());
        RelayHub hub = relayBinding.hub();
        sb.append(",\"relay\":{\"hub\":").append(hub != null)
                .append(",\"hubReservations\":").append(hub == null ? 0 : hub.reservations())
                .append(",\"hubCircuits\":").append(hub == null ? 0 : hub.circuits())
                .append(",\"via\":").append(relayHubs).append('}');
        sb.append(",\"relayBuffer\":{\"bytes\":").append(hub == null ? 0 : hub.bufferedBytes())
                .append(",\"peakBytes\":").append(hub == null ? 0 : hub.bufferedPeakBytes())
                .append(",\"circuitsClosed\":").append(hub == null ? 0 : hub.circuitsClosedForBuffer())
                .append(",\"connectionsClosed\":").append(hub == null ? 0 : hub.connectionsClosedForBuffer())
                .append('}');
        PeerQueryServer qs = queryServer;
        sb.append(",\"query\":{\"serving\":").append(qs != null)
                .append(",\"allowed\":").append(queryAllowed)
                .append(",\"graphs\":").append(queryGraphs)
                .append(",\"peers\":").append(queryPeers.size())
                .append(",\"served\":").append(qs == null ? 0 : qs.served())
                .append(",\"refused\":").append(counters(qs == null ? Map.of() : qs.refused()))
                .append(",\"requestTimeouts\":").append(qs == null ? 0 : qs.requestTimeouts())
                .append(",\"active\":").append(qs == null ? 0 : qs.active()).append('}');
        PeerServiceTransport st = serviceTransport;
        String notRegistered = serviceTransportNotRegistered;
        sb.append(",\"serviceTransport\":{\"prefix\":").append(json(PeerServiceTransport.PREFIX))
                .append(",\"registered\":").append(notRegistered == null)
                .append(",\"reason\":").append(notRegistered == null ? "null" : json(notRegistered))
                .append(",\"refusedUndeclared\":").append(st == null ? 0 : st.refusedUndeclared())
                .append(",\"peers\":{");
        if (st != null) {
            int i = 0;
            for (Map.Entry<String, PeerServiceTransport.Counters> e : st.counters().entrySet()) {
                PeerServiceTransport.Counters c = e.getValue();
                sb.append(i++ > 0 ? "," : "").append(json(e.getKey())).append(":{\"peerId\":").append(json(c.peerId()))
                        .append(",\"requests\":").append(c.requests())
                        .append(",\"answered\":").append(c.answered())
                        .append(",\"transient\":").append(c.transientFailures())
                        .append(",\"definitive\":").append(c.definitiveFailures())
                        .append(",\"refused\":").append(c.refused())
                        .append(",\"interrupted\":").append(c.interrupted())
                        .append(",\"local\":").append(c.localFailures())
                        .append(",\"bytes\":").append(c.bytes()).append('}');
            }
        }
        sb.append("}}");
        sb.append(",\"subscribedTopics\":[\"").append(SMOKE_TOPIC).append("\",")
                .append(json(LiveViewDiscovery.TOPIC_PREFIX + discovery.community())).append(',')
                .append(json(LiveViewDiscovery.SOLICIT_PREFIX + discovery.community())).append(']');
        sb.append(",\"liveView\":{\"exports\":[");
        List<LiveViewExporter.ExportHandle> handles = exporter.exports();
        for (int i = 0; i < handles.size(); i++) {
            LiveViewExporter.ExportHandle h = handles.get(i);
            sb.append(i > 0 ? "," : "").append("{\"source\":").append(json(h.source().source()))
                    .append(",\"stream\":").append(json(h.source().stream()))
                    .append(",\"gen\":").append(json(h.gen()))
                    .append(",\"rev\":").append(h.rev())
                    .append(",\"records\":").append(h.records())
                    .append(",\"retainedFrom\":").append(h.retainedFrom())
                    .append(",\"subscribers\":").append(h.subscribers());
            StreamFeed.Status fs = feed == null ? null : feed.status(h.source().stream());
            if (fs != null) {
                sb.append(",\"feed\":{\"stream\":").append(json(fs.stream()))
                        .append(",\"state\":").append(json(fs.state()))
                        .append(",\"fed\":").append(fs.fed())
                        .append(",\"dropped\":").append(fs.dropped())
                        .append(",\"rejected\":").append(fs.rejected())
                        .append(",\"withdrawn\":").append(fs.withdrawn()).append('}');
            }
            sb.append('}');
        }
        sb.append("],\"exportCounters\":").append(counters(exporter.counters()));
        sb.append(",\"limits\":{\"creditWindow\":").append(config.lvLimits().creditWindow())
                .append(",\"sendQueueFrames\":").append(config.lvLimits().sendQueueFrames())
                .append(",\"sendQueueBytes\":").append(config.lvLimits().sendQueueBytes()).append('}');
        sb.append(",\"subscriptions\":[");
        if (subscriber != null) {
            LiveView.State state = subscriber.view().state();
            int i = 0;
            for (Map.Entry<SourceRef, String> t : subscriber.targets().entrySet()) {
                SourceRef src = t.getKey();
                LiveView.SourceState s = state.sources().get(src);
                long records = state.records().keySet().stream().filter(k -> k.src().equals(src)).count();
                sb.append(i++ > 0 ? "," : "").append("{\"peer\":").append(json(t.getValue()))
                        .append(",\"source\":").append(json(src.source()))
                        .append(",\"stream\":").append(json(src.stream()))
                        .append(",\"engineStream\":")
                        .append(subscriber.view().bridged(src) ? json(LiveView.engineStreamName(src.stream())) : "null")
                        .append(",\"connection\":").append(s == null ? "null" : json(s.connection().name()))
                        .append(",\"coverage\":")
                        .append(s == null || s.coverage() == null ? "null" : json(s.coverage().name()))
                        .append(",\"records\":").append(records)
                        .append(",\"gen\":").append(s == null || s.cursor() == null ? "null" : json(s.cursor().gen()))
                        .append(",\"rev\":").append(s == null || s.cursor() == null ? "null" : s.cursor().rev())
                        .append(",\"frontier\":").append(s == null ? "null" : time(s.frontier()))
                        .append(",\"viewFrontier\":").append(time(state.viewFrontier()))
                        .append(",\"creditWindow\":")
                        .append(s == null || s.creditWindow() == null ? "null" : s.creditWindow())
                        .append(",\"counters\":").append(counters(s == null ? Map.of() : s.counters()))
                        .append('}');
            }
        }
        Map<String, Long> dc = discovery.counters();
        dc.put(AdvertProtocol.REQUEST_TIMEOUTS, advertBinding.requestTimeouts());
        AdvertTracker t = discovery.tracker();
        sb.append("],\"discovery\":{\"community\":").append(json(discovery.community()))
                .append(",\"advertsSeen\":").append(dc.getOrDefault(AdvertTracker.ADVERTS_SEEN, 0L))
                .append(",\"peersTracked\":").append(t.peersTracked())
                .append(",\"expired\":").append(t.expired())
                .append(",\"replayDropped\":").append(dc.getOrDefault(AdvertTracker.REPLAY_DROPPED, 0L))
                .append(",\"limits\":{\"maxAdvertBytes\":").append(config.discoveryLimits().maxAdvertBytes())
                .append(",\"advertsPerPeerPerMinute\":").append(config.discoveryLimits().advertsPerPeerPerMinute())
                .append(",\"maxTrackedPeers\":").append(config.discoveryLimits().maxTrackedPeers())
                .append(",\"leaseMs\":").append(config.discoveryLimits().leaseMs()).append('}')
                .append(",\"counters\":").append(counters(dc)).append('}');
        sb.append(",\"limitations\":[");
        for (int i = 0; i < LIMITATIONS.size(); i++) {
            sb.append(i > 0 ? "," : "").append(json(LIMITATIONS.get(i)));
        }
        sb.append("]}}");
        return sb.toString();
    }

    /** An event-time frontier, {@code null} while none is known. */
    private static String time(long t) {
        return t == Long.MIN_VALUE ? "null" : String.valueOf(t);
    }

    private static String counters(Map<String, Long> counters) {
        StringBuilder sb = new StringBuilder("{");
        counters.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(e ->
                sb.append(sb.length() > 1 ? "," : "").append(json(e.getKey())).append(':').append(e.getValue()));
        return sb.append('}').toString();
    }

    /** A JSON string literal: quotes, backslashes and control characters escaped. */
    static String json(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 2).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '"' || c == '\\') {
                sb.append('\\').append(c);
            } else if (c < 0x20) {
                sb.append(String.format("\\u%04x", (int) c));
            } else {
                sb.append(c);
            }
        }
        return sb.append('"').toString();
    }

    /**
     * Attempts EVERY cleanup stage regardless of individual failures: a stage that succeeds nulls its field
     * (so a retry skips it), a failed stage keeps its field so a later call re-attempts it. {@code stopped}
     * is set only after all stages succeeded — a failed stop() throws (PluginManager.closeAll logs a
     * throwing close() and keeps closing the other plugins) and stays retryable instead of turning every
     * later close() into a no-op that leaks the host. Idempotent on the success path: the second and later
     * calls are no-ops.
     */
    void stop() throws Exception {
        if (stopped) {
            return;
        }
        Exception failure = null;
        if (discovery != null) {
            try {
                Runnable probe = discoveryCloseProbe;
                if (probe != null) {
                    probe.run();
                }
                discovery.close();
                discovery = null;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                failure = e;
                logger.warn("cqels-p2p live-view discovery close failed — continuing", e);
            }
        }
        if (subscriber != null) {
            try {
                Runnable probe = subscriberCloseProbe;
                if (probe != null) {
                    probe.run();
                }
                subscriber.close();
                subscriber = null;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
                logger.warn("cqels-p2p live-view subscriber close failed — continuing", e);
            }
        }
        if (bridgeView != null) {   // its own stage: a failed subscriber close must not leave the streams behind
            try {
                bridgeView.removeBridgeStreams();
                bridgeView = null;
            } catch (Exception e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
                logger.warn("cqels-p2p live-view engine-bridge stream removal failed — continuing", e);
            }
        }
        // the feed stage runs before the exporter's: when it succeeds, no write follows the exporter's close; when it
        // fails, the later stages still run, as for every stage
        if (feed != null && !feedStopped) {
            try {
                feed.close();
                Runnable probe = feedClosedProbe;
                if (probe != null) {
                    probe.run();
                }
                feedStopped = true;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
                logger.warn("cqels-p2p live-view feed stop failed — continuing", e);
            }
        }
        if (exporter != null) {
            try {
                exporter.close();
                exporter = null;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
                logger.warn("cqels-p2p live-view exporter close failed — continuing", e);
            }
        }
        if (queryServer != null) {   // its workers and timer, before the host's event loops stop under them
            try {
                queryServer.close();
                queryServer = null;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
                logger.warn("cqels-p2p peer-query server close failed — continuing", e);
            }
        }
        if (smokeSubscription != null) {
            try {
                smokeSubscription.unsubscribe();
                smokeSubscription = null;
            } catch (Exception e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
                logger.warn("cqels-p2p smoke-topic unsubscribe failed — continuing with host stop", e);
            }
        }
        if (host != null) {
            try {
                host.stop().get(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
                host = null;
            } catch (Exception e) {
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
                logger.warn("cqels-p2p host stop failed — close() stays retryable", e);
            }
        }
        if (failure != null) {
            throw failure;
        }
        stopped = true;
        logger.info("cqels-p2p host stopped");
    }

    // ── Package-private test hooks (mirrors PluginManager.initializedPlugins() test-only visibility) ──

    /** The host's ed25519 PeerID, base58. */
    String peerId() {
        return host.getPeerId().toBase58();
    }

    /**
     * First listen multiaddr, guaranteed dialable (with the {@code /p2p/<PeerID>} suffix); with
     * {@code CQELS_P2P_RELAY_VIA} set, the first reserved relay address, since the node's own TCP address is
     * presumably behind NAT.
     */
    String dialableAddress() {
        List<Multiaddr> addresses = host.listenAddresses();
        String addr = (config.relayVia().isEmpty() ? addresses.get(0) : addresses.stream()
                .filter(a -> a.has(Protocol.P2PCIRCUIT)).findFirst().orElse(addresses.get(0))).toString();
        return addr.contains("/p2p/") ? addr : addr + "/p2p/" + peerId();
    }

    /**
     * The address discovery advertises: none while {@code CQELS_P2P_RELAY_VIA} is set and no hub holds a
     * reservation, since the node's own TCP address is presumably behind NAT (the advert waits for a reservation).
     */
    private List<String> advertisedAddresses() {
        if (!config.relayVia().isEmpty() && host.listenAddresses().stream().noneMatch(a -> a.has(Protocol.P2PCIRCUIT))) {
            return List.of();
        }
        return List.of(dialableAddress());
    }

    /**
     * This node's live-view exports: the handle of an export whose entry names an engine stream is written by
     * its {@link StreamFeed}; any other only by an embedder.
     */
    LiveViewExporter exporter() {
        return exporter;
    }

    /** For tests: the feeds, {@code null} when no export entry names an engine stream. */
    StreamFeed feed() {
        return feed;
    }

    /** The live-view subscriber, or null when {@code CQELS_P2P_LV_SUBSCRIBE} is empty. */
    LiveViewSubscriber subscriber() {
        return subscriber;
    }

    /** For tests: the live-view discovery, {@code null} when it is not running. */
    LiveViewDiscovery discovery() {
        return discovery;
    }

    /** Register a listener for smoke-topic payloads. */
    void addSmokeListener(Consumer<byte[]> listener) {
        smokeListeners.add(listener);
    }

    /**
     * Publish one payload on the smoke topic, bounded. Before the gossipsub mesh forms this throws with a
     * {@link io.libp2p.pubsub.NoPeersForOutboundMessageException} cause — callers retry (verified behavior).
     */
    void publishSmoke(byte[] payload) throws Exception {
        publisher.publish(Unpooled.wrappedBuffer(payload), new Topic(SMOKE_TOPIC))
                .get(PUBLISH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }
}
