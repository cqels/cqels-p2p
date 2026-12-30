package org.cqels.p2p;

import org.cqels.p2p.liveview.LiveViewLimits;
import org.cqels.p2p.liveview.discovery.DiscoveryLimits;
import org.cqels.p2p.query.QueryLimits;
import org.cqels.p2p.relay.RelayHub;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;
import java.util.function.Function;

/**
 * Environment-derived configuration for the {@link P2pPlugin}. The SPI's per-plugin config map is
 * empty in this version (a forward-compat seam), so env vars are the only production channel — the same
 * pattern as every other cqels-mcp feature gate (e.g. {@code CQELS_MCP_REASONING}).
 *
 * @param enabled     {@code true} only when {@code CQELS_P2P_ENABLED} is (case-insensitively) "true";
 *                    everything else — unset included — leaves the plugin fully inert
 * @param listenAddr  the libp2p listen multiaddr ({@code CQELS_P2P_LISTEN}, default
 *                    {@code /ip4/127.0.0.1/tcp/0})
 * @param staticPeers full peer multiaddrs to dial at startup, including the {@code /p2p/<PeerID>} suffix
 *                    ({@code CQELS_P2P_PEERS}, comma-separated; blank entries skipped)
 * @param lvExports   live-view streams this node exports, each {@code <sourceIri>|<streamIri>},
 *                    {@code <sourceIri>|<streamIri>|<profileIri>} or
 *                    {@code <sourceIri>|<streamIri>|<profileIri>|stream:<engineStreamName>[|<retainMs>]}
 *                    ({@code CQELS_P2P_LV_EXPORTS}, comma-separated), kept as raw strings and parsed in
 *                    {@code P2pService.start}. An entry that names a feed exports the elements pushed to that
 *                    engine stream after the engine has started ({@code StreamFeed}); one without serves an empty
 *                    stream that only an embedder holding its {@code ExportHandle} can write
 * @param lvSubscribe live-view subscriptions, each {@code <peerMultiaddr>|<sourceIri>|<streamIri>} with the
 *                    {@code /p2p/<PeerID>} suffix ({@code CQELS_P2P_LV_SUBSCRIBE}, comma-separated)
 * @param lvPolicyActive {@code CQELS_P2P_LV_POLICY_ACTIVE}: treat a policy as active — every
 *                    subscription is refused without the host's governance seam, and filtered by it with one
 * @param lvEngineBridge {@code CQELS_P2P_LV_ENGINE_BRIDGE} (default false): push installed records into
 *                    the engine stream {@code lv_<localName>} of each stream IRI (append-only; see the status
 *                    limitations). The {@code lv_} prefix is reserved for the bridge: user streams must not
 *                    use it, since the bridge adopts an existing stream of that name
 * @param lvLimits    the {@code CQELS_P2P_LV_*} bounds ({@link LiveViewLimits}); the resume ring
 *                    ({@code _RETAIN_REVS}, {@code _RETAIN_BYTES}) defaults to half the send queue
 *                    ({@code _SEND_QUEUE_FRAMES}, {@code _SEND_QUEUE_BYTES}) and may not be set above that half
 * @param keyFile     {@code CQELS_P2P_KEY_FILE}: the persisted ed25519 identity (loaded if present, generated
 *                    and written 0600 if absent), or {@code null} for a fresh key per start
 * @param lvCommunity {@code CQELS_P2P_LV_COMMUNITY} (default {@code default}): the advert topic
 *                    {@code cqels/p2p/lv/adverts/<community>}
 * @param lvInterest  standing interest, each {@code <profileIri>} or {@code <profileIri>|<filterKind>…}
 *                    ({@code CQELS_P2P_LV_INTEREST}, comma-separated): subscribe to every advertised stream of a
 *                    listed profile in this community
 * @param discoveryLimits the discovery bounds ({@code CQELS_P2P_LV_ADVERT_MAX_BYTES} and the others)
 * @param relayHub    {@code CQELS_P2P_RELAY_HUB} (default false): serve {@code /cqels/relay/1.0.0} to other nodes
 * @param relayVia    hubs to reserve on, each {@code <hubMultiaddr>/p2p/<hubPeerId>} ({@code CQELS_P2P_RELAY_VIA},
 *                    comma-separated): the node is then reachable as {@code <hub>/p2p-circuit/p2p/<self>}
 * @param relayAllow  the PeerIDs a hub serves ({@code CQELS_P2P_RELAY_ALLOW}, comma-separated); empty serves
 *                    any peer that can reach it
 * @param lvFeedQueue elements each fed export queues between the engine stream and the feeder thread
 *                    ({@code CQELS_P2P_LV_FEED_QUEUE}, default 10 000, at most 1 000 000: the queue is
 *                    allocated at start); a full queue drops whole elements
 * @param relayBufferBytes a hub's high-water mark of bytes held per receiver connection
 *                    ({@code CQELS_P2P_RELAY_BUFFER_BYTES}, default 1 MiB, at least 65536); the hub-wide cap, 64
 *                    times it but at least 16 MiB ({@link RelayHub#HUB_CAP_FLOOR}), derives from it. Read on a hub
 *                    only: on a node that is not a hub a set value is ignored with a warning and this is the default
 * @param relaySocketBufferBytes the kernel socket buffer of each node's connection to a hub, node-to-hub direction
 *                    ({@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES}, default 212,992, 0 to 2147483647; 0 leaves the
 *                    kernel's default): a hub sets it as {@code SO_RCVBUF} on each reserved node's connection,
 *                    a node as {@code SO_SNDBUF} on its hub connection when it reserves. Read on a hub and on a node
 *                    alike; any other value fails start
 * @param queryServe {@code CQELS_P2P_QUERY_SERVE} (default false): serve {@code /cqels/query/1.0}; it is then
 *                    registered on the host, and start fails unless both lists below are non-empty
 * @param queryAllow  the PeerIDs that may ask this node ({@code CQELS_P2P_QUERY_ALLOW}, comma-separated)
 * @param queryGraphs the graph IRIs they may read ({@code CQELS_P2P_QUERY_GRAPHS}, comma-separated); the policy graph
 *                    and the null-context names are refused at start
 * @param queryPeers  the peers this node may ask, each {@code <name>=<multiaddr>/p2p/<PeerID>}, possibly through
 *                    {@code /p2p-circuit} ({@code CQELS_P2P_QUERY_PEERS}, comma-separated): the {@code query} tool is
 *                    registered only when there is one
 * @param queryLimits the {@code CQELS_P2P_QUERY_*} bounds ({@link QueryLimits}). Read on a serving node only: on any
 *                    other node a set value is ignored with a warning and these are the defaults
 */
public record P2pConfig(boolean enabled, String listenAddr, List<String> staticPeers, List<String> lvExports,
                        List<String> lvSubscribe, boolean lvPolicyActive, boolean lvEngineBridge,
                        LiveViewLimits lvLimits, String keyFile, String lvCommunity, List<String> lvInterest,
                        DiscoveryLimits discoveryLimits, boolean relayHub, List<String> relayVia,
                        List<String> relayAllow, int lvFeedQueue, long relayBufferBytes, int relaySocketBufferBytes,
                        boolean queryServe, List<String> queryAllow, List<String> queryGraphs,
                        List<String> queryPeers, QueryLimits queryLimits) {

    private static final Logger logger = LoggerFactory.getLogger(P2pConfig.class);

    static final String ENV_ENABLED = "CQELS_P2P_ENABLED";
    static final String ENV_LISTEN = "CQELS_P2P_LISTEN";
    static final String ENV_PEERS = "CQELS_P2P_PEERS";
    static final String ENV_LV_EXPORTS = "CQELS_P2P_LV_EXPORTS";
    static final String ENV_LV_SUBSCRIBE = "CQELS_P2P_LV_SUBSCRIBE";
    static final String ENV_LV_POLICY_ACTIVE = "CQELS_P2P_LV_POLICY_ACTIVE";
    static final String ENV_LV_ENGINE_BRIDGE = "CQELS_P2P_LV_ENGINE_BRIDGE";
    static final String ENV_KEY_FILE = "CQELS_P2P_KEY_FILE";
    static final String ENV_LV_COMMUNITY = "CQELS_P2P_LV_COMMUNITY";
    static final String ENV_LV_INTEREST = "CQELS_P2P_LV_INTEREST";
    static final String ENV_RELAY_HUB = "CQELS_P2P_RELAY_HUB";
    static final String ENV_RELAY_VIA = "CQELS_P2P_RELAY_VIA";
    static final String ENV_RELAY_ALLOW = "CQELS_P2P_RELAY_ALLOW";
    static final String ENV_LV_FEED_QUEUE = "CQELS_P2P_LV_FEED_QUEUE";
    static final String ENV_RELAY_BUFFER_BYTES = "CQELS_P2P_RELAY_BUFFER_BYTES";
    static final String ENV_RELAY_SOCKET_BUFFER_BYTES = "CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES";
    static final String ENV_QUERY_SERVE = "CQELS_P2P_QUERY_SERVE";
    static final String ENV_QUERY_ALLOW = "CQELS_P2P_QUERY_ALLOW";
    static final String ENV_QUERY_GRAPHS = "CQELS_P2P_QUERY_GRAPHS";
    static final String ENV_QUERY_PEERS = "CQELS_P2P_QUERY_PEERS";
    static final String DEFAULT_LISTEN = "/ip4/127.0.0.1/tcp/0";
    static final String DEFAULT_COMMUNITY = "default";
    static final int DEFAULT_FEED_QUEUE = 10_000;
    /** Each fed export allocates its queue at start, so the bound is kept far below an int's range. */
    static final int MAX_FEED_QUEUE = 1_000_000;

    /**
     * The shape without live views: no exports, subscriptions or interests, default live-view and discovery limits,
     * no key file (an ephemeral identity), the default community, no relay hub role or reservation, and no peer
     * query, served or asked.
     */
    public P2pConfig(boolean enabled, String listenAddr, List<String> staticPeers) {
        this(enabled, listenAddr, staticPeers, List.of(), List.of(), false, false, LiveViewLimits.defaults(), null,
                DEFAULT_COMMUNITY, List.of(), DiscoveryLimits.defaults(), false, List.of(), List.of(),
                DEFAULT_FEED_QUEUE, RelayHub.DEFAULT_HIGH_WATER, RelayHub.DEFAULT_SOCKET_BUFFER_BYTES, false, List.of(),
                List.of(), List.of(), QueryLimits.defaults());
    }

    /**
     * @param env environment-variable lookup (production: {@code System::getenv}; tests inject a map)
     */
    public static P2pConfig fromEnv(Function<String, String> env) {
        boolean enabled = "true".equalsIgnoreCase(env.apply(ENV_ENABLED));
        String listen = env.apply(ENV_LISTEN);
        if (listen == null || listen.isBlank()) {
            listen = DEFAULT_LISTEN;
        }
        boolean relayHub = "true".equalsIgnoreCase(env.apply(ENV_RELAY_HUB));
        return new P2pConfig(enabled, listen.trim(), list(env.apply(ENV_PEERS)), list(env.apply(ENV_LV_EXPORTS)),
                list(env.apply(ENV_LV_SUBSCRIBE)), "true".equalsIgnoreCase(env.apply(ENV_LV_POLICY_ACTIVE)),
                "true".equalsIgnoreCase(env.apply(ENV_LV_ENGINE_BRIDGE)),
                enabled ? LiveViewLimits.fromEnv(env) : LiveViewLimits.defaults(),
                blankToNull(env.apply(ENV_KEY_FILE)), enabled ? community(env.apply(ENV_LV_COMMUNITY)) : DEFAULT_COMMUNITY,
                list(env.apply(ENV_LV_INTEREST)), enabled ? DiscoveryLimits.fromEnv(env) : DiscoveryLimits.defaults(),
                relayHub, list(env.apply(ENV_RELAY_VIA)),
                list(env.apply(ENV_RELAY_ALLOW)), enabled ? feedQueue(env.apply(ENV_LV_FEED_QUEUE)) : DEFAULT_FEED_QUEUE,
                enabled ? relayBufferBytes(env.apply(ENV_RELAY_BUFFER_BYTES), relayHub) : RelayHub.DEFAULT_HIGH_WATER,
                enabled ? relaySocketBufferBytes(env.apply(ENV_RELAY_SOCKET_BUFFER_BYTES))
                        : RelayHub.DEFAULT_SOCKET_BUFFER_BYTES,
                "true".equalsIgnoreCase(env.apply(ENV_QUERY_SERVE)), list(env.apply(ENV_QUERY_ALLOW)),
                list(env.apply(ENV_QUERY_GRAPHS)), list(env.apply(ENV_QUERY_PEERS)),
                enabled ? queryLimits(env, "true".equalsIgnoreCase(env.apply(ENV_QUERY_SERVE)))
                        : QueryLimits.defaults());
    }

    /**
     * The {@code CQELS_P2P_QUERY_*} bounds apply to a node that serves only: on any other node a set value is ignored
     * with a warning, as {@code CQELS_P2P_RELAY_BUFFER_BYTES} is on a node that is not a hub, so it cannot fail that
     * node's start.
     */
    private static QueryLimits queryLimits(Function<String, String> env, boolean serve) {
        if (serve) {
            return QueryLimits.fromEnv(env);
        }
        boolean set;
        try {
            set = !QueryLimits.fromEnv(env).equals(QueryLimits.defaults());
        } catch (IllegalArgumentException e) {
            set = true;
        }
        if (set) {
            logger.warn("cqels-p2p: a CQELS_P2P_QUERY_* bound is set but {} is not true — the bounds apply to a node"
                    + " that serves only and are ignored", ENV_QUERY_SERVE);
        }
        return QueryLimits.defaults();
    }

    /**
     * {@code CQELS_P2P_RELAY_BUFFER_BYTES}: at least {@link RelayHub#MIN_HIGH_WATER} bytes (a mark below the 64 KiB
     * frames senders write pauses them at once), and small enough for the hub-wide cap, 64 times it. Read on a hub
     * only: on a node that is not a hub a set value is ignored with a warning, as {@code CQELS_P2P_RELAY_ALLOW} is
     * ({@code P2pService.start}), so it cannot fail that node's start.
     */
    private static long relayBufferBytes(String raw, boolean relayHub) {
        if (raw == null || raw.isBlank()) {
            return RelayHub.DEFAULT_HIGH_WATER;
        }
        if (!relayHub) {
            logger.warn("cqels-p2p: {} is set but {} is not true — the high-water mark applies to a hub only and is"
                    + " ignored", ENV_RELAY_BUFFER_BYTES, ENV_RELAY_HUB);
            return RelayHub.DEFAULT_HIGH_WATER;
        }
        long value;
        try {
            value = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ENV_RELAY_BUFFER_BYTES + " is not an integer: " + raw, e);
        }
        if (value < RelayHub.MIN_HIGH_WATER || value > Long.MAX_VALUE / 64) {
            throw new IllegalArgumentException(ENV_RELAY_BUFFER_BYTES + " must be in " + RelayHub.MIN_HIGH_WATER
                    + ".." + Long.MAX_VALUE / 64 + " bytes: " + value);
        }
        return value;
    }

    /**
     * {@code CQELS_P2P_RELAY_SOCKET_BUFFER_BYTES}: 0 (the kernel's default) or a positive int of bytes. Read on a hub
     * and on a node alike: the hub sets it on its reserved nodes' connections, a node on its hub connections.
     */
    private static int relaySocketBufferBytes(String raw) {
        if (raw == null || raw.isBlank()) {
            return RelayHub.DEFAULT_SOCKET_BUFFER_BYTES;
        }
        long value;
        try {
            value = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ENV_RELAY_SOCKET_BUFFER_BYTES + " is not an integer: " + raw, e);
        }
        if (value < 0 || value > Integer.MAX_VALUE) {
            throw new IllegalArgumentException(ENV_RELAY_SOCKET_BUFFER_BYTES + " must be in 0.." + Integer.MAX_VALUE
                    + " bytes (0: the kernel's default): " + value);
        }
        return (int) value;
    }

    /** {@code CQELS_P2P_LV_FEED_QUEUE}: a positive integer, in the shape of the other {@code CQELS_P2P_LV_*} bounds. */
    private static int feedQueue(String raw) {
        if (raw == null || raw.isBlank()) {
            return DEFAULT_FEED_QUEUE;
        }
        long value;
        try {
            value = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(ENV_LV_FEED_QUEUE + " is not an integer: " + raw, e);
        }
        if (value <= 0 || value > MAX_FEED_QUEUE) {
            throw new IllegalArgumentException(ENV_LV_FEED_QUEUE + " must be in 1.." + MAX_FEED_QUEUE + ": " + value);
        }
        return (int) value;
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s.trim();
    }

    /** A community is a topic segment: 1–64 of {@code [A-Za-z0-9._-]}. */
    private static String community(String raw) {
        if (raw == null || raw.isBlank()) {
            return DEFAULT_COMMUNITY;
        }
        String c = raw.trim();
        if (!c.matches("[A-Za-z0-9._-]{1,64}")) {
            throw new IllegalArgumentException(ENV_LV_COMMUNITY + " must be 1-64 of [A-Za-z0-9._-]: " + raw);
        }
        return c;
    }

    private static List<String> list(String csv) {
        return csv == null ? List.of()
                : Arrays.stream(csv.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();
    }
}
