package org.cqels.p2p.liveview;

import java.util.function.Function;

/**
 * The bounds of the live-view protocol, all env-configurable as {@code CQELS_P2P_LV_*}. Every
 * value is a hard cap: passing one is an explicit, counted event (GAP overflow, REJECT limit, close with
 * reason), never a silent drop. The 1 KiB frame-header cap is a constant ({@code LvFrame.MAX_HEADER_BYTES}),
 * not a limit here.
 *
 * @param maxSubscriptions        concurrent subscriptions one provider serves ({@code _MAX_SUBSCRIPTIONS}, 64)
 * @param maxSubscriptionsPerPeer concurrent subscriptions one subscriber PeerID may hold
 *                                ({@code _MAX_SUBSCRIPTIONS_PER_PEER}, 8)
 * @param maxBodyBytes            N-Quads body of one frame ({@code _MAX_BODY_BYTES}, 256 KiB)
 * @param maxStatements           statements in one record ({@code _MAX_STATEMENTS}, 1 000)
 * @param maxSnapshotRecords      records in one snapshot ({@code _MAX_SNAPSHOT_RECORDS}, 100 000)
 * @param maxSnapshotBytes        body bytes in one snapshot ({@code _MAX_SNAPSHOT_BYTES}, 64 MiB)
 * @param maxExportRecords        current records one exported stream holds; an insert past it is refused to the
 *                                embedder ({@code _MAX_EXPORT_RECORDS}, 100 000 — what one snapshot can carry)
 * @param maxExportBytes          current body bytes one exported stream holds, likewise
 *                                ({@code _MAX_EXPORT_BYTES}, 64 MiB)
 * @param liveBufferFrames        live frames a consumer buffers while a snapshot installs
 *                                ({@code _LIVE_BUFFER_FRAMES}, 10 000)
 * @param liveBufferBytes         body bytes of the live frames a consumer buffers while a snapshot installs
 *                                ({@code _LIVE_BUFFER_BYTES}, 64 MiB)
 * @param creditWindow            record frames in flight without an ACK ({@code _CREDIT_WINDOW}, 256). The window
 *                                in effect is the smaller of the provider's and the subscriber's, and it bounds the
 *                                rate of record frames a subscription can follow to about one window per ACK round
 *                                trip.
 * @param handshakeTimeoutMs      SUBSCRIBE→ACCEPT/REJECT deadline ({@code _HANDSHAKE_TIMEOUT_MS}, 10 s)
 * @param heartbeatMs             provider FRONTIER heartbeat period ({@code _HEARTBEAT_MS}, 5 s)
 * @param staleMisses             missed heartbeats before a source is STALE ({@code _STALE_MISSES}, 3)
 * @param slowConsumerMs          time blocked — at zero credit, or with the stream or its connection not
 *                                writable — before the provider closes with GAP overflow
 *                                ({@code _SLOW_CONSUMER_MS}, 30 s)
 * @param retainRevs              revisions a provider keeps for resume ({@code _RETAIN_REVS}; unset: half of
 *                                {@code _SEND_QUEUE_FRAMES}, 5 000)
 * @param retainBytes             body bytes of the revisions a provider keeps for resume; the oldest go first
 *                                ({@code _RETAIN_BYTES}; unset: half of {@code _SEND_QUEUE_BYTES}, 8 MiB). A resume
 *                                replays the retained revisions through the send queue at once, so each retain
 *                                bound is at most half its queue bound: the other half is headroom for the writes
 *                                that arrive before the replay is ACKed. A larger explicit value fails start.
 * @param sendQueueFrames         frames queued for one subscriber before GAP overflow
 *                                ({@code _SEND_QUEUE_FRAMES}, 10 000)
 * @param sendQueueBytes          body bytes queued for one subscriber before GAP overflow
 *                                ({@code _SEND_QUEUE_BYTES}, 16 MiB)
 * @param maxViewRecords          records one consumer view holds ({@code _MAX_VIEW_RECORDS}, 100 000)
 * @param rangeMs                 event-time range of the view, 0 = no expiry ({@code _RANGE_MS}, 0)
 * @param latenessMs              allowed lateness behind a source's frontier ({@code _LATENESS_MS}, 0)
 */
public record LiveViewLimits(int maxSubscriptions, int maxSubscriptionsPerPeer, int maxBodyBytes,
                             int maxStatements, int maxSnapshotRecords, long maxSnapshotBytes,
                             int maxExportRecords, long maxExportBytes,
                             int liveBufferFrames, long liveBufferBytes, int creditWindow, long handshakeTimeoutMs,
                             long heartbeatMs, int staleMisses, long slowConsumerMs, int retainRevs, long retainBytes,
                             int sendQueueFrames, long sendQueueBytes, int maxViewRecords, long rangeMs,
                             long latenessMs) {

    static final String PREFIX = "CQELS_P2P_LV_";

    /** The defaults. */
    public static LiveViewLimits defaults() {
        return fromEnv(name -> null);
    }

    /**
     * @param env environment-variable lookup (production: {@code System::getenv}; tests inject a map)
     * @throws IllegalArgumentException naming the variable whose value is not a positive integer
     *                                  (non-negative for {@code _RANGE_MS} and {@code _LATENESS_MS}), or the
     *                                  pair when an explicit resume ring leaves the send queue no headroom
     */
    public static LiveViewLimits fromEnv(Function<String, String> env) {
        int sendQueueFrames = (int) positive(env, "SEND_QUEUE_FRAMES", 10_000, Integer.MAX_VALUE);
        long sendQueueBytes = positive(env, "SEND_QUEUE_BYTES", 16L * 1024 * 1024, Long.MAX_VALUE);
        return new LiveViewLimits(
                (int) positive(env, "MAX_SUBSCRIPTIONS", 64, Integer.MAX_VALUE),
                (int) positive(env, "MAX_SUBSCRIPTIONS_PER_PEER", 8, Integer.MAX_VALUE),
                (int) positive(env, "MAX_BODY_BYTES", 256 * 1024, Integer.MAX_VALUE - 4096),
                (int) positive(env, "MAX_STATEMENTS", 1_000, Integer.MAX_VALUE),
                (int) positive(env, "MAX_SNAPSHOT_RECORDS", 100_000, Integer.MAX_VALUE),
                positive(env, "MAX_SNAPSHOT_BYTES", 64L * 1024 * 1024, Long.MAX_VALUE),
                (int) positive(env, "MAX_EXPORT_RECORDS", 100_000, Integer.MAX_VALUE),
                positive(env, "MAX_EXPORT_BYTES", 64L * 1024 * 1024, Long.MAX_VALUE),
                (int) positive(env, "LIVE_BUFFER_FRAMES", 10_000, Integer.MAX_VALUE),
                positive(env, "LIVE_BUFFER_BYTES", 64L * 1024 * 1024, Long.MAX_VALUE),
                (int) positive(env, "CREDIT_WINDOW", 256, Integer.MAX_VALUE),
                positive(env, "HANDSHAKE_TIMEOUT_MS", 10_000, Long.MAX_VALUE),
                positive(env, "HEARTBEAT_MS", 5_000, Long.MAX_VALUE),
                (int) positive(env, "STALE_MISSES", 3, Integer.MAX_VALUE),
                positive(env, "SLOW_CONSUMER_MS", 30_000, Long.MAX_VALUE),
                (int) retain(env, "RETAIN_REVS", sendQueueFrames, "SEND_QUEUE_FRAMES"),
                retain(env, "RETAIN_BYTES", sendQueueBytes, "SEND_QUEUE_BYTES"),
                sendQueueFrames,
                sendQueueBytes,
                (int) positive(env, "MAX_VIEW_RECORDS", 100_000, Integer.MAX_VALUE),
                nonNegative(env, "RANGE_MS", 0),
                nonNegative(env, "LATENESS_MS", 0));
    }

    /**
     * A resume replays the whole ring through the send queue: the ring may take at most half of it, leaving the
     * rest for writes that arrive before the replay is ACKed. Unset, it is that half; set larger, start fails.
     */
    private static long retain(Function<String, String> env, String key, long queue, String queueKey) {
        long bound = Math.max(1, queue / 2);
        String raw = env.apply(PREFIX + key);
        if (raw == null || raw.isBlank()) {
            return bound;
        }
        long value = positive(env, key, bound, Long.MAX_VALUE);
        if (value > bound) {
            throw new IllegalArgumentException(PREFIX + key + " (" + value + ") must not exceed half of " + PREFIX
                    + queueKey + " (" + queue + " / 2 = " + bound + "): a resume replays the retained revisions "
                    + "through the send queue, and the other half is headroom for writes during the replay");
        }
        return value;
    }

    private static long positive(Function<String, String> env, String key, long dflt, long max) {
        long value = parse(env, key, dflt);
        if (value <= 0 || value > max) {
            throw new IllegalArgumentException(PREFIX + key + " must be in 1.." + max + ": " + value);
        }
        return value;
    }

    private static long nonNegative(Function<String, String> env, String key, long dflt) {
        long value = parse(env, key, dflt);
        if (value < 0) {
            throw new IllegalArgumentException(PREFIX + key + " must be >= 0: " + value);
        }
        return value;
    }

    private static long parse(Function<String, String> env, String key, long dflt) {
        String raw = env.apply(PREFIX + key);
        if (raw == null || raw.isBlank()) {
            return dflt;
        }
        try {
            return Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(PREFIX + key + " is not an integer: " + raw, e);
        }
    }
}
