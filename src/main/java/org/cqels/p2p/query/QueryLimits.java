package org.cqels.p2p.query;

import java.util.function.Function;

/**
 * The bounds of {@code /cqels/query/1.0}, each read from {@code CQELS_P2P_QUERY_<NAME>}; a body chunk is a fixed
 * {@link #CHUNK_BYTES}.
 *
 * @param maxTextBytes         query text a request may carry ({@code _MAX_TEXT_BYTES}, 64 KiB)
 * @param maxDeadlineMs        longest deadline a responder grants; a longer request is cut to it
 *                             ({@code _MAX_DEADLINE_MS}, 30 000)
 * @param maxResponseBytes     largest response body a responder sends; the smaller of it and the request's
 *                             {@code maxBytes} applies ({@code _MAX_RESPONSE_BYTES}, 8 MiB)
 * @param maxConcurrent        queries evaluated at once, from all peers ({@code _MAX_CONCURRENT}, 8)
 * @param maxConcurrentPerPeer queries evaluated at once for one peer ({@code _MAX_CONCURRENT_PER_PEER}, 2)
 * @param perPeerPerMinute     queries one peer may start in a minute ({@code _PER_PEER_PER_MIN}, 60)
 */
public record QueryLimits(int maxTextBytes, long maxDeadlineMs, long maxResponseBytes, int maxConcurrent,
                          int maxConcurrentPerPeer, int perPeerPerMinute) {

    static final String PREFIX = "CQELS_P2P_QUERY_";
    /** The body bytes one {@code B} frame carries at most. */
    public static final int CHUNK_BYTES = 64 * 1024;
    /** The largest deadline any {@code MAX_DEADLINE_MS} may be set to, and the most an asker waits for one query. */
    public static final long DEADLINE_CEILING_MS = 24L * 3600 * 1000;
    /** The most body bytes an asker accepts for one query, whatever {@code maxBytes} it was given. */
    public static final long RESPONSE_CEILING_BYTES = 64L * 1024 * 1024;

    public static QueryLimits defaults() {
        return fromEnv(name -> null);
    }

    /**
     * @param env environment-variable lookup (production: {@code System::getenv}; tests inject a map)
     * @throws IllegalArgumentException naming the variable whose value is not an integer in its range
     */
    public static QueryLimits fromEnv(Function<String, String> env) {
        return new QueryLimits(
                (int) positive(env, "MAX_TEXT_BYTES", 64 * 1024, 16L * 1024 * 1024),
                positive(env, "MAX_DEADLINE_MS", 30_000, DEADLINE_CEILING_MS),
                positive(env, "MAX_RESPONSE_BYTES", 8L * 1024 * 1024, Long.MAX_VALUE),
                (int) positive(env, "MAX_CONCURRENT", 8, 1024),
                (int) positive(env, "MAX_CONCURRENT_PER_PEER", 2, 1024),
                (int) positive(env, "PER_PEER_PER_MIN", 60, Integer.MAX_VALUE));
    }

    private static long positive(Function<String, String> env, String key, long dflt, long max) {
        String raw = env.apply(PREFIX + key);
        if (raw == null || raw.isBlank()) {
            return dflt;
        }
        long value;
        try {
            value = Long.parseLong(raw.trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(PREFIX + key + " is not an integer: " + raw, e);
        }
        if (value <= 0 || value > max) {
            throw new IllegalArgumentException(PREFIX + key + " must be in 1.." + max + ": " + value);
        }
        return value;
    }
}
