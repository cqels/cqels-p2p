package org.cqels.p2p.liveview.discovery;

import java.util.function.Function;

/**
 * The bounds of live-view discovery, env-configurable as {@code CQELS_P2P_LV_*} like
 * {@code LiveViewLimits}. Passing one is a counted drop reported in {@code p2p_status.liveView.discovery}, never
 * silent.
 *
 * @param maxAdvertBytes          encoded size of one advert ({@code _ADVERT_MAX_BYTES}, 16 KiB)
 * @param advertsPerPeerPerMinute the floor of the adverts accepted from one peer in any 60 s
 *                                ({@code _ADVERTS_PER_PEER_PER_MIN}, 12); an advert whose own lease renews faster is
 *                                allowed {@link #renewalsPerMinute} of it, at most {@link #MAX_RATE_PER_MIN}
 * @param maxTrackedPeers         advertising peers tracked at once ({@code _MAX_TRACKED_PEERS}, 256)
 * @param leaseMs                 lease an advert grants, re-advertised at half of it ({@code _LEASE_MS}, 300 s,
 *                                {@link #MIN_LEASE_MS}..{@link #MAX_LEASE_MS})
 */
public record DiscoveryLimits(int maxAdvertBytes, int advertsPerPeerPerMinute, int maxTrackedPeers, long leaseMs) {

    static final String PREFIX = "CQELS_P2P_LV_";

    /**
     * Protocol bounds, the same on every node, so that any two nodes whose {@code _LEASE_MS} is in range accept each
     * other's adverts whatever else either configures: a lease of at least 5 s needs at most
     * {@link #MAX_RATE_PER_MIN} adverts a minute, and one of at most 1 h ends within {@link #MAX_LEASE_AHEAD_MS}.
     */
    public static final long MIN_LEASE_MS = 5_000;
    public static final long MAX_LEASE_MS = 3_600_000;
    /** How far ahead an accepted advert's lease may end: twice {@link #MAX_LEASE_MS}, which also bounds clock skew. */
    public static final long MAX_LEASE_AHEAD_MS = 2 * MAX_LEASE_MS;
    /**
     * The most adverts a minute a peer's short lease earns it: above the 49 that {@link #ratePerMinute} gives a
     * {@link #MIN_LEASE_MS} lease, its skew allowance included.
     */
    public static final int MAX_RATE_PER_MIN = 60;

    public static DiscoveryLimits defaults() {
        return fromEnv(name -> null);
    }

    /**
     * @param env environment-variable lookup (production: {@code System::getenv}; tests inject a map)
     * @throws IllegalArgumentException naming the variable whose value is not a positive integer, or a
     *                                  {@code _LEASE_MS} outside {@link #MIN_LEASE_MS}..{@link #MAX_LEASE_MS}
     */
    public static DiscoveryLimits fromEnv(Function<String, String> env) {
        return new DiscoveryLimits(
                (int) positive(env, "ADVERT_MAX_BYTES", 16 * 1024, 1, Integer.MAX_VALUE),
                (int) positive(env, "ADVERTS_PER_PEER_PER_MIN", 12, 1, Integer.MAX_VALUE),
                (int) positive(env, "MAX_TRACKED_PEERS", 256, 1, Integer.MAX_VALUE),
                positive(env, "LEASE_MS", 300_000, MIN_LEASE_MS, MAX_LEASE_MS));
    }

    /**
     * The adverts a healthy provider with this lease sends in any 60 s: a renewal every {@code leaseMs / 2}, plus
     * one repair answer minted in between.
     */
    public static long renewalsPerMinute(long leaseMs) {
        long half = Math.max(1, leaseMs / 2);
        return (60_000 + half - 1) / half + 1;
    }

    /**
     * The adverts accepted from a peer in any 60 s when its latest advert's lease has {@code remainingMs} left: the
     * configured floor, or the renewals of a lease of half that remainder up to {@link #MAX_RATE_PER_MIN}, whichever
     * is higher. Halving absorbs a clock behind the provider's by up to the lease itself, the most a lease survives
     * the other way (a clock that far ahead sees it already past).
     */
    public int ratePerMinute(long remainingMs) {
        return (int) Math.max(advertsPerPeerPerMinute,
                Math.min(MAX_RATE_PER_MIN, renewalsPerMinute(remainingMs / 2)));
    }

    private static long positive(Function<String, String> env, String key, long dflt, long min, long max) {
        String raw = env.apply(PREFIX + key);
        long value;
        if (raw == null || raw.isBlank()) {
            value = dflt;
        } else {
            try {
                value = Long.parseLong(raw.trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException(PREFIX + key + " is not an integer: " + raw, e);
            }
        }
        if (value < min || value > max) {
            throw new IllegalArgumentException(PREFIX + key + " must be in " + min + ".." + max + ": " + value);
        }
        return value;
    }
}
