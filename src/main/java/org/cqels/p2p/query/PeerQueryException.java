package org.cqels.p2p.query;

/**
 * A peer query that did not produce a whole answer. {@link #code} is the responder's {@code ERR} code
 * ({@code unauthorised}, {@code policy-active}, {@code timeout}, {@code too-large}, {@code busy}, {@code unsupported},
 * {@code service-refused}, {@code invalid}, {@code unavailable}), or one the asking side sets: {@code unsupported} when
 * the peer does not serve the protocol, {@code unreachable} when it cannot be reached, {@code timeout} past the asking
 * side's own bound, {@code too-large} past the request's {@code maxBytes}, {@code truncated} for a response that ends
 * without its {@code END} frame or whose byte count does not match, and {@code invalid} for a malformed frame.
 * {@link #fromPeer()} tells the two apart: true only for a code the responder sent in its {@code ERR} frame.
 */
public final class PeerQueryException extends Exception {

    private final String code;
    private final String reason;
    private final boolean fromPeer;

    public PeerQueryException(String code, String reason) {
        this(code, reason, null);
    }

    public PeerQueryException(String code, String reason, Throwable cause) {
        this(code, reason, cause, false);
    }

    /** @param fromPeer whether the responder sent this code in its {@code ERR} frame, rather than the asker setting it */
    PeerQueryException(String code, String reason, Throwable cause, boolean fromPeer) {
        super(code + ": " + reason, cause);
        this.code = code;
        this.reason = reason;
        this.fromPeer = fromPeer;
    }

    public String code() {
        return code;
    }

    public String reason() {
        return reason;
    }

    /** Whether the responder sent {@link #code} in its {@code ERR} frame; false for a code the asking side set. */
    public boolean fromPeer() {
        return fromPeer;
    }
}
