package org.cqels.p2p.query;

import java.nio.charset.StandardCharsets;

/**
 * A whole peer-query answer: the responding PeerID (from the connection), the body format ({@code srj} or
 * {@code nt}), the body exactly as sent, and the {@code END} totals (rows; bytes, equal to the body's length).
 */
public record PeerQueryResult(String peerId, String kind, byte[] body, long rows, long bytes) {

    public String text() {
        return new String(body, StandardCharsets.UTF_8);
    }
}
