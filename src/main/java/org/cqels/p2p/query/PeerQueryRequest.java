package org.cqels.p2p.query;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

/**
 * The payload of a {@code Q} frame: the header line {@code QUERY 1 <lang> <deadlineMs> <maxBytes> <accept>}, a line
 * feed, then the query text. {@code accept} lists the body formats the asker reads, comma-separated ({@code srj} SPARQL
 * JSON results, {@code nt} N-Triples).
 */
public record PeerQueryRequest(String lang, long deadlineMs, long maxBytes, List<String> accept, String text) {

    static final int MAX_HEADER_BYTES = 256;
    public static final String SRJ = "srj";
    public static final String NT = "nt";

    public byte[] encode() {
        return ("QUERY 1 " + lang + " " + deadlineMs + " " + maxBytes + " " + String.join(",", accept) + "\n" + text)
                .getBytes(StandardCharsets.UTF_8);
    }

    /**
     * @throws PeerQueryException {@code invalid} for a malformed header or a text that is not UTF-8,
     *                            {@code unsupported} for another protocol version, {@code too-large} for a text over
     *                            {@code maxTextBytes}
     */
    static PeerQueryRequest decode(byte[] payload, int maxTextBytes) throws PeerQueryException {
        int lf = -1;
        for (int i = 0; i < Math.min(payload.length, MAX_HEADER_BYTES); i++) {
            if (payload[i] == '\n') {
                lf = i;
                break;
            }
        }
        if (lf < 0) {
            throw new PeerQueryException("invalid", "no request header line");
        }
        String[] h = new String(payload, 0, lf, StandardCharsets.US_ASCII).split(" ", -1);
        if (h.length != 6 || !"QUERY".equals(h[0])) {
            throw new PeerQueryException("invalid", "header is not QUERY <version> <lang> <deadlineMs> <maxBytes> <accept>");
        }
        if (!"1".equals(h[1])) {
            throw new PeerQueryException("unsupported", "version " + h[1]);
        }
        long deadline = number(h[3], "deadlineMs");
        long max = number(h[4], "maxBytes");
        if (payload.length - lf - 1 > maxTextBytes) {
            throw new PeerQueryException("too-large", "query text over " + maxTextBytes + " bytes");
        }
        String text;
        try {
            text = StandardCharsets.UTF_8.newDecoder().decode(java.nio.ByteBuffer.wrap(payload, lf + 1,
                    payload.length - lf - 1)).toString();
        } catch (java.nio.charset.CharacterCodingException e) {
            throw new PeerQueryException("invalid", "query text is not UTF-8");
        }
        return new PeerQueryRequest(h[2], deadline, max, Arrays.asList(h[5].split(",")), text);
    }

    private static long number(String s, String what) throws PeerQueryException {
        try {
            long v = Long.parseLong(s);
            if (v > 0) {
                return v;
            }
        } catch (NumberFormatException ignored) {
            // falls through to the refusal
        }
        throw new PeerQueryException("invalid", what + " is not a positive integer: " + s);
    }
}
