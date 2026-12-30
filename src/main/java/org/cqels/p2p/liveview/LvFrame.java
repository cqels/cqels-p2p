package org.cqels.p2p.liveview;

import io.netty.buffer.ByteBuf;
import org.cqels.stream.codec.RdfMessageCodec;
import org.eclipse.rdf4j.model.BNode;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Triple;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.rio.RDFParseException;
import org.eclipse.rdf4j.rio.helpers.RDFStarUtil;

import java.net.URLEncoder;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * One {@code /cqels/lv/1.0} frame: a 4-byte big-endian length prefix, an ASCII header line
 * {@code TYPE k=v … LF} of at most {@link #MAX_HEADER_BYTES} bytes, then — for SNAP/INS/REP only — one
 * RDF Message (N-Quads, {@link RdfMessageCodec}) as UTF-8. Header tokens are printable ASCII without
 * spaces; metadata never enters the RDF body, and the body never carries control metadata.
 *
 * <p><b>Blank nodes never cross the wire.</b> {@code RdfMessageCodec} parses with a default
 * {@code ParserConfig}, which relabels blank nodes per parse, so labels cannot identify terms
 * across a replay. The provider therefore skolemises each record once, at the revision that writes it
 * ({@link #skolemise}), in a namespace derived from the source; the decoder refuses any blank node, and the
 * subscriber any skolem IRI outside that source's namespace ({@link #checkSkolems}).
 */
final class LvFrame {

    /** The header cap is a protocol constant, not a configurable limit. */
    static final int MAX_HEADER_BYTES = 1024;

    /**
     * Frame types. SNAP-END carries {@code count} (SNAP frames sent), {@code snapshotUpperRev} and {@code tmax},
     * the provider's event-time high-watermark (max t over every insert, replace, withdrawal and explicit
     * frontier) at that revision; FRONTIER's {@code t} is never below it either. REJECT's {@code reason} is one
     * of {@code unknown-stream}, {@code unsupported-filter}, {@code unauthorised} (a policy verdict: the consumer
     * stops, REVOKED), {@code limit} and {@code unavailable} (retry with backoff), or {@code history-unavailable}
     * (resync now); any other reason stops the consumer.
     */
    enum Type {
        SUBSCRIBE, ACCEPT, REJECT, SNAP, SNAP_END, INS, REP, WDR, FRONTIER, GAP, ACK, CLOSE;

        String wire() {
            return this == SNAP_END ? "SNAP-END" : name();
        }

        boolean hasBody() {
            return this == SNAP || this == INS || this == REP;
        }

        /** Frames that consume one unit of ACK credit. */
        boolean isRecord() {
            return hasBody() || this == WDR;
        }

        static Type fromWire(String s) {
            for (Type t : values()) {
                if (t.wire().equals(s)) {
                    return t;
                }
            }
            return null;
        }
    }

    final Type type;
    final Map<String, String> fields;
    final List<Statement> body;

    private LvFrame(Type type, Map<String, String> fields, List<Statement> body) {
        this.type = type;
        this.fields = Collections.unmodifiableMap(fields);
        this.body = body;
    }

    /** A bodiless frame from alternating key/value pairs. */
    static LvFrame of(Type type, Object... kv) {
        return withBody(type, List.of(), kv);
    }

    static LvFrame withBody(Type type, List<Statement> body, Object... kv) {
        Map<String, String> fields = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            fields.put((String) kv[i], String.valueOf(kv[i + 1]));
        }
        return new LvFrame(type, fields, List.copyOf(body));
    }

    String get(String key) throws LvProtocolException {
        String v = fields.get(key);
        if (v == null) {
            throw new LvProtocolException("malformed", type.wire() + " lacks " + key);
        }
        return v;
    }

    long getLong(String key) throws LvProtocolException {
        try {
            return Long.parseLong(get(key));
        } catch (NumberFormatException e) {
            throw new LvProtocolException("malformed", type.wire() + " " + key + " is not an integer");
        }
    }

    /** The frame including its 4-byte length prefix. */
    byte[] encode() {
        StringBuilder header = new StringBuilder(type.wire());
        for (Map.Entry<String, String> f : fields.entrySet()) {
            requireToken(f.getKey(), true);
            requireToken(f.getValue(), false);
            header.append(' ').append(f.getKey()).append('=').append(f.getValue());
        }
        header.append('\n');
        byte[] h = header.toString().getBytes(StandardCharsets.US_ASCII);
        if (h.length > MAX_HEADER_BYTES) {
            throw new IllegalArgumentException("frame header exceeds " + MAX_HEADER_BYTES + " bytes");
        }
        if (type.hasBody() == body.isEmpty()) {
            throw new IllegalArgumentException(type.wire() + (body.isEmpty() ? " needs" : " takes no") + " body");
        }
        if (usesTripleTerm(body)) {
            throw new IllegalArgumentException("a body may not hold a triple term");
        }
        byte[] b = body.isEmpty() ? new byte[0]
                : RdfMessageCodec.writeNQuads(List.of(body)).getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(4 + h.length + b.length).putInt(h.length + b.length).put(h).put(b).array();
    }

    /**
     * Refuse a source whose IRIs cannot travel in a frame header: both must be printable-ASCII tokens, and the
     * widest SUBSCRIBE (with resume fields) and ACCEPT naming them must fit {@link #MAX_HEADER_BYTES}.
     *
     * @throws IllegalArgumentException naming the source when it cannot be framed
     */
    static void requireFramable(LiveView.SourceRef src) {
        String gen = "g" + "0".repeat(16);    // the exporter's generation: "g" + 8 random bytes in hex
        String scope = "0".repeat(16);        // the scope hash: 8 bytes of SHA-256 in hex
        long wide = Long.MIN_VALUE;           // the widest decimal long
        try {
            of(Type.SUBSCRIBE, "source", src.source(), "stream", src.stream(), "filter", "ALL", "maxRecords", wide,
                    "maxBytes", wide, "credit", wide, "resumeGen", gen, "resumeRev", wide, "resumeScope", scope)
                    .encode();
            of(Type.ACCEPT, "source", src.source(), "gen", gen, "mode", "snapshot", "snapshotUpperRev", wide,
                    "retainedFrom", wide, "scopeHash", scope, "credit", wide).encode();
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("live-view source " + src.source() + " " + src.stream()
                    + " cannot be framed (header tokens are printable ASCII, headers at most " + MAX_HEADER_BYTES
                    + " bytes): " + e.getMessage(), e);
        }
    }

    /** Body bytes of {@code statements} as they would be framed (for size checks before sending). */
    static int bodyBytes(List<Statement> statements) {
        return RdfMessageCodec.writeNQuads(List.of(statements)).getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * Take the next complete frame (length prefix stripped) off {@code cumulation}, or {@code null} if it does
     * not hold one yet. The sessions accumulate stream bytes here instead of using Netty's
     * {@code LengthFieldBasedFrameDecoder}: it lives in netty-codec, which jvm-libp2p
     * 1.3.5 puts on the RUNTIME scope only, and this module adds no compile dependency. Same 4-byte big-endian prefix,
     * same bound: a prefix above {@link #maxFrameLength} is refused before any of the frame is buffered.
     *
     * @throws LvProtocolException {@code oversized} for a prefix above the bound, {@code malformed} for zero
     */
    static byte[] nextFrame(ByteBuf cumulation, LiveViewLimits limits) throws LvProtocolException {
        if (cumulation.readableBytes() < 4) {
            return null;
        }
        long length = cumulation.getUnsignedInt(cumulation.readerIndex());
        if (length > maxFrameLength(limits)) {
            throw new LvProtocolException("oversized", "frame of " + length + " bytes");
        }
        if (length == 0) {
            throw new LvProtocolException("malformed", "empty frame");
        }
        if (cumulation.readableBytes() < 4 + length) {
            return null;
        }
        cumulation.skipBytes(4);
        byte[] frame = new byte[(int) length];
        cumulation.readBytes(frame);
        cumulation.discardSomeReadBytes();
        return frame;
    }

    /** Largest frame (after the length prefix) the decoder admits. */
    static int maxFrameLength(LiveViewLimits limits) {
        return MAX_HEADER_BYTES + limits.maxBodyBytes();
    }

    /**
     * Decode one frame whose length prefix has already been stripped.
     *
     * @throws LvProtocolException with reason {@code oversized} or {@code malformed}
     */
    static LvFrame decode(byte[] frame, LiveViewLimits limits) throws LvProtocolException {
        int lf = -1;
        for (int i = 0; i < Math.min(frame.length, MAX_HEADER_BYTES); i++) {
            if (frame[i] == '\n') {
                lf = i;
                break;
            }
        }
        if (lf < 0) {
            throw frame.length >= MAX_HEADER_BYTES
                    ? new LvProtocolException("oversized", "header exceeds " + MAX_HEADER_BYTES + " bytes")
                    : new LvProtocolException("malformed", "header lacks LF");
        }
        for (int i = 0; i < lf; i++) {
            if (frame[i] < 0x20 || frame[i] > 0x7E) {
                throw new LvProtocolException("malformed", "header is not printable ASCII");
            }
        }
        String[] tokens = new String(frame, 0, lf, StandardCharsets.US_ASCII).split(" ", -1);
        Type type = Type.fromWire(tokens[0]);
        if (type == null) {
            throw new LvProtocolException("malformed", "unknown frame type");
        }
        Map<String, String> fields = new LinkedHashMap<>();
        for (int i = 1; i < tokens.length; i++) {
            int eq = tokens[i].indexOf('=');
            if (eq <= 0 || eq == tokens[i].length() - 1 || fields.put(tokens[i].substring(0, eq),
                    tokens[i].substring(eq + 1)) != null) {
                throw new LvProtocolException("malformed", "bad header field");
            }
        }
        int bodyLen = frame.length - lf - 1;
        if (type.hasBody() != (bodyLen > 0)) {
            throw new LvProtocolException("malformed", type.wire() + (bodyLen > 0 ? " takes no" : " needs") + " body");
        }
        if (bodyLen > limits.maxBodyBytes()) {
            throw new LvProtocolException("oversized", "body exceeds " + limits.maxBodyBytes() + " bytes");
        }
        List<Statement> body = bodyLen == 0 ? List.of() : parseBody(frame, lf + 1, bodyLen, limits);
        return new LvFrame(type, fields, body);
    }

    private static List<Statement> parseBody(byte[] frame, int off, int len, LiveViewLimits limits)
            throws LvProtocolException {
        String doc;
        try {
            doc = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(frame, off, len)).toString();
        } catch (CharacterCodingException e) {
            throw new LvProtocolException("malformed", "body is not UTF-8");
        }
        List<List<Statement>> messages;
        try {
            messages = RdfMessageCodec.parseNQuads(doc, limits.maxStatements(), 1, limits.maxStatements());
        } catch (RdfMessageCodec.LimitExceededException e) {
            if (e.limit() == RdfMessageCodec.Limit.MESSAGES) {
                throw new LvProtocolException("malformed", "body must be exactly one non-empty RDF Message");
            }
            throw new LvProtocolException("oversized", "body exceeds " + limits.maxStatements() + " statements");
        } catch (RDFParseException e) {
            throw new LvProtocolException("malformed", "body is not N-Quads");
        }
        List<List<Statement>> nonEmpty = messages.stream().filter(m -> !m.isEmpty()).toList();
        if (nonEmpty.size() != 1) {
            throw new LvProtocolException("malformed", "body must be exactly one non-empty RDF Message");
        }
        for (Statement st : nonEmpty.get(0)) {
            if (st.getSubject() instanceof BNode || st.getObject() instanceof BNode
                    || st.getContext() instanceof BNode) {
                throw new LvProtocolException("malformed", "blank node on the wire (the provider skolemises)");
            }
            if (isReservedContext(st.getContext())) {
                throw new LvProtocolException("malformed", "body uses a reserved cqels:// graph");
            }
        }
        if (usesTripleTerm(nonEmpty.get(0))) {
            throw new LvProtocolException("malformed", "body holds a triple term");
        }
        return nonEmpty.get(0);
    }

    /** The graph-name prefix reserved for the engine's own graphs; a live-view body never carries one. */
    static final String RESERVED_CONTEXT_PREFIX = "cqels://";

    /**
     * Whether {@code ctx} is a reserved {@code cqels://} graph name. The one predicate behind both the decoder
     * (which rejects such a body) and the exporter (which must refuse to retain one), so they cannot drift.
     */
    static boolean isReservedContext(Resource ctx) {
        return ctx != null && ctx.stringValue().startsWith(RESERVED_CONTEXT_PREFIX);
    }

    /** Whether any statement of {@code statements} is in a reserved context (see {@link #isReservedContext}). */
    static boolean usesReservedContext(Collection<Statement> statements) {
        for (Statement st : statements) {
            if (isReservedContext(st.getContext())) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether any statement of {@code statements} holds a triple term. No live-view body does: the checks on
     * blank nodes and skolem IRIs read a statement's own terms, so a term nested in a triple would pass them.
     */
    static boolean usesTripleTerm(Collection<Statement> statements) {
        for (Statement st : statements) {
            if (isTriple(st.getSubject()) || isTriple(st.getObject()) || st.getContext() instanceof Triple) {
                return true;
            }
        }
        return false;
    }

    /** Whether a literal of {@code statements} has a base direction, which the receiver refuses to read. */
    static boolean usesBaseDirection(Collection<Statement> statements) {
        return statements.stream().anyMatch(st -> st.getObject() instanceof Literal literal
                && literal.getLanguage().filter(tag -> tag.contains("--")).isPresent());
    }

    /** A triple, or the IRI RDF4J reads as one ({@code urn:rdf4j:triple:…}): the receiver would read a triple. */
    private static boolean isTriple(Value v) {
        return v instanceof Triple || RDFStarUtil.isEncodedTriple(v);
    }

    /** The IRI namespace the provider mints skolem IRIs in; it is not accepted in an exporter's input. */
    static final String SKOLEM_PREFIX = "urn:cqels:p2p:bnode:";

    /**
     * The per-source part of the skolem namespace: the first 16 bytes of SHA-256 over
     * {@code source + "\n" + stream}, in hex. The consumer recomputes it from the source it subscribed to, so a
     * provider cannot mint another source's skolem IRIs by choosing its gen, rev and labels.
     */
    static String skolemNamespace(LiveView.SourceRef src) {
        try {
            byte[] d = MessageDigest.getInstance("SHA-256")
                    .digest((src.source() + "\n" + src.stream()).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(d, 0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Replace every blank node {@code _:l} by {@code urn:cqels:p2p:bnode:<ns>:<gen>:<rev>:<l>}, {@code ns} being
     * {@link #skolemNamespace} of the source: a replayed revision yields identical terms, a replacing revision
     * never aliases its predecessor's nodes, and two sources never alias each other's. A role scope passes
     * {@code <gen>-<scopeHash>} as {@code gen}, because its revisions restart at 1 in every new scope, so its
     * terms read {@code urn:cqels:p2p:bnode:<ns>:<gen>-<scopeHash>:<rev>:<l>}.
     */
    static List<Statement> skolemise(String ns, String gen, long rev, Collection<Statement> statements) {
        String base = SKOLEM_PREFIX + ns + ":" + gen + ":" + rev + ":";
        List<Statement> out = new ArrayList<>(statements.size());
        for (Statement st : statements) {
            out.add(VF.createStatement((Resource) skolem(base, st.getSubject()), st.getPredicate(),
                    skolem(base, st.getObject()),
                    st.getContext() == null ? null : (Resource) skolem(base, st.getContext())));
        }
        return out;
    }

    private static final ValueFactory VF = SimpleValueFactory.getInstance();

    private static Value skolem(String base, Value v) {
        return v instanceof BNode b ? VF.createIRI(base + URLEncoder.encode(b.getID(), StandardCharsets.UTF_8)) : v;
    }

    /** Whether any term of {@code statements} is an IRI in {@link #SKOLEM_PREFIX}. */
    static boolean usesSkolemNamespace(Collection<Statement> statements) {
        for (Statement st : statements) {
            if (inSkolemNamespace(st.getSubject()) || inSkolemNamespace(st.getPredicate())
                    || inSkolemNamespace(st.getObject()) || inSkolemNamespace(st.getContext())) {
                return true;
            }
        }
        return false;
    }

    private static boolean inSkolemNamespace(Value v) {
        return v instanceof IRI && v.stringValue().startsWith(SKOLEM_PREFIX);
    }

    /**
     * Consumer side: every skolem IRI in a record frame's body must be one its provider minted for this source,
     * generation and revision ({@code <ns>:<gen>:<rev>:}, {@code ns} recomputed from the subscribed source), or
     * for the scope it was accepted into ({@code <ns>:<gen>-<scopeHash>:<rev>:}, a role scope's form).
     *
     * @throws LvProtocolException {@code malformed} for a skolem IRI outside that namespace
     */
    static void checkSkolems(List<Statement> body, String ns, String gen, String scopeHash, long rev)
            throws LvProtocolException {
        String own = SKOLEM_PREFIX + ns + ":" + gen + ":" + rev + ":";
        String scoped = SKOLEM_PREFIX + ns + ":" + gen + "-" + scopeHash + ":" + rev + ":";
        for (Statement st : body) {
            for (Value v : new Value[] {st.getSubject(), st.getPredicate(), st.getObject(), st.getContext()}) {
                if (inSkolemNamespace(v) && !v.stringValue().startsWith(own) && !v.stringValue().startsWith(scoped)) {
                    throw new LvProtocolException("malformed", "skolem IRI outside this source's namespace: " + v);
                }
            }
        }
    }

    private static void requireToken(String s, boolean key) {
        if (s.isEmpty()) {
            throw new IllegalArgumentException("empty frame header token");
        }
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c <= 0x20 || c > 0x7E || (key && c == '=')) {
                throw new IllegalArgumentException("frame header token is not printable ASCII: " + s);
            }
        }
    }

    @Override
    public String toString() {
        return type.wire() + fields + (body.isEmpty() ? "" : " +" + body.size() + " statements");
    }

    /** A frame the peer sent that violates the protocol or its limits; {@link #reason} is the CLOSE reason. */
    static final class LvProtocolException extends Exception {
        final String reason;

        LvProtocolException(String reason, String message) {
            super(reason + ": " + message);
            this.reason = reason;
        }
    }
}
