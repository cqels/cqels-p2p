package org.cqels.p2p.liveview.discovery;

import io.libp2p.core.PeerId;
import io.libp2p.core.multiformats.Multiaddr;
import org.cqels.p2p.relay.HubRelayTransport;
import org.cqels.stream.codec.RdfMessageCodec;
import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Literal;
import org.eclipse.rdf4j.model.Resource;
import org.eclipse.rdf4j.model.Statement;
import org.eclipse.rdf4j.model.Value;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.vocabulary.XSD;
import org.eclipse.rdf4j.rio.RDFParseException;

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * A live-view capability advert: what one peer exports, as ONE RDF Message (N-Quads,
 * {@link RdfMessageCodec}) in graph {@value #GRAPH}, predicates under {@value #NS}. Metadata only — an advert never
 * carries an observation. The peer node {@code urn:cqels:p2p:peer:<PeerID>} holds {@code advertSeq}
 * (xsd:long, per-peer monotonic), {@code lease} (xsd:dateTime expiry) and {@code addr} (its dialable multiaddrs);
 * each exported stream is a node {@code urn:cqels:p2p:peer:<PeerID>:cap:<i>} with {@code source}, {@code stream},
 * {@code gen}, {@code profile}, {@code op} (one or more of {@link Op}), {@code filter} (one or more of
 * {@link FilterKind}) and {@code retainedFrom} (the oldest revision a resume may name). Decoding is strict: any
 * other predicate, graph, cardinality or value is refused.
 *
 * <p>Why {@code addr} is in the advert: one relayed by gossip arrives from a mesh neighbour,
 * not necessarily from its signer, so the consumer needs the provider's own listen address to dial it.
 */
public record LvAdvert(String peer, long advertSeq, Instant lease, List<String> addrs,
                       List<Capability> capabilities) {

    public static final String GRAPH = "urn:cqels:p2p:advert";
    public static final String NS = "urn:cqels:p2p:lv:";
    static final String PEER_PREFIX = "urn:cqels:p2p:peer:";

    /** What a subscriber may ask of a stream. */
    public enum Op {
        SUBSCRIBE("Subscribe"), SNAPSHOT("Snapshot");

        final String wire;

        Op(String wire) {
            this.wire = wire;
        }
    }

    /** The filter kinds a stream serves; exporters support {@code ALL} only and advertise exactly that. */
    public enum FilterKind { ALL }

    public record Capability(String source, String stream, String gen, String profile, Set<Op> ops,
                             Set<FilterKind> filters, long retainedFrom) {
        public Capability {
            ops = Set.copyOf(ops);
            filters = Set.copyOf(filters);
        }
    }

    public LvAdvert {
        addrs = List.copyOf(addrs);
        capabilities = List.copyOf(capabilities);
    }

    /** A refused advert; {@link #reason} is the counter it is reported under. */
    public static final class AdvertException extends Exception {
        final String reason;

        AdvertException(String reason, String message) {
            super(reason + ": " + message);
            this.reason = reason;
        }

        public String reason() {
            return reason;
        }
    }

    private static final ValueFactory VF = SimpleValueFactory.getInstance();
    private static final IRI P_SOURCE = VF.createIRI(NS, "source");
    private static final IRI P_STREAM = VF.createIRI(NS, "stream");
    private static final IRI P_GEN = VF.createIRI(NS, "gen");
    private static final IRI P_PROFILE = VF.createIRI(NS, "profile");
    private static final IRI P_OP = VF.createIRI(NS, "op");
    private static final IRI P_FILTER = VF.createIRI(NS, "filter");
    private static final IRI P_RETAINED_FROM = VF.createIRI(NS, "retainedFrom");
    private static final IRI P_LEASE = VF.createIRI(NS, "lease");
    private static final IRI P_ADVERT_SEQ = VF.createIRI(NS, "advertSeq");
    private static final IRI P_ADDR = VF.createIRI(NS, "addr");
    private static final IRI G = VF.createIRI(GRAPH);
    /** Statements one advert may hold — far above what {@code maxAdvertBytes} admits, a parser backstop. */
    private static final int MAX_STATEMENTS = 4_096;

    /** The UTF-8 N-Quads RDF Message. */
    public byte[] encode() {
        IRI p = VF.createIRI(PEER_PREFIX + peer);
        List<Statement> st = new ArrayList<>();
        st.add(VF.createStatement(p, P_ADVERT_SEQ, VF.createLiteral(advertSeq), G));
        st.add(VF.createStatement(p, P_LEASE, VF.createLiteral(lease.toString(), XSD.DATETIME), G));
        for (String a : addrs) {
            st.add(VF.createStatement(p, P_ADDR, VF.createLiteral(a), G));
        }
        for (int i = 0; i < capabilities.size(); i++) {
            Capability c = capabilities.get(i);
            IRI n = VF.createIRI(PEER_PREFIX + peer + ":cap:" + i);
            st.add(VF.createStatement(n, P_SOURCE, VF.createIRI(c.source()), G));
            st.add(VF.createStatement(n, P_STREAM, VF.createIRI(c.stream()), G));
            st.add(VF.createStatement(n, P_GEN, VF.createLiteral(c.gen()), G));
            st.add(VF.createStatement(n, P_PROFILE, VF.createIRI(c.profile()), G));
            for (Op op : EnumSet.copyOf(c.ops())) {
                st.add(VF.createStatement(n, P_OP, VF.createLiteral(op.wire), G));
            }
            for (FilterKind f : EnumSet.copyOf(c.filters())) {
                st.add(VF.createStatement(n, P_FILTER, VF.createLiteral(f.name()), G));
            }
            st.add(VF.createStatement(n, P_RETAINED_FROM, VF.createLiteral(c.retainedFrom()), G));
        }
        return RdfMessageCodec.writeNQuads(List.of(st)).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * @param maxBytes the advert size cap, checked before anything is parsed
     * @throws AdvertException {@code oversized} past the cap, {@code malformed} for anything not an advert
     */
    public static LvAdvert decode(byte[] bytes, int maxBytes) throws AdvertException {
        if (bytes.length > maxBytes) {
            throw new AdvertException("oversized", bytes.length + " bytes");
        }
        String doc;
        try {
            doc = StandardCharsets.UTF_8.newDecoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new AdvertException("malformed", "not UTF-8");
        }
        List<List<Statement>> messages;
        try {
            messages = RdfMessageCodec.parseNQuads(doc, MAX_STATEMENTS, 1, MAX_STATEMENTS);
        } catch (RdfMessageCodec.LimitExceededException | RDFParseException e) {
            throw new AdvertException("malformed", "not one N-Quads RDF Message");
        }
        List<List<Statement>> nonEmpty = messages.stream().filter(m -> !m.isEmpty()).toList();
        if (nonEmpty.size() != 1) {
            throw new AdvertException("malformed", "not one non-empty RDF Message");
        }
        Map<Resource, Map<IRI, List<Value>>> nodes = new LinkedHashMap<>();
        for (Statement s : nonEmpty.get(0)) {
            if (!G.equals(s.getContext()) || !(s.getSubject() instanceof IRI)) {
                throw new AdvertException("malformed", "statement outside " + GRAPH + " or with a blank subject");
            }
            nodes.computeIfAbsent(s.getSubject(), k -> new LinkedHashMap<>())
                    .computeIfAbsent(s.getPredicate(), k -> new ArrayList<>()).add(s.getObject());
        }
        Resource peerNode = null;
        for (Map.Entry<Resource, Map<IRI, List<Value>>> n : nodes.entrySet()) {
            if (n.getValue().containsKey(P_ADVERT_SEQ)) {
                if (peerNode != null) {
                    throw new AdvertException("malformed", "two peer nodes");
                }
                peerNode = n.getKey();
            }
        }
        if (peerNode == null || !peerNode.stringValue().startsWith(PEER_PREFIX)) {
            throw new AdvertException("malformed", "no urn:cqels:p2p:peer: node with advertSeq");
        }
        String peer = peerNode.stringValue().substring(PEER_PREFIX.length());
        try {
            PeerId.fromBase58(peer);
        } catch (RuntimeException e) {
            throw new AdvertException("malformed", "not a PeerID: " + peer);
        }
        Map<IRI, List<Value>> pn = nodes.get(peerNode);
        only(pn, Set.of(P_ADVERT_SEQ, P_LEASE, P_ADDR));
        long seq = longValue(one(pn, P_ADVERT_SEQ));
        Instant lease = dateTime(one(pn, P_LEASE));
        List<String> addrs = new ArrayList<>();
        for (Value v : pn.getOrDefault(P_ADDR, List.of())) {
            addrs.add(addr(v, peer));
        }
        List<Capability> caps = new ArrayList<>();
        for (Map.Entry<Resource, Map<IRI, List<Value>>> n : nodes.entrySet()) {
            if (n.getKey().equals(peerNode)) {
                continue;
            }
            if (!n.getKey().stringValue().startsWith(peerNode.stringValue() + ":cap:")) {
                throw new AdvertException("malformed", "a node that is neither the peer nor its capability");
            }
            Map<IRI, List<Value>> c = n.getValue();
            only(c, Set.of(P_SOURCE, P_STREAM, P_GEN, P_PROFILE, P_OP, P_FILTER, P_RETAINED_FROM));
            Set<Op> ops = EnumSet.noneOf(Op.class);
            for (Value v : c.getOrDefault(P_OP, List.of())) {
                ops.add(op(v));
            }
            Set<FilterKind> filters = EnumSet.noneOf(FilterKind.class);
            for (Value v : c.getOrDefault(P_FILTER, List.of())) {
                filters.add(filter(v));
            }
            if (ops.isEmpty() || filters.isEmpty()) {
                throw new AdvertException("malformed", "a capability without op or filter");
            }
            caps.add(new Capability(iri(one(c, P_SOURCE)), iri(one(c, P_STREAM)), token(one(c, P_GEN)),
                    iri(one(c, P_PROFILE)), ops, filters, longValue(one(c, P_RETAINED_FROM))));
        }
        return new LvAdvert(peer, seq, lease, addrs, caps);
    }

    private static void only(Map<IRI, List<Value>> node, Set<IRI> allowed) throws AdvertException {
        for (IRI p : node.keySet()) {
            if (!allowed.contains(p)) {
                throw new AdvertException("malformed", "unexpected predicate " + p);
            }
        }
    }

    private static Value one(Map<IRI, List<Value>> node, IRI p) throws AdvertException {
        List<Value> v = node.get(p);
        if (v == null || v.size() != 1) {
            throw new AdvertException("malformed", "needs exactly one " + p.getLocalName());
        }
        return v.get(0);
    }

    private static long longValue(Value v) throws AdvertException {
        if (v instanceof Literal l && XSD.LONG.equals(l.getDatatype())) {
            try {
                return Long.parseLong(l.getLabel());
            } catch (NumberFormatException e) {
                // fall through
            }
        }
        throw new AdvertException("malformed", "not an xsd:long: " + v);
    }

    private static Instant dateTime(Value v) throws AdvertException {
        if (v instanceof Literal l && XSD.DATETIME.equals(l.getDatatype())) {
            try {
                Instant t = OffsetDateTime.parse(l.getLabel()).toInstant();   // a dateTime without offset is refused
                t.toEpochMilli();   // the lease is compared in epoch ms: a year beyond that range is malformed here
                return t;
            } catch (DateTimeParseException | ArithmeticException e) {
                // fall through
            }
        }
        throw new AdvertException("malformed", "not an xsd:dateTime with offset: " + v);
    }

    private static String iri(Value v) throws AdvertException {
        if (v instanceof IRI i) {
            return i.stringValue();
        }
        throw new AdvertException("malformed", "not an IRI: " + v);
    }

    /** A plain literal usable as a frame-header token (the generation goes into SUBSCRIBE's resumeGen). */
    private static String token(Value v) throws AdvertException {
        if (v instanceof Literal l && XSD.STRING.equals(l.getDatatype()) && l.getLabel().matches("[!-~&&[^=]]{1,128}")) {
            return l.getLabel();
        }
        throw new AdvertException("malformed", "not a token literal: " + v);
    }

    private static String addr(Value v, String peer) throws AdvertException {
        if (v instanceof Literal l && XSD.STRING.equals(l.getDatatype())) {
            try {
                Multiaddr a = Multiaddr.fromString(l.getLabel());
                PeerId last = HubRelayTransport.peerOf(a);   // a relay address names the hub first
                if (last != null && last.toBase58().equals(peer)) {
                    return l.getLabel();
                }
            } catch (RuntimeException e) {
                // fall through
            }
        }
        throw new AdvertException("malformed", "addr is not a multiaddr ending in /p2p/" + peer + ": " + v);
    }

    private static Op op(Value v) throws AdvertException {
        for (Op op : Op.values()) {
            if (v instanceof Literal l && XSD.STRING.equals(l.getDatatype()) && op.wire.equals(l.getLabel())) {
                return op;
            }
        }
        throw new AdvertException("malformed", "unknown op " + v);
    }

    private static FilterKind filter(Value v) throws AdvertException {
        for (FilterKind f : FilterKind.values()) {
            if (v instanceof Literal l && XSD.STRING.equals(l.getDatatype()) && f.name().equals(l.getLabel())) {
                return f;
            }
        }
        throw new AdvertException("malformed", "unknown filter kind " + v);
    }
}
