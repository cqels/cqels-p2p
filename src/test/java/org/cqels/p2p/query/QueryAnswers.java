package org.cqels.p2p.query;

import org.eclipse.rdf4j.model.IRI;
import org.eclipse.rdf4j.model.Model;
import org.eclipse.rdf4j.model.ValueFactory;
import org.eclipse.rdf4j.model.impl.SimpleValueFactory;
import org.eclipse.rdf4j.model.util.Models;
import org.eclipse.rdf4j.query.BooleanQuery;
import org.eclipse.rdf4j.query.GraphQuery;
import org.eclipse.rdf4j.query.Query;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.QueryResults;
import org.eclipse.rdf4j.query.TupleQuery;
import org.eclipse.rdf4j.query.TupleQueryResult;
import org.eclipse.rdf4j.query.impl.SimpleDataset;
import org.eclipse.rdf4j.query.impl.TupleQueryResultBuilder;
import org.eclipse.rdf4j.query.resultio.sparqljson.SPARQLBooleanJSONParser;
import org.eclipse.rdf4j.query.resultio.sparqljson.SPARQLResultsJSONParser;
import org.eclipse.rdf4j.repository.Repository;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.rio.RDFFormat;
import org.eclipse.rdf4j.rio.Rio;

import java.io.ByteArrayInputStream;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Expected answers for peer-query tests: a direct evaluation over the listed graphs, and a peer body parsed back. */
public final class QueryAnswers {

    public static final ValueFactory VF = SimpleValueFactory.getInstance();
    public static final IRI A = VF.createIRI("urn:g:A");

    /** About a billion rows, streamed through a filter no row passes: slow, in constant memory. */
    public static final String SLOW = "SELECT * { ?a <urn:slow> ?b . ?c <urn:slow> ?d . ?e <urn:slow> ?f "
            + "FILTER(STRLEN(CONCAT(STR(?b), STR(?d), STR(?f))) < 0) }";

    private QueryAnswers() {
    }

    /** The data {@link #SLOW} runs over, in graph A. */
    public static void loadSlow(Repository repo) {
        try (RepositoryConnection c = repo.getConnection()) {
            c.begin();
            for (int i = 0; i < 1000; i++) {
                c.add(VF.createIRI("urn:slow:" + i), VF.createIRI("urn:slow"), VF.createLiteral(i), A);
            }
            c.commit();
        }
    }

    /** A direct evaluation with {@code graphs} as both the default and the named graphs. */
    public static Object direct(Repository repo, String text, List<IRI> graphs) {
        try (RepositoryConnection c = repo.getConnection()) {
            Query q = c.prepareQuery(QueryLanguage.SPARQL, text);
            SimpleDataset ds = new SimpleDataset();
            for (IRI g : graphs) {
                ds.addDefaultGraph(g);
                ds.addNamedGraph(g);
            }
            q.setDataset(ds);
            if (q instanceof TupleQuery t) {
                TupleQueryResultBuilder b = new TupleQueryResultBuilder();
                t.evaluate(b);
                return b.getQueryResult();
            }
            if (q instanceof BooleanQuery b) {
                return b.evaluate();
            }
            return QueryResults.asModel(((GraphQuery) q).evaluate());
        }
    }

    /** The {@code END} row count of a direct evaluation: solutions, statements, or 1 for ASK. */
    public static long rows(Repository repo, String text, List<IRI> graphs) {
        Object d = direct(repo, text, graphs);
        if (d instanceof TupleQueryResult t) {
            return QueryResults.asList(t).size();
        }
        return d instanceof Model m ? m.size() : 1;
    }

    /** Parses a peer body back: SPARQL JSON results for {@code srj} (boolean for ASK), N-Triples for {@code nt}. */
    public static Object parse(String kind, byte[] body, boolean ask) throws Exception {
        if ("nt".equals(kind)) {
            return Rio.parse(new ByteArrayInputStream(body), "", RDFFormat.NTRIPLES);
        }
        if (ask) {
            return new SPARQLBooleanJSONParser().parse(new ByteArrayInputStream(body));
        }
        SPARQLResultsJSONParser p = new SPARQLResultsJSONParser();
        TupleQueryResultBuilder b = new TupleQueryResultBuilder();
        p.setQueryResultHandler(b);
        p.parseQueryResult(new ByteArrayInputStream(body));
        return b.getQueryResult();
    }

    /** Multiset equality with blank-node mapping for SELECT, isomorphism for graphs, equality for ASK. */
    public static void assertSameAnswer(Object expected, Object actual, String what) {
        if (expected instanceof TupleQueryResult e) {
            assertTrue(QueryResults.equals(e, (TupleQueryResult) actual), what);
        } else if (expected instanceof Model e) {
            assertTrue(Models.isomorphic(e, (Model) actual), what + ": " + e + " vs " + actual);
        } else {
            assertEquals(expected, actual, what);
        }
    }
}
