package org.cqels.examples.fleet;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.eclipse.rdf4j.query.QueryLanguage;
import org.eclipse.rdf4j.query.resultio.sparqljson.SPARQLResultsJSONWriter;
import org.eclipse.rdf4j.repository.RepositoryConnection;
import org.eclipse.rdf4j.repository.sail.SailRepository;
import org.eclipse.rdf4j.sail.memory.MemoryStore;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;

import static org.cqels.examples.fleet.DepotWorld.PREFIXES;

/**
 * A stand-in for any SPARQL 1.1 endpoint on the web: the energy supplier's tariff per depot, over HTTP on loopback.
 * It answers a form-encoded {@code POST} with SPARQL JSON results, which is what the engine's {@code SERVICE} sends
 * and accepts. It is not part of CQELS; a public endpoint or the CQELS4J SPARQL endpoint would do the same job.
 */
final class TariffEndpoint implements AutoCloseable {

    private final SailRepository tariffs = new SailRepository(new MemoryStore());
    private final HttpServer server;

    TariffEndpoint() throws IOException {
        try (RepositoryConnection c = tariffs.getConnection()) {
            c.prepareUpdate(PREFIXES + """
                    INSERT DATA {
                      <%s> fleet:pricePerKWh 0.31 .
                      <%s> fleet:pricePerKWh 0.27 .
                    }""".formatted(DepotWorld.depot("north"), DepotWorld.depot("south"))).execute();
        }
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/sparql", this::answer);
        server.start();
    }

    /** The origin to allow in the federation settings, such as {@code http://127.0.0.1:50123}. */
    String origin() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    String url() {
        return origin() + "/sparql";
    }

    private void answer(HttpExchange exchange) throws IOException {
        try (exchange) {
            String form = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            if (!"POST".equals(exchange.getRequestMethod()) || !form.startsWith("query=")) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            String query = URLDecoder.decode(form.substring("query=".length()), StandardCharsets.UTF_8);
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            try (RepositoryConnection c = tariffs.getConnection()) {
                c.prepareTupleQuery(QueryLanguage.SPARQL, query).evaluate(new SPARQLResultsJSONWriter(body));
            } catch (RuntimeException e) {
                exchange.sendResponseHeaders(400, -1);
                return;
            }
            exchange.getResponseHeaders().add("Content-Type", "application/sparql-results+json");
            exchange.sendResponseHeaders(200, body.size());
            exchange.getResponseBody().write(body.toByteArray());
        }
    }

    @Override
    public void close() {
        server.stop(0);
        tariffs.shutDown();
    }
}
