package io.kestra.plugin.databricks;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;

import com.sun.net.httpserver.HttpServer;

/**
 * In-process HTTP forward proxy for {@code http://} targets. Answers 407 until the request carries the
 * expected Basic {@code Proxy-Authorization}, then returns a canned JSON body, so a test only passes when the
 * client really goes through the proxy and authenticates.
 */
public class AuthProxyServer implements AutoCloseable {
    public record Seen(String uri, String proxyAuthorization) {
    }

    public static final String USERNAME = "proxy-user";
    public static final String PASSWORD = "proxy-secret";

    private final HttpServer server;
    private final String expected;
    private final List<Seen> requests = new CopyOnWriteArrayList<>();

    public AuthProxyServer(Function<URI, String> responder) throws IOException {
        expected = "Basic " + Base64.getEncoder().encodeToString((USERNAME + ":" + PASSWORD).getBytes(StandardCharsets.UTF_8));
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange ->
        {
            exchange.getRequestBody().readAllBytes();
            var auth = exchange.getRequestHeaders().getFirst("Proxy-Authorization");
            requests.add(new Seen(exchange.getRequestURI().toString(), auth));

            byte[] body;
            int status;
            if (expected.equals(auth)) {
                status = 200;
                body = responder.apply(exchange.getRequestURI()).getBytes(StandardCharsets.UTF_8);
                exchange.getResponseHeaders().add("Content-Type", "application/json");
            } else {
                status = 407;
                body = new byte[0];
                exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"test\"");
            }
            exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
            if (body.length > 0) {
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    /** Requests that carried the right credentials and were let through. */
    public List<Seen> authenticated() {
        return requests.stream().filter(r -> expected.equals(r.proxyAuthorization())).toList();
    }

    public List<Seen> all() {
        return requests;
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
