package keylens.api;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import keylens.analytics.Analytics;
import keylens.analytics.PassThroughReason;
import keylens.analytics.Report;
import keylens.analytics.Snapshot;

/**
 * The proxy's numbers over HTTP, served by the JDK's built-in server on its own thread:
 *
 * <pre>
 * GET /              the tables the proxy prints when it stops, as plain text
 * GET /api/patterns  per key pattern: requests, reads, hits, misses, hit rate, bytes, latency
 * GET /api/commands  per command: replies, errors, latency
 * GET /api/overview  connections, requests counted and dropped, connections no longer timed
 * </pre>
 *
 * <p>Counters only ever grow, from the moment the proxy started, so a client that wants a rate
 * or a recent hit rate takes two readings and subtracts, the way Prometheus does.
 *
 * <p>When it listens on a loopback address, it only answers requests addressed to localhost, so
 * a web page open in a browser on the same machine can't read it through DNS rebinding.
 */
public final class StatsApi implements Closeable {

    private static final String JSON = "application/json; charset=utf-8";
    private static final String TEXT = "text/plain; charset=utf-8";

    private final HttpServer server;
    private final Analytics analytics;
    private final boolean loopbackOnly;

    public StatsApi(InetSocketAddress address, Analytics analytics) throws IOException {
        this.analytics = analytics;
        this.loopbackOnly = address.getAddress() != null && address.getAddress().isLoopbackAddress();
        this.server = HttpServer.create(address, 0);
        server.createContext("/", this::handle);
        server.start();
    }

    /** The port actually bound, which matters when it was started on port 0. */
    public int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(0);
    }

    private void handle(HttpExchange exchange) throws IOException {
        try {
            String method = exchange.getRequestMethod();
            if (!method.equals("GET") && !method.equals("HEAD")) {
                send(exchange, 405, JSON, error("only GET is supported"));
            } else if (loopbackOnly && !addressedToLocalhost(exchange.getRequestHeaders().getFirst("Host"))) {
                send(exchange, 403, JSON, error("this API only answers requests to localhost"));
            } else {
                switch (exchange.getRequestURI().getPath()) {
                    case "/" -> send(exchange, 200, TEXT, text(analytics.snapshot()));
                    case "/api/patterns" -> send(exchange, 200, JSON, patterns(analytics.snapshot()));
                    case "/api/commands" -> send(exchange, 200, JSON, commands(analytics.snapshot()));
                    case "/api/overview" -> send(exchange, 200, JSON, overview(analytics.snapshot()));
                    default -> send(exchange, 404, JSON, error("not found: try /api/patterns, /api/commands or /api/overview"));
                }
            }
        } finally {
            exchange.close();
        }
    }

    static String text(Snapshot snapshot) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Report.print(snapshot, new PrintStream(bytes, true, StandardCharsets.UTF_8));
        return bytes.toString(StandardCharsets.UTF_8);
    }

    static String patterns(Snapshot snapshot) {
        JsonWriter json = header(snapshot);
        json.name("patternLimit").value(snapshot.patternLimit());
        json.name("patterns").beginArray();
        for (Snapshot.PatternRow row : snapshot.patterns()) {
            json.beginObject()
                    .name("pattern").value(row.pattern())
                    .name("requests").value(row.requests())
                    .name("reads").value(row.reads())
                    .name("hits").value(row.hits())
                    .name("misses").value(row.misses())
                    .name("hitRate").value(row.hitRate(), 4)
                    .name("errors").value(row.errors())
                    .name("requestBytes").value(row.requestBytes())
                    .name("replyBytes").value(row.replyBytes())
                    .name("latencyMs").beginObject()
                    .name("p50").value(row.p50Nanos() / 1e6, 3)
                    .name("p99").value(row.p99Nanos() / 1e6, 3)
                    .name("max").value(row.maxNanos() / 1e6, 3)
                    .endObject()
                    .endObject();
        }
        return json.endArray().endObject().toString();
    }

    static String commands(Snapshot snapshot) {
        JsonWriter json = header(snapshot);
        json.name("commands").beginArray();
        for (Snapshot.CommandRow row : snapshot.commands()) {
            json.beginObject()
                    .name("command").value(row.name())
                    .name("replies").value(row.replies())
                    .name("errors").value(row.errors())
                    .name("latencyMs").beginObject()
                    .name("p50").value(row.p50Nanos() / 1e6, 3)
                    .name("p90").value(row.p90Nanos() / 1e6, 3)
                    .name("p99").value(row.p99Nanos() / 1e6, 3)
                    .name("p999").value(row.p999Nanos() / 1e6, 3)
                    .name("max").value(row.maxNanos() / 1e6, 3)
                    .endObject()
                    .endObject();
        }
        return json.endArray().endObject().toString();
    }

    static String overview(Snapshot snapshot) {
        JsonWriter json = header(snapshot);
        json.name("replies").value(snapshot.replies());
        json.name("connections").beginObject()
                .name("opened").value(snapshot.connectionsOpened())
                .name("open").value(snapshot.connectionsOpen())
                .endObject();
        json.name("pushes").value(snapshot.pushes());
        json.name("records").beginObject()
                .name("counted").value(snapshot.recordsProcessed())
                .name("dropped").value(snapshot.recordsDropped())
                .name("ringCapacity").value(snapshot.ringCapacity())
                .endObject();
        json.name("patterns").beginObject()
                .name("tracked").value(snapshot.patternsTracked())
                .name("limit").value(snapshot.patternLimit())
                .endObject();
        json.name("passThrough").beginObject();
        for (Map.Entry<PassThroughReason, Long> entry : snapshot.passThroughByReason().entrySet()) {
            json.name(entry.getKey().name()).value(entry.getValue());
        }
        return json.endObject().endObject().toString();
    }

    private static JsonWriter header(Snapshot snapshot) {
        return new JsonWriter().beginObject()
                .name("since").value(snapshot.since().toString())
                .name("uptimeSeconds").value(snapshot.uptime().toMillis() / 1000.0, 1);
    }

    private static String error(String message) {
        return new JsonWriter().beginObject().name("error").value(message).endObject().toString();
    }

    // The Host header names localhost, 127.x.x.x or ::1, with or without a port.
    static boolean addressedToLocalhost(String host) {
        if (host == null) return false;
        String name;
        if (host.startsWith("[")) {
            int close = host.indexOf(']');
            name = close < 0 ? host : host.substring(1, close);
        } else {
            int colon = host.indexOf(':');
            name = colon < 0 ? host : host.substring(0, colon);
        }
        name = name.toLowerCase(Locale.ROOT);
        return name.equals("localhost") || name.equals("::1") || name.matches("127(\\.\\d{1,3}){3}");
    }

    private static void send(HttpExchange exchange, int status, String type, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        if (exchange.getRequestMethod().equals("HEAD")) {
            exchange.sendResponseHeaders(status, -1);
            return;
        }
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
