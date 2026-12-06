package keylens.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import keylens.proxy.ProxyServer;
import keylens.server.EventLoopServer;
import keylens.testing.Background;
import keylens.testing.RawClient;
import keylens.toy.ToyRedis;

/** The API in front of a real proxy and phase 1's toy server, read over plain HTTP. */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class StatsApiTest {

    private final List<AutoCloseable> closeLater = new ArrayList<>();
    private final List<Thread> loops = new ArrayList<>();
    private ProxyServer proxy;
    private StatsApi api;

    @BeforeEach
    void start() throws IOException {
        EventLoopServer toy = new EventLoopServer(new InetSocketAddress("127.0.0.1", 0), new ToyRedis(System::currentTimeMillis));
        closeLater.add(toy);
        loops.add(Background.start("toy-server", toy::run));
        proxy = new ProxyServer(new InetSocketAddress("127.0.0.1", 0), new InetSocketAddress("127.0.0.1", toy.port()),
                new PrintStream(OutputStream.nullOutputStream()), Duration.ZERO);
        closeLater.add(proxy);
        loops.add(Background.start("proxy", proxy::run));
        api = new StatsApi(new InetSocketAddress("127.0.0.1", 0), proxy.analytics());
        closeLater.add(api);

        try (RawClient client = new RawClient(proxy.port())) {
            client.call("SET", "user:1", "alice");
            client.call("GET", "user:1");
            client.call("GET", "user:2");
            client.call("PING");
        }
    }

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable closeable : closeLater) closeable.close();
        for (Thread loop : loops) loop.join(5_000);
    }

    @Test
    void servesHitsAndMissesPerKeyPattern() throws IOException {
        Response response = get("/api/patterns");
        assertEquals(200, response.status());
        assertTrue(response.headers().contains("content-type: application/json; charset=utf-8"), response.headers());
        assertTrue(response.headers().contains("cache-control: no-store"), response.headers());
        assertTrue(response.body().startsWith("{\"since\":\""), response.body());
        assertTrue(response.body().contains("\"patternLimit\":1000,\"patterns\":[{\"pattern\":\"user:{id}\",\"requests\":3,"
                + "\"reads\":2,\"hits\":1,\"misses\":1,\"hitRate\":0.5,\"errors\":0,\"requestBytes\":"), response.body());
        assertTrue(response.body().contains("{\"pattern\":\"(no key)\",\"requests\":1,\"reads\":0,\"hits\":0,\"misses\":0,"
                + "\"hitRate\":null,"), response.body());
        assertTrue(response.body().endsWith("}}]}"), response.body());
    }

    @Test
    void servesLatencyPerCommand() throws IOException {
        Response response = get("/api/commands");
        assertEquals(200, response.status());
        assertTrue(response.body().contains("\"commands\":[{\"command\":\"GET\",\"replies\":2,\"errors\":0,\"latencyMs\":{\"p50\":"),
                response.body());
        assertTrue(response.body().contains("{\"command\":\"PING\",\"replies\":1,"), response.body());
        assertTrue(response.body().contains("{\"command\":\"SET\",\"replies\":1,"), response.body());
    }

    @Test
    void servesAnOverview() throws IOException {
        Response response = get("/api/overview");
        assertEquals(200, response.status());
        assertTrue(response.body().contains(",\"replies\":4,\"connections\":{\"opened\":1,\"open\":"), response.body());
        assertTrue(response.body().contains("\"records\":{\"counted\":4,\"dropped\":0,\"ringCapacity\":65536},"
                + "\"patterns\":{\"tracked\":1,\"limit\":1000},\"passThrough\":{}}"), response.body());
    }

    @Test
    void servesTheReportAsText() throws IOException {
        Response response = get("/");
        assertEquals(200, response.status());
        assertTrue(response.headers().contains("content-type: text/plain; charset=utf-8"), response.headers());
        assertTrue(response.body().contains("Per key pattern") && response.body().contains("user:{id}"), response.body());
    }

    @Test
    void answersOtherPathsAndMethodsWithAnError() throws IOException {
        Response missing = get("/api/nothing");
        assertEquals(404, missing.status());
        assertTrue(missing.body().startsWith("{\"error\":\"not found"), missing.body());
        assertEquals(405, request("POST", "/api/patterns", "localhost").status());
        Response head = request("HEAD", "/api/overview", "localhost");
        assertEquals(200, head.status());
        assertEquals("", head.body());
    }

    @Test
    void refusesRequestsAddressedToAnotherHost() throws IOException {
        // What a page on evil.example sends after pointing its own name at 127.0.0.1 (DNS rebinding).
        Response response = request("GET", "/api/patterns", "evil.example");
        assertEquals(403, response.status());
        assertFalse(response.body().contains("user:{id}"));
        assertEquals(200, request("GET", "/api/patterns", "127.0.0.1:" + api.port()).status());
        assertEquals(200, request("GET", "/api/patterns", "[::1]:" + api.port()).status());
    }

    @Test
    void knowsWhichHostHeadersMeanThisMachine() {
        for (String host : List.of("localhost", "LocalHost:9390", "127.0.0.1", "127.0.0.1:9390", "127.10.20.30", "[::1]", "[::1]:9390")) {
            assertTrue(StatsApi.addressedToLocalhost(host), host);
        }
        for (String host : new String[] {null, "", "evil.example", "localhost.evil.example", "127.0.0.1.evil.example",
                "127.0.0.1evil", "[::2]:9390", "0.0.0.0"}) {
            assertFalse(StatsApi.addressedToLocalhost(host), host);
        }
    }

    /** A response, with its header lines in lower case, since servers may write names in any case. */
    private record Response(int status, String headers, String body) {
    }

    private Response get(String path) throws IOException {
        return request("GET", path, "localhost:" + api.port());
    }

    // One HTTP/1.1 request over a plain socket, so the test can send any Host header.
    private Response request(String method, String path, String host) throws IOException {
        try (Socket socket = new Socket(InetAddress.getLoopbackAddress(), api.port())) {
            socket.setSoTimeout(10_000);
            String request = method + " " + path + " HTTP/1.1\r\nHost: " + host + "\r\nConnection: close\r\n\r\n";
            socket.getOutputStream().write(request.getBytes(StandardCharsets.US_ASCII));
            String response = new String(socket.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            int headersEnd = response.indexOf("\r\n\r\n");
            assertTrue(response.startsWith("HTTP/1.1 ") && headersEnd > 0, response);
            return new Response(Integer.parseInt(response.substring(9, 12)),
                    response.substring(0, headersEnd).toLowerCase(Locale.ROOT), response.substring(headersEnd + 4));
        }
    }
}
