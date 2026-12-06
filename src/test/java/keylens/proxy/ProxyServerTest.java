package keylens.proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import keylens.analytics.PassThroughReason;
import keylens.analytics.Snapshot;
import keylens.bench.Workload;
import keylens.server.EventLoopServer;
import keylens.testing.Background;
import keylens.testing.RawClient;
import keylens.toy.ToyRedis;

/**
 * The proxy in front of phase 1's toy server, so these run anywhere Java does. Each test compares
 * the proxy with a second, identical toy server that the test talks to directly.
 */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ProxyServerTest {

    private final List<AutoCloseable> servers = new ArrayList<>();
    private final List<Thread> loops = new ArrayList<>();
    private EventLoopServer direct;
    private ProxyServer proxy;

    @BeforeEach
    void start() throws IOException {
        direct = toyServer();
        EventLoopServer behindProxy = toyServer();
        proxy = proxyTo(behindProxy.port());
    }

    @AfterEach
    void stop() throws Exception {
        for (AutoCloseable server : servers) server.close();
        for (Thread loop : loops) loop.join(5_000);
    }

    @Test
    void givesTheSameRepliesAsTheServerItself() throws Exception {
        List<List<String>> commands = List.of(
                List.of("PING"),
                List.of("SET", "greeting", "hello world"),
                List.of("GET", "greeting"),
                List.of("GET", "missing"),
                List.of("INCR", "visits"),
                List.of("INCR", "visits"),
                List.of("SET", "session", "alice", "PX", "100000"),
                List.of("EXISTS", "greeting", "missing"),
                List.of("DEL", "greeting"),
                List.of("ECHO", "line one\r\nline two"),
                List.of("CONFIG", "GET", "save"),
                List.of("FLY", "to", "the", "moon"),
                List.of("GET"));
        try (RawClient toServer = new RawClient(direct.port()); RawClient toProxy = new RawClient(proxy.port())) {
            for (List<String> command : commands) {
                String[] words = command.toArray(String[]::new);
                assertEquals(toServer.call(words), toProxy.call(words), String.join(" ", command));
            }
        }
        Snapshot stats = proxy.snapshot();
        assertEquals(commands.size(), stats.replies());
        assertEquals(2, stats.command("INCR").replies());
        assertEquals(1, stats.command("FLY").errors());
        assertEquals(1, stats.command("GET").errors(), "the GET without a key");
        Snapshot.PatternRow greeting = stats.pattern("greeting");
        assertEquals(4, greeting.requests(), "SET, GET, EXISTS and DEL, which count under their first key");
        assertEquals(1, greeting.hits());
        assertEquals(1, stats.pattern("missing").misses());
        assertEquals(4, stats.pattern("(no key)").requests(), "PING, ECHO, CONFIG GET, and the GET without a key");
    }

    @Test
    void keepsPipelinedRepliesInOrderWhenRequestsArriveInPieces() throws Exception {
        ByteArrayOutputStream pipeline = new ByteArrayOutputStream();
        pipeline.writeBytes(RawClient.encode(List.of("SET", "k", "a value\r\nwith CRLF")));
        pipeline.writeBytes(RawClient.encode(List.of("GET", "k")));
        pipeline.writeBytes("PING\r\n".getBytes(StandardCharsets.US_ASCII)); // inline
        pipeline.writeBytes(RawClient.encode(List.of("INCR", "n")));
        pipeline.writeBytes(RawClient.encode(List.of("GET", "k")));
        byte[] bytes = pipeline.toByteArray();

        List<String> expected = new ArrayList<>();
        try (RawClient toServer = new RawClient(direct.port())) {
            toServer.sendRaw(bytes);
            for (int i = 0; i < 5; i++) expected.add(toServer.reply());
        }
        try (RawClient toProxy = new RawClient(proxy.port())) {
            int[] cuts = {0, 7, 20, 31, bytes.length - 3, bytes.length}; // mid-length, mid-value, mid-CRLF
            for (int i = 0; i + 1 < cuts.length; i++) {
                toProxy.sendRaw(java.util.Arrays.copyOfRange(bytes, cuts[i], cuts[i + 1]));
                Thread.sleep(20);
            }
            for (String reply : expected) assertEquals(reply, toProxy.reply());
        }
    }

    @Test
    void streamsRepliesFarBiggerThanItsBuffers() throws Exception {
        String value = "v".repeat(100_000);
        int gets = 50; // about 5 MB of replies through 16 KB buffers
        try (RawClient client = new RawClient(proxy.port())) {
            assertEquals("+OK\r\n", client.call("SET", "big", value));
            ByteArrayOutputStream requests = new ByteArrayOutputStream();
            for (int i = 0; i < gets; i++) requests.writeBytes(RawClient.encode(List.of("GET", "big")));
            client.sendRaw(requests.toByteArray());
            Thread.sleep(200); // read nothing for a while, so the proxy has to stop and wait for us
            for (int i = 0; i < gets; i++) {
                assertEquals("$100000\r\n" + value + "\r\n", client.reply());
            }
        }
        assertEquals(gets, proxy.snapshot().command("GET").replies());
    }

    @Test
    void streamsRequestsFarBiggerThanItsBuffers() throws Exception {
        String value = "*1\r\n$4\r\nPING\r\n".repeat(200_000); // 2.8 MB that looks like requests
        try (RawClient client = new RawClient(proxy.port())) {
            assertEquals("+OK\r\n", client.call("SET", "big", value));
            assertEquals("$" + value.length() + "\r\n" + value + "\r\n", client.call("GET", "big"));
        }
        Snapshot stats = proxy.snapshot();
        assertEquals(1, stats.command("SET").replies());
        assertEquals(1, stats.command("GET").replies());
        assertEquals(0, stats.command("PING").replies(), "the value's contents must not be framed as requests");
        assertEquals(RawClient.encode(List.of("SET", "big", value)).length + RawClient.encode(List.of("GET", "big")).length,
                stats.pattern("big").requestBytes(), "every byte of both requests");
        assertEquals("+OK\r\n".length() + ("$" + value.length() + "\r\n" + value + "\r\n").length(), stats.pattern("big").replyBytes());
    }

    @Test
    void timesEveryRequestFromManyClientsAtOnce() throws Exception {
        int clients = 8;
        int increments = 250;
        ExecutorService pool = Executors.newFixedThreadPool(clients);
        try {
            List<Future<?>> done = new ArrayList<>();
            for (int c = 0; c < clients; c++) {
                done.add(pool.submit(() -> {
                    try (RawClient client = new RawClient(proxy.port())) {
                        for (int i = 0; i < increments; i++) {
                            assertTrue(client.call("INCR", "counter").startsWith(":"));
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> future : done) future.get();
        } finally {
            pool.shutdown();
        }
        try (RawClient client = new RawClient(proxy.port())) {
            assertEquals("$4\r\n2000\r\n", client.call("GET", "counter"));
        }
        Snapshot stats = proxy.snapshot();
        assertEquals(clients * increments, stats.command("INCR").replies());
        assertEquals(clients + 1, stats.connectionsOpened());
    }

    @Test
    void countsHitsAndMissesPerKeyPatternExactlyLikeTheClientDoes() throws Exception {
        List<Workload.Tally> tallies = Workload.run("127.0.0.1", proxy.port(), 4_000, 11);
        Snapshot stats = proxy.snapshot();
        assertEquals(0, stats.recordsDropped());
        for (Workload.Tally tally : tallies) {
            Snapshot.PatternRow row = stats.pattern(tally.pattern());
            assertEquals(List.of(tally.requests(), tally.reads(), tally.hits(), tally.misses()),
                    List.of(row.requests(), row.reads(), row.hits(), row.misses()), tally.pattern() + ": requests, reads, hits, misses");
        }
        Map<String, Workload.Tally> byPattern = Workload.byPattern(tallies);
        assertEquals(1.0, byPattern.get("config:feature-flags").hitRate(), "a key that is always there");
        assertTrue(byPattern.get("user:{id}:profile").hitRate() > 0.55 && byPattern.get("user:{id}:profile").hitRate() < 0.7,
                "1,000 of 1,600 users are stored");
        assertEquals(0, byPattern.get("cart:{id}").reads(), "carts are only written");
    }

    @Test
    void answersEachRequestWithAnErrorWhileRedisIsUnreachable() throws Exception {
        int nobody = closedPort();
        ProxyServer lonely = proxyTo(nobody);
        String expectedStart = "-ERR KeyLens can't reach Redis at 127.0.0.1:" + nobody + ": ";
        try (RawClient client = new RawClient(lonely.port())) {
            client.send("PING");
            client.send("GET", "k");
            for (int i = 0; i < 2; i++) {
                String reply = client.reply();
                assertTrue(reply.startsWith(expectedStart) && reply.endsWith("\r\n"), reply);
            }
            assertTrue(client.call("PING").startsWith(expectedStart), "the connection stays open");
        }
    }

    @Test
    void hangsUpOnTheAppAfterRedisHangsUp() throws Exception {
        try (RawClient client = new RawClient(proxy.port())) {
            client.sendRaw("*1\r\n:oops\r\n"); // the toy server answers with an error, then closes
            assertEquals("-ERR Protocol error: expected '$', got ':'\r\n", client.reply());
            assertTrue(client.closedByPeer());
        }
        assertEquals(1, proxy.snapshot().passThrough(PassThroughReason.BAD_REQUEST));
    }

    @Test
    void deliversTheLastRepliesAfterTheAppStopsSending() throws Exception {
        try (RawClient client = new RawClient(proxy.port())) {
            client.send("PING");
            client.shutdownOutput(); // half-close: done sending, still listening
            assertEquals("+PONG\r\n", client.reply());
            assertTrue(client.closedByPeer());
        }
    }

    @Test
    void keepsServingAfterAnAppDisconnectsMidRequest() throws Exception {
        try (RawClient quitter = new RawClient(proxy.port())) {
            quitter.sendRaw("*2\r\n$3\r\nGET\r\n$5\r\nhal");
        }
        try (RawClient client = new RawClient(proxy.port())) {
            assertEquals("+PONG\r\n", client.call("PING"));
        }
    }

    private EventLoopServer toyServer() throws IOException {
        EventLoopServer server = new EventLoopServer(new InetSocketAddress("127.0.0.1", 0), new ToyRedis(System::currentTimeMillis));
        servers.add(server);
        loops.add(Background.start("toy-server", server::run));
        return server;
    }

    private ProxyServer proxyTo(int port) throws IOException {
        ProxyServer server = new ProxyServer(new InetSocketAddress("127.0.0.1", 0), new InetSocketAddress("127.0.0.1", port),
                new PrintStream(OutputStream.nullOutputStream()), Duration.ZERO);
        servers.add(server);
        loops.add(Background.start("proxy", server::run));
        return server;
    }

    private static int closedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }
}
