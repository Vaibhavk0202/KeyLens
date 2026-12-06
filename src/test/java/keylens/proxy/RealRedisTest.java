package keylens.proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import keylens.analytics.PassThroughReason;
import keylens.analytics.Snapshot;
import keylens.bench.Workload;
import keylens.testing.Background;
import keylens.testing.RawClient;

/**
 * The phase 2 check: every command gives the same reply, byte for byte, directly and through the
 * proxy. And the phase 3 check: hits and misses per key pattern match a count made by hand.
 * Runs against a private redis-server that the test starts, and is skipped where redis-server
 * isn't installed (on Windows, run it inside WSL).
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class RealRedisTest {

    // Covers every RESP2 reply type, and commands with state: transactions, scripts, databases.
    private static final List<List<String>> CORPUS = List.of(
            List.of("PING"),
            List.of("PING", "hello"),
            List.of("ECHO", "line one\r\nline two"),
            List.of("SET", "greeting", "hello world"),
            List.of("GET", "greeting"),
            List.of("GET", "missing"),
            List.of("SET", "greeting", "again", "NX"),
            List.of("SET", "greeting", "hi", "XX", "GET"),
            List.of("APPEND", "greeting", "!"),
            List.of("STRLEN", "greeting"),
            List.of("GETRANGE", "greeting", "0", "1"),
            List.of("MSET", "a", "1", "b", "2", "c", "3"),
            List.of("MGET", "a", "b", "missing", "c"),
            List.of("INCR", "counter"),
            List.of("INCRBY", "counter", "41"),
            List.of("DECR", "counter"),
            List.of("INCRBYFLOAT", "float", "1.5"),
            List.of("INCR", "greeting"),
            List.of("EXISTS", "a", "b", "missing"),
            List.of("DEL", "a", "b"),
            List.of("TYPE", "c"),
            List.of("SET", "temp", "x", "EX", "100"),
            List.of("PERSIST", "temp"),
            List.of("TTL", "temp"),
            List.of("TTL", "missing"),
            List.of("RPUSH", "list", "a", "b", "c", "d", "e"),
            List.of("LRANGE", "list", "0", "-1"),
            List.of("LPOP", "list"),
            List.of("LPOP", "list", "2"),
            List.of("LLEN", "list"),
            List.of("LINDEX", "list", "9"),
            List.of("BLPOP", "list", "1"),
            List.of("BLPOP", "nothing-here", "0.01"),
            List.of("HSET", "hash", "f1", "v1", "f2", "v2"),
            List.of("HGET", "hash", "f1"),
            List.of("HGETALL", "hash"),
            List.of("HMGET", "hash", "f1", "nope"),
            List.of("HINCRBY", "hash", "n", "5"),
            List.of("SADD", "set", "x", "y", "z"),
            List.of("SISMEMBER", "set", "x"),
            List.of("SCARD", "set"),
            List.of("SMEMBERS", "set"),
            List.of("ZADD", "zset", "1", "a", "2", "b", "3", "c"),
            List.of("ZRANGE", "zset", "0", "-1", "WITHSCORES"),
            List.of("ZSCORE", "zset", "b"),
            List.of("ZINCRBY", "zset", "1.5", "a"),
            List.of("ZRANK", "zset", "c"),
            List.of("XADD", "stream", "1-1", "field", "value"),
            List.of("XRANGE", "stream", "-", "+"),
            List.of("SETBIT", "bits", "7", "1"),
            List.of("BITCOUNT", "bits"),
            List.of("PFADD", "hll", "a", "b", "c"),
            List.of("PFCOUNT", "hll"),
            List.of("GEOADD", "geo", "13.361389", "38.115556", "Palermo"),
            List.of("GEOPOS", "geo", "Palermo", "Nowhere"),
            List.of("MULTI"),
            List.of("SET", "tx", "1"),
            List.of("INCR", "tx"),
            List.of("LPUSH", "tx", "oops"),
            List.of("EXEC"),
            List.of("MULTI"),
            List.of("DISCARD"),
            List.of("EVAL", "return {1, 'two', {3, 'four'}, redis.call('GET', 'tx')}", "0"),
            List.of("EVAL", "return redis.error_reply('MYERR custom error')", "0"),
            List.of("SELECT", "1"),
            List.of("SET", "in-db-1", "yes"),
            List.of("DBSIZE"),
            List.of("SELECT", "0"),
            List.of("CLIENT", "SETNAME", "doctor-test"),
            List.of("CLIENT", "GETNAME"),
            List.of("CONFIG", "GET", "maxmemory-policy"),
            List.of("OBJECT", "ENCODING", "counter"),
            List.of("COMMAND", "INFO", "GET", "SET"),
            List.of("SET", "big", "*3\r\n$-1\r\n:7\r\n".repeat(20_000)), // 280 KB that looks like replies
            List.of("GET", "big"),
            List.of("STRLEN", "big"),
            List.of("DBSIZE"),
            List.of("FLY", "away"),
            List.of("GET"),
            List.of("LPUSH", "greeting", "x"));

    // RESP3 types, from real commands and from DEBUG PROTOCOL, which can send each type on request.
    private static final List<List<String>> RESP3_CORPUS = List.of(
            List.of("HSET", "h3", "a", "1", "b", "2"),
            List.of("HGETALL", "h3"),
            List.of("SADD", "s3", "x"),
            List.of("SMEMBERS", "s3"),
            List.of("ZADD", "z3", "1.5", "m"),
            List.of("ZSCORE", "z3", "m"),
            List.of("ZRANGE", "z3", "0", "-1", "WITHSCORES"),
            List.of("GET", "missing"),
            List.of("CONFIG", "GET", "maxmemory-policy"),
            List.of("LATENCY", "DOCTOR"),
            List.of("DEBUG", "PROTOCOL", "string"),
            List.of("DEBUG", "PROTOCOL", "integer"),
            List.of("DEBUG", "PROTOCOL", "double"),
            List.of("DEBUG", "PROTOCOL", "bignum"),
            List.of("DEBUG", "PROTOCOL", "null"),
            List.of("DEBUG", "PROTOCOL", "array"),
            List.of("DEBUG", "PROTOCOL", "set"),
            List.of("DEBUG", "PROTOCOL", "map"),
            List.of("DEBUG", "PROTOCOL", "attrib"),
            List.of("DEBUG", "PROTOCOL", "true"),
            List.of("DEBUG", "PROTOCOL", "false"),
            List.of("DEBUG", "PROTOCOL", "verbatim"));

    private static Process redis;
    private static int redisPort;

    private ProxyServer proxy;
    private Thread proxyLoop;

    @BeforeAll
    static void startRedis() throws Exception {
        assumeTrue(onPath("redis-server"), "redis-server isn't installed, so the real-Redis tests are skipped");
        redisPort = freePort();
        redis = new ProcessBuilder("redis-server", "--port", String.valueOf(redisPort), "--bind", "127.0.0.1",
                "--save", "", "--appendonly", "no", "--enable-debug-command", "local")
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (true) {
            try (RawClient client = new RawClient(redisPort)) {
                if (client.call("PING").equals("+PONG\r\n")) return;
            } catch (IOException e) {
                if (System.nanoTime() > deadline) throw e;
                Thread.sleep(50);
            }
        }
    }

    @AfterAll
    static void stopRedis() throws InterruptedException {
        if (redis != null) {
            redis.destroy();
            redis.waitFor(10, TimeUnit.SECONDS);
        }
    }

    @BeforeEach
    void startProxy() throws IOException {
        try (RawClient client = new RawClient(redisPort)) {
            assertEquals("+OK\r\n", client.call("FLUSHALL"));
        }
        proxy = new ProxyServer(new InetSocketAddress("127.0.0.1", 0), new InetSocketAddress("127.0.0.1", redisPort),
                new PrintStream(OutputStream.nullOutputStream()), Duration.ZERO);
        proxyLoop = Background.start("proxy", proxy::run);
    }

    @AfterEach
    void stopProxy() throws InterruptedException {
        stop();
    }

    @Test
    void everyCommandGivesTheSameReplyDirectlyAndThroughTheProxy() throws Exception {
        List<String> direct = runCorpus(redisPort);
        flushAll();
        List<String> proxied = runCorpus(proxy.port());
        for (int i = 0; i < CORPUS.size(); i++) {
            assertEquals(direct.get(i), proxied.get(i), String.join(" ", CORPUS.get(i)));
        }
        Snapshot stats = stop();
        assertEquals(CORPUS.size(), stats.replies());
        assertNeverStoppedTiming(stats);
    }

    @Test
    void theSameCommandsPipelinedGiveTheSameReplies() throws Exception {
        List<String> direct = runCorpus(redisPort);
        flushAll();
        try (RawClient client = new RawClient(proxy.port())) {
            ByteArrayOutputStream pipeline = new ByteArrayOutputStream();
            for (List<String> command : CORPUS) pipeline.writeBytes(RawClient.encode(command));
            client.sendRaw(pipeline.toByteArray()); // every command in one write
            for (int i = 0; i < CORPUS.size(); i++) {
                assertEquals(direct.get(i), client.reply(), String.join(" ", CORPUS.get(i)));
            }
        }
        Snapshot stats = stop();
        assertEquals(CORPUS.size(), stats.replies());
        assertNeverStoppedTiming(stats);
    }

    @Test
    void resp3RepliesAndPushMessagesPassThroughUnchanged() throws Exception {
        List<String> direct = runResp3(redisPort);
        flushAll();
        List<String> proxied = runResp3(proxy.port());
        assertEquals(direct.size(), proxied.size());
        for (int i = 0; i < direct.size(); i++) {
            assertEquals(direct.get(i), proxied.get(i), "RESP3 reply " + i);
        }
        assertTrue(proxied.contains(">2\r\n$10\r\ninvalidate\r\n*1\r\n$7\r\ntracked\r\n"), "the invalidation push arrived");
        Snapshot stats = stop();
        assertEquals(2, stats.pushes(), "DEBUG PROTOCOL push, and the invalidation");
        // HELLO, the corpus, DEBUG PROTOCOL push, CLIENT TRACKING, GET and PING, plus the other connection's two SETs
        assertEquals(1 + RESP3_CORPUS.size() + 4 + 2, stats.replies(), "every request on both connections was timed");
        assertNeverStoppedTiming(stats);
    }

    @Test
    void pubSubMessagesGetThroughAndTheConnectionIsNoLongerTimed() throws Exception {
        try (RawClient subscriber = new RawClient(proxy.port()); RawClient publisher = new RawClient(proxy.port())) {
            assertEquals("+PONG\r\n", subscriber.call("PING"));
            assertEquals("*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n", subscriber.call("SUBSCRIBE", "news"));
            assertEquals(":1\r\n", publisher.call("PUBLISH", "news", "hello"));
            assertEquals("*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$5\r\nhello\r\n", subscriber.reply());
            assertEquals("*2\r\n$4\r\npong\r\n$0\r\n\r\n", subscriber.call("PING"), "PING while subscribed");
        }
        Snapshot stats = stop();
        assertEquals(1, stats.passThrough(PassThroughReason.PUB_SUB));
        assertEquals(1, stats.command("PING").replies(), "only the PING before SUBSCRIBE was timed");
        assertEquals(1, stats.command("PUBLISH").replies());
    }

    @Test
    void clientReplyOffSilencesRepliesThroughTheProxyToo() throws Exception {
        try (RawClient client = new RawClient(proxy.port())) {
            client.send("CLIENT", "REPLY", "OFF");
            client.send("SET", "quiet", "1");
            client.send("CLIENT", "REPLY", "ON");
            assertEquals("+OK\r\n", client.reply(), "only CLIENT REPLY ON answers");
            assertEquals("$1\r\n1\r\n", client.call("GET", "quiet"));
        }
        assertEquals(1, stop().passThrough(PassThroughReason.CLIENT_REPLY));
    }

    @Test
    void monitorStreamsThroughTheProxy() throws Exception {
        try (RawClient monitor = new RawClient(proxy.port()); RawClient client = new RawClient(proxy.port())) {
            assertEquals("+OK\r\n", monitor.call("MONITOR"));
            client.call("SET", "watched", "1");
            String line = monitor.reply();
            assertTrue(line.startsWith("+") && line.endsWith("\"SET\" \"watched\" \"1\"\r\n"), line);
        }
        assertEquals(1, stop().passThrough(PassThroughReason.MONITOR));
    }

    @Test
    void blockingCommandsWaitAndAreTimedLikeAnyOther() throws Exception {
        try (RawClient waiter = new RawClient(proxy.port()); RawClient pusher = new RawClient(proxy.port())) {
            waiter.send("BLPOP", "jobs", "5");
            assertTrue(waiter.quietFor(200), "BLPOP waits for a job");
            assertEquals(":1\r\n", pusher.call("RPUSH", "jobs", "job-1"));
            assertEquals("*2\r\n$4\r\njobs\r\n$5\r\njob-1\r\n", waiter.reply());
        }
        Snapshot stats = stop();
        assertEquals(1, stats.command("BLPOP").replies());
        assertTrue(stats.command("BLPOP").maxNanos() >= TimeUnit.MILLISECONDS.toNanos(190), "BLPOP's time includes the wait");
        assertTrue(stats.pattern("jobs").maxNanos() >= TimeUnit.MILLISECONDS.toNanos(190), "and so does its key pattern's");
    }

    @Test
    void countsHitsAndMissesPerKeyPatternLikeAHandCount() throws Exception {
        try (RawClient client = new RawClient(proxy.port())) {
            client.call("SET", "user:1:name", "alice");
            client.call("SET", "user:3:name", "carol");
            client.call("GET", "user:1:name"); // hit
            client.call("GET", "user:2:name"); // miss: nil
            client.call("MGET", "user:1:name", "user:2:name", "user:3:name"); // 2 hits, 1 miss, under the first key
            client.call("HSET", "product:7", "title", "lamp", "price", "20");
            client.call("HGETALL", "product:7"); // hit
            client.call("HGETALL", "product:8"); // miss: empty
            client.call("HGET", "product:7", "title"); // hit
            client.call("HGET", "product:7", "colour"); // miss
            client.call("HMGET", "product:7", "title", "colour", "price"); // 2 hits, 1 miss
            client.call("GET", "product:7"); // WRONGTYPE: an error, neither hit nor miss
            client.call("RPUSH", "feed:42", "a", "b");
            client.call("LRANGE", "feed:42", "0", "-1"); // hit
            client.call("LRANGE", "feed:43", "0", "-1"); // miss: empty
            client.call("SMEMBERS", "tags:9"); // miss: empty
            client.call("ZSCORE", "board:week-49", "alice"); // miss: nil
        }
        Snapshot stats = stop();
        assertCounts(stats, "user:{id}:name", 5, 5, 3, 2, 0);
        assertCounts(stats, "product:{id}", 7, 7, 4, 3, 1);
        assertCounts(stats, "feed:{id}", 3, 2, 1, 1, 0);
        assertCounts(stats, "tags:{id}", 1, 1, 0, 1, 0);
        assertCounts(stats, "board:week-{id}", 1, 1, 0, 1, 0);
    }

    @Test
    void countsMissesTheSameWayInResp3() throws Exception {
        try (RawClient client = new RawClient(proxy.port())) {
            client.call("HELLO", "3");
            client.call("SET", "user:1:name", "alice");
            client.call("GET", "user:2:name"); // miss: RESP3's _
            client.call("MGET", "user:1:name", "user:2:name"); // 1 hit, 1 miss: _ inside the array
            client.call("HGETALL", "product:8"); // miss: an empty map
            client.call("HSET", "product:7", "title", "lamp");
            client.call("HGETALL", "product:7"); // hit: a map of one pair
        }
        Snapshot stats = stop();
        assertCounts(stats, "user:{id}:name", 3, 3, 1, 2, 0);
        assertCounts(stats, "product:{id}", 3, 2, 1, 1, 0);
    }

    @Test
    void scriptedWorkloadMatchesTheClientsOwnCount() throws Exception {
        List<Workload.Tally> tallies = Workload.run("127.0.0.1", proxy.port(), 5_000, 3);
        Snapshot stats = stop();
        assertEquals(0, stats.recordsDropped());
        for (Workload.Tally tally : tallies) {
            assertCounts(stats, tally.pattern(), tally.requests(), tally.reads(), tally.hits(), tally.misses(), 0);
        }
    }

    @Test
    void quitClosesTheConnectionAfterItsReply() throws Exception {
        try (RawClient client = new RawClient(proxy.port())) {
            assertEquals("+OK\r\n", client.call("QUIT"));
            assertTrue(client.closedByPeer());
        }
    }

    private static List<String> runCorpus(int port) throws IOException {
        List<String> replies = new ArrayList<>();
        try (RawClient client = new RawClient(port)) {
            for (List<String> command : CORPUS) replies.add(client.call(command.toArray(String[]::new)));
        }
        return replies;
    }

    // RESP3 on one connection, with a second (RESP2) connection that triggers an invalidation push.
    private static List<String> runResp3(int port) throws IOException {
        List<String> replies = new ArrayList<>();
        try (RawClient client = new RawClient(port); RawClient other = new RawClient(port)) {
            client.call("HELLO", "3"); // not compared: the reply includes the connection's id
            for (List<String> command : RESP3_CORPUS) replies.add(client.call(command.toArray(String[]::new)));
            replies.add(client.call("DEBUG", "PROTOCOL", "push")); // a push message...
            replies.add(client.reply()); // ...then the actual reply
            replies.add(client.call("CLIENT", "TRACKING", "ON"));
            replies.add(other.call("SET", "tracked", "0"));
            replies.add(client.call("GET", "tracked")); // now Redis remembers that this client read it
            replies.add(other.call("SET", "tracked", "1"));
            replies.add(client.reply()); // the invalidation push
            replies.add(client.call("PING"));
        }
        return replies;
    }

    private static void flushAll() throws IOException {
        try (RawClient client = new RawClient(redisPort)) {
            assertEquals("+OK\r\n", client.call("FLUSHALL"));
        }
    }

    // Stops the proxy and returns everything it counted.
    private Snapshot stop() throws InterruptedException {
        if (proxy == null) return null; // starting it failed
        proxy.close();
        proxyLoop.join(5_000);
        return proxy.snapshot();
    }

    private static void assertNeverStoppedTiming(Snapshot stats) {
        for (PassThroughReason reason : PassThroughReason.values()) {
            assertEquals(0, stats.passThrough(reason), reason.description());
        }
    }

    private static void assertCounts(Snapshot stats, String pattern, long requests, long reads, long hits, long misses, long errors) {
        Snapshot.PatternRow row = stats.pattern(pattern);
        assertEquals(List.of(requests, reads, hits, misses, errors),
                List.of(row.requests(), row.reads(), row.hits(), row.misses(), row.errors()),
                pattern + ": requests, reads, hits, misses, errors");
    }

    private static boolean onPath(String program) {
        for (String dir : System.getenv().getOrDefault("PATH", "").split(File.pathSeparator)) {
            if (dir.isEmpty()) continue;
            if (Files.isExecutable(Path.of(dir, program)) || Files.isExecutable(Path.of(dir, program + ".exe"))) return true;
        }
        return false;
    }

    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }
}
