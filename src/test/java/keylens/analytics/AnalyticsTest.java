package keylens.analytics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Writes records straight into the ring, the way the event loop does, and checks what gets counted. */
@Timeout(value = 30, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class AnalyticsTest {

    private static final long MS = TimeUnit.MILLISECONDS.toNanos(1);

    private Analytics analytics;

    @AfterEach
    void close() {
        if (analytics != null) analytics.close();
    }

    @Test
    void countsHitsAndMissesTheWayEachCommandShowsThem() {
        analytics = start(1024, 100);
        reply("GET", "user:1", '$', 5, 0, 0);                       // a value: hit
        reply("GET", "user:2", '$', -1, 0, RequestRecord.NIL);      // nil: miss
        reply("HGETALL", "user:3", '*', 4, 0, 0);                   // a hash with two fields: hit
        reply("HGETALL", "user:4", '*', 0, 0, 0);                   // empty, so the hash doesn't exist: miss
        reply("MGET", "user:5", '*', 3, 1, 0);                      // three keys, one missing: 2 hits, 1 miss
        reply("GET", "user:6", '-', 0, 0, RequestRecord.ERROR);     // an error is neither
        reply("SET", "user:7", '+', 0, 0, 0);                       // a write is neither
        reply("ZSCORE", "rank:1", '_', -1, 0, RequestRecord.NIL);   // RESP3 nil: miss
        reply("LRANGE", "feed:1", '*', 0, 0, 0);                    // empty list: miss
        reply("HMGET", "rank:2", '*', 2, 2, 0);                     // two fields, both missing
        reply("MGET", "rank:3", '-', 0, 0, RequestRecord.ERROR);    // an error: no items to count
        replyWithoutKey("PING", '+');

        Snapshot stats = analytics.snapshot();
        assertCounts(stats, "user:{id}", 7, 7, 4, 3, 1);
        assertCounts(stats, "rank:{id}", 3, 3, 0, 3, 1);
        assertCounts(stats, "feed:{id}", 1, 1, 0, 1, 0);
        assertCounts(stats, "(no key)", 1, 0, 0, 0, 0);
        assertEquals(4.0 / 7, stats.pattern("user:{id}").hitRate(), 1e-9);
        assertTrue(Double.isNaN(stats.pattern("(no key)").hitRate()), "nothing was read");
        assertEquals(12, stats.recordsProcessed());
        assertEquals(3, stats.patternsTracked());
        assertEquals(List.of("user:{id}", "rank:{id}", "(no key)", "feed:{id}"),
                stats.patterns().stream().map(Snapshot.PatternRow::pattern).toList(), "busiest first, then by name");
    }

    @Test
    void countsLatencyAndBytesPerPatternAndPerCommand() {
        analytics = start(1024, 100);
        for (int i = 1; i <= 100; i++) {
            write("GET", "user:" + i, i * MS, 30, 100 + i, '$', 2, 0, 0);
        }
        write("GET", "user:1", 0, 30, 5, '-', 0, 0, RequestRecord.ERROR);

        Snapshot stats = analytics.snapshot();
        Snapshot.PatternRow user = stats.pattern("user:{id}");
        assertEquals(30 * 101, user.requestBytes());
        assertEquals(100 * 100 + 5050 + 5, user.replyBytes());
        assertEquals(50 * MS, user.p50Nanos(), MS / 2.0, "within 1%");
        assertEquals(99 * MS, user.p99Nanos(), MS);
        assertEquals(100 * MS, user.maxNanos(), MS);

        Snapshot.CommandRow get = stats.command("GET");
        assertEquals(101, get.replies());
        assertEquals(1, get.errors());
        assertEquals(100 * MS, get.maxNanos(), MS);
        assertEquals(101, stats.replies());
    }

    @Test
    void turnsKeysCutShortIntoPatternsThatEndInAStar() {
        analytics = start(1024, 100);
        String start = "cache:/api/v1/products?category=electronics&sort=price&page=3&li"; // the first 64 of 70 bytes
        write("GET", start, MS, 80, 10, '$', 3, 0, RequestRecord.KEY_TRUNCATED);
        assertCounts(analytics.snapshot(), "cache:/api/v1/products?category=electronics&sort=price&page={id}&*", 1, 1, 1, 0, 0);
    }

    @Test
    void countsPatternsPastTheLimitAsOther() {
        analytics = start(1024, 3);
        for (String key : List.of("a:1", "b:1", "c:1", "d:1", "e:1", "a:2")) reply("GET", key, '$', 1, 0, 0);
        Snapshot stats = analytics.snapshot();
        assertEquals(3, stats.patternsTracked());
        assertEquals(3, stats.patternLimit());
        assertEquals(2, stats.pattern("a:{id}").requests());
        assertEquals(2, stats.pattern("(other)").requests(), "d and e");
        assertEquals(0, stats.pattern("d:{id}").requests());
    }

    @Test
    void countsWhatTheEventLoopDroppedWhenTheRingWasFull() {
        analytics = start(4, 100);
        analytics.close(); // nothing drains the ring now, until a snapshot does
        for (int i = 0; i < 6; i++) {
            int at = analytics.ring().claim();
            if (at < 0) continue;
            RequestRecord.write(analytics.ring().buffer(), at, 0, MS, 5, analytics.commands().idOf("PING"), 14, 0, 0, '+', 0, 0);
            analytics.ring().publish();
        }
        Snapshot stats = analytics.snapshot();
        assertEquals(4, stats.recordsProcessed(), "the snapshot counted what was published, even after close");
        assertEquals(2, stats.recordsDropped());
        assertEquals(4, stats.ringCapacity());
        assertEquals(4, stats.command("PING").replies());
    }

    @Test
    void printsALineAboutRecentTrafficWhileRunning() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        PrintStream log = new PrintStream(bytes, true, StandardCharsets.UTF_8);
        analytics = Analytics.start(log, Duration.ofMillis(20), true, 1024, 100);
        reply("GET", "user:1", '$', 5, 0, 0);
        reply("GET", "user:2", '$', -1, 0, RequestRecord.NIL);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!bytes.toString(StandardCharsets.UTF_8).contains("reads") && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        String line = bytes.toString(StandardCharsets.UTF_8).lines().findFirst().orElse("");
        // The two replies may land in one line or two, depending on when the thread wakes up.
        assertTrue(line.matches("\\d\\d:\\d\\d:\\d\\d  [12] replies in \\d+ s \\([\\d,]+/s\\), Redis round trip "
                + "p50 1\\.\\d{3} ms, p99 1\\.\\d{3} ms, max 1\\.\\d{3} ms, hit rate (100|50|0)\\.0% of [12] reads"), line);
    }

    @Test
    void handsOutNoRingWhenRecordingIsOff() {
        analytics = Analytics.start(quiet(), Duration.ZERO, false);
        assertEquals(null, analytics.ring());
        assertEquals(0, analytics.snapshot().replies());
    }

    private static Analytics start(int ringCapacity, int maxPatterns) {
        return Analytics.start(quiet(), Duration.ZERO, true, ringCapacity, maxPatterns);
    }

    private static PrintStream quiet() {
        return new PrintStream(OutputStream.nullOutputStream());
    }

    private void reply(String command, String key, char type, long length, long nils, int flags) {
        write(command, key, MS, 20, 10, type, length, nils, flags);
    }

    private void replyWithoutKey(String command, char type) {
        RecordRing ring = analytics.ring();
        int at = ring.claim();
        assertTrue(at >= 0);
        RequestRecord.write(ring.buffer(), at, System.nanoTime(), MS, 7, analytics.commands().idOf(command), 14, 0, 0, type, 0, 0);
        ring.publish();
    }

    // One record, as the event loop writes it when a reply is complete.
    private void write(String command, String key, long latency, long requestBytes, long replyBytes, char type, long length,
            long nils, int flags) {
        RecordRing ring = analytics.ring();
        byte[] keyBytes = key.getBytes(StandardCharsets.UTF_8);
        int at = ring.claim();
        assertTrue(at >= 0, "the ring has room");
        RequestRecord.write(ring.buffer(), at, System.nanoTime(), latency, replyBytes, analytics.commands().idOf(command),
                requestBytes, length, nils, type, flags | RequestRecord.HAS_KEY, keyBytes.length);
        System.arraycopy(keyBytes, 0, ring.buffer(), at + RequestRecord.KEY, keyBytes.length);
        ring.publish();
    }

    private static void assertCounts(Snapshot stats, String pattern, long requests, long reads, long hits, long misses,
            long errors) {
        Snapshot.PatternRow row = stats.pattern(pattern);
        assertEquals(List.of(requests, reads, hits, misses, errors),
                List.of(row.requests(), row.reads(), row.hits(), row.misses(), row.errors()),
                pattern + ": requests, reads, hits, misses, errors");
    }
}
