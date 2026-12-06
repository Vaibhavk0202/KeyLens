package keylens.toy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import keylens.resp.ReplyWriter;
import keylens.testing.CapturingChannel;

class ToyRedisTest {

    private static final String NOT_AN_INTEGER = "-ERR value is not an integer or out of range\r\n";
    private static final long NO_TIME_LIMIT = Long.MAX_VALUE;

    private long now = 1_000_000; // a fake clock, so expiry tests don't sleep
    private final ToyRedis redis = new ToyRedis(() -> now);

    @Test
    void pingAndEcho() {
        assertEquals("+PONG\r\n", run("PING"));
        assertEquals("$2\r\nhi\r\n", run("ping", "hi"));
        assertEquals("$5\r\nhello\r\n", run("ECHO", "hello"));
    }

    @Test
    void setThenGet() {
        assertEquals("+OK\r\n", run("SET", "k", "v"));
        assertEquals("$1\r\nv\r\n", run("GET", "k"));
        assertEquals("$-1\r\n", run("GET", "missing"));
    }

    @Test
    void setNxOnlyCreatesAndXxOnlyReplaces() {
        assertEquals("$-1\r\n", run("SET", "k", "v", "XX"));
        assertEquals("+OK\r\n", run("SET", "k", "v", "NX"));
        assertEquals("$-1\r\n", run("SET", "k", "other", "NX"));
        assertEquals("+OK\r\n", run("SET", "k", "new", "XX"));
        assertEquals("$3\r\nnew\r\n", run("GET", "k"));
    }

    @Test
    void keysExpireAfterPx() {
        run("SET", "k", "v", "PX", "100");
        now += 99;
        assertEquals("$1\r\nv\r\n", run("GET", "k"));
        now += 1;
        assertEquals("$-1\r\n", run("GET", "k"));
        assertEquals(":0\r\n", run("EXISTS", "k"));
    }

    @Test
    void exIsInSeconds() {
        run("SET", "k", "v", "EX", "2");
        now += 1_999;
        assertEquals(":1\r\n", run("EXISTS", "k"));
        now += 1;
        assertEquals(":0\r\n", run("EXISTS", "k"));
    }

    @Test
    void plainSetClearsAnOldTtl() {
        run("SET", "k", "v", "PX", "100");
        run("SET", "k", "v2");
        now += 1_000;
        assertEquals("$2\r\nv2\r\n", run("GET", "k"));
    }

    @Test
    void delAndExistsCountKeys() {
        run("SET", "a", "1");
        run("SET", "b", "2");
        assertEquals(":3\r\n", run("EXISTS", "a", "b", "a")); // a repeated key counts again, as in Redis
        assertEquals(":2\r\n", run("DEL", "a", "b", "c"));
        assertEquals(":0\r\n", run("EXISTS", "a", "b"));
    }

    @Test
    void incrCountsUpAndKeepsTheTtl() {
        assertEquals(":1\r\n", run("INCR", "n"));
        run("SET", "n", "41", "PX", "50");
        assertEquals(":42\r\n", run("INCR", "n"));
        now += 50;
        assertEquals("$-1\r\n", run("GET", "n"));
    }

    @Test
    void incrRejectsNonIntegersAndOverflow() {
        run("SET", "word", "abc");
        assertEquals(NOT_AN_INTEGER, run("INCR", "word"));
        run("SET", "padded", "007"); // Redis rejects leading zeros too
        assertEquals(NOT_AN_INTEGER, run("INCR", "padded"));
        run("SET", "max", "9223372036854775807");
        assertEquals("-ERR increment or decrement would overflow\r\n", run("INCR", "max"));
    }

    @Test
    void setRejectsBadOptions() {
        assertEquals("-ERR syntax error\r\n", run("SET", "k", "v", "NX", "XX"));
        assertEquals("-ERR syntax error\r\n", run("SET", "k", "v", "EX", "1", "PX", "5"));
        assertEquals("-ERR syntax error\r\n", run("SET", "k", "v", "EX"));
        assertEquals("-ERR syntax error\r\n", run("SET", "k", "v", "FOREVER"));
        assertEquals("-ERR invalid expire time in 'set' command\r\n", run("SET", "k", "v", "EX", "0"));
        assertEquals(NOT_AN_INTEGER, run("SET", "k", "v", "PX", "soon"));
        assertEquals("$-1\r\n", run("GET", "k")); // nothing was stored by the failed attempts
    }

    @Test
    void wrongArityAndUnknownCommands() {
        assertEquals("-ERR wrong number of arguments for 'get' command\r\n", run("GET"));
        assertEquals("-ERR wrong number of arguments for 'echo' command\r\n", run("ECHO", "a", "b"));
        assertEquals("-ERR unknown command 'FLY', with args beginning with: 'to' 'moon' \r\n", run("FLY", "to", "moon"));
    }

    @Test
    void configGetAnswersWhatRedisBenchmarkAsks() {
        assertEquals("*2\r\n$4\r\nsave\r\n$0\r\n\r\n", run("CONFIG", "GET", "save"));
        assertEquals("*2\r\n$10\r\nappendonly\r\n$2\r\nno\r\n", run("config", "get", "APPENDONLY"));
        assertEquals("*0\r\n", run("CONFIG", "GET", "maxmemory"));
    }

    @Test
    void ttlAndPttlReportTheTimeLeft() {
        assertEquals(":-2\r\n", run("TTL", "missing"));
        assertEquals(":-2\r\n", run("PTTL", "missing"));
        run("SET", "forever", "v");
        assertEquals(":-1\r\n", run("TTL", "forever"));
        assertEquals(":-1\r\n", run("PTTL", "forever"));
        run("SET", "k", "v", "PX", "2500");
        assertEquals(":2500\r\n", run("PTTL", "k"));
        assertEquals(":3\r\n", run("TTL", "k")); // 2.5 s rounds up, as in Redis
        now += 1_100;
        assertEquals(":1400\r\n", run("pttl", "k"));
        assertEquals(":1\r\n", run("ttl", "k"));
        now += 1_400;
        assertEquals(":-2\r\n", run("TTL", "k")); // expired keys count as missing
        assertEquals("-ERR wrong number of arguments for 'ttl' command\r\n", run("TTL"));
        assertEquals("-ERR wrong number of arguments for 'pttl' command\r\n", run("PTTL", "a", "b"));
    }

    @Test
    void mgetRepliesForEachKeyInOrder() {
        run("SET", "a", "1");
        run("SET", "b", "22");
        run("SET", "gone", "x", "PX", "10");
        now += 10;
        assertEquals("*4\r\n$1\r\n1\r\n$-1\r\n$2\r\n22\r\n$-1\r\n", run("MGET", "a", "missing", "b", "gone"));
        assertEquals("*2\r\n$1\r\n1\r\n$1\r\n1\r\n", run("MGET", "a", "a"));
        assertEquals("-ERR wrong number of arguments for 'mget' command\r\n", run("MGET"));
    }

    @Test
    void activeExpiryDeletesExpiredKeysNobodyTouches() {
        for (int i = 0; i < 100; i++) {
            run("SET", "session:" + i, "v", "PX", "100");
        }
        run("SET", "keep", "v");
        now += 100;
        assertEquals(":101\r\n", run("DBSIZE")); // expired, but nothing has touched them yet
        // Every sampled key has expired, so the cycle keeps going until none are left.
        assertEquals(100, redis.activeExpireCycle(NO_TIME_LIMIT));
        assertEquals(":1\r\n", run("DBSIZE"));
        assertEquals("$1\r\nv\r\n", run("GET", "keep"));
        assertEquals(0, redis.activeExpireCycle(NO_TIME_LIMIT));
    }

    @Test
    void activeExpiryLeavesLiveKeysAlone() {
        for (int i = 0; i < 50; i++) {
            run("SET", "k" + i, "v", "PX", "1000");
        }
        now += 999;
        // Returning at all shows the 25% rule ends the cycle: there is no time limit here.
        assertEquals(0, redis.activeExpireCycle(NO_TIME_LIMIT));
        assertEquals(":50\r\n", run("DBSIZE"));
    }

    @Test
    void activeExpiryStopsWhenItsTimeRunsOut() {
        for (int i = 0; i < 100; i++) {
            run("SET", "k" + i, "v", "PX", "1");
        }
        now += 1;
        assertEquals(20, redis.activeExpireCycle(0)); // one round of 20, then out of time
        assertEquals(":80\r\n", run("DBSIZE"));
    }

    @Test
    void activeExpiryOnlySamplesKeysThatStillHaveATtl() {
        run("SET", "lazy", "v", "PX", "1");
        now += 1;
        assertEquals("$-1\r\n", run("GET", "lazy")); // deleted lazily
        run("SET", "cleared", "v", "PX", "100");
        run("SET", "cleared", "v2"); // a plain SET removes the TTL
        run("SET", "deleted", "v", "PX", "100");
        run("DEL", "deleted");
        run("SET", "counter", "4", "PX", "50");
        run("SET", "counter", "5", "PX", "100"); // a new TTL replaces the old one
        run("INCR", "counter"); // INCR keeps the TTL
        assertEquals(1, redis.keysWithTtlCount());
        now += 100;
        assertEquals(1, redis.activeExpireCycle(NO_TIME_LIMIT));
        assertEquals(0, redis.keysWithTtlCount());
        assertEquals(":1\r\n", run("DBSIZE"));
        assertEquals("$2\r\nv2\r\n", run("GET", "cleared"));
    }

    @Test
    void parseLongFollowsRedisRules() {
        assertEquals(0L, ToyRedis.parseLong(ascii("0")));
        assertEquals(-12L, ToyRedis.parseLong(ascii("-12")));
        assertEquals(Long.MAX_VALUE, ToyRedis.parseLong(ascii("9223372036854775807")));
        assertEquals(Long.MIN_VALUE, ToyRedis.parseLong(ascii("-9223372036854775808")));
        assertNull(ToyRedis.parseLong(ascii("9223372036854775808")));
        assertNull(ToyRedis.parseLong(ascii("-0")));
        assertNull(ToyRedis.parseLong(ascii("+1")));
        assertNull(ToyRedis.parseLong(ascii(" 1")));
        assertNull(ToyRedis.parseLong(ascii("")));
    }

    private String run(String... words) {
        byte[][] args = new byte[words.length][];
        for (int i = 0; i < words.length; i++) {
            args[i] = ascii(words[i]);
        }
        ReplyWriter reply = new ReplyWriter(64);
        redis.handle(args, reply);
        try {
            return CapturingChannel.drain(reply);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }
}
