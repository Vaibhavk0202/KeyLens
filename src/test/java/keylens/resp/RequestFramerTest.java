package keylens.resp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import keylens.testing.RawClient;

class RequestFramerTest {

    private static final List<String> REQUESTS = List.of(
            "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n",
            "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$12\r\nhello\r\nworld\r\n", // a value may contain CRLF
            "PING\r\n",
            "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n");
    private static final String PIPELINE = String.join("", REQUESTS);

    private RequestFramer framer = new RequestFramer();
    private final List<String> seen = new ArrayList<>();

    @Test
    void findsEachRequestInAPipeline() {
        feed(PIPELINE);
        assertEquals(List.of("GET k", "SET k hello\r\nworld", "PING", "ECHO "), seen);
    }

    @Test
    void findsTheSameRequestsWhereverTheReadsAreCut() {
        byte[] bytes = PIPELINE.getBytes(StandardCharsets.ISO_8859_1);
        for (int cut = 0; cut <= bytes.length; cut++) {
            framer = new RequestFramer();
            seen.clear();
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            framer.feed(buffer, 0, cut, this::record);
            framer.feed(buffer, cut, bytes.length, this::record);
            assertEquals(List.of("GET k", "SET k hello\r\nworld", "PING", "ECHO "), seen, "cut at " + cut);
        }
        framer = new RequestFramer();
        seen.clear();
        for (int i = 0; i < bytes.length; i++) {
            framer.feed(ByteBuffer.wrap(bytes), i, i + 1, this::record); // one byte at a time
        }
        assertEquals(List.of("GET k", "SET k hello\r\nworld", "PING", "ECHO "), seen);
    }

    @Test
    void measuresEachRequestWhereverTheReadsAreCut() {
        List<Long> expected = REQUESTS.stream().map(request -> (long) request.length()).toList();
        byte[] bytes = PIPELINE.getBytes(StandardCharsets.ISO_8859_1);
        for (int cut = 0; cut <= bytes.length; cut++) {
            framer = new RequestFramer();
            List<Long> sizes = new ArrayList<>();
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            framer.feed(buffer, 0, cut, request -> sizes.add(request.requestBytes()));
            framer.feed(buffer, cut, bytes.length, request -> sizes.add(request.requestBytes()));
            assertEquals(expected, sizes, "cut at " + cut);
        }
        framer = new RequestFramer();
        List<Long> sizes = new ArrayList<>();
        for (byte b : bytes) {
            // a new buffer each time, so the byte is always at index 0, as when the proxy reuses its buffer
            framer.feed(ByteBuffer.wrap(new byte[] {b}), 0, 1, request -> sizes.add(request.requestBytes()));
        }
        assertEquals(expected, sizes);
    }

    @Test
    void leavesBytesThatGetNoReplyOutOfTheNextRequestsSize() {
        List<Long> sizes = new ArrayList<>();
        byte[] bytes = "\r\n*0\r\n*-1\r\nPING\r\n".getBytes(StandardCharsets.US_ASCII);
        framer.feed(ByteBuffer.wrap(bytes), 0, bytes.length, request -> sizes.add(request.requestBytes()));
        assertEquals(List.of(6L), sizes);
    }

    @Test
    void readsInlineRequestsLikeRedis() {
        feed("GET k\r\n  SET  k \t v  \nPI");
        assertEquals(List.of("GET k", "SET k v"), seen);
        feed("NG\r\n");
        assertEquals(List.of("GET k", "SET k v", "PING"), seen);
    }

    @Test
    void skipsLinesAndArraysThatGetNoReply() {
        feed("\r\n   \r\n\n*0\r\n*-1\r\nPING\r\n");
        assertEquals(List.of("PING"), seen);
    }

    @Test
    void keepsOnlyTheStartOfLongArguments() {
        String key = "k".repeat(100);
        feed(new String(RawClient.encode(List.of("set", key, "v", "EX", "10")), StandardCharsets.ISO_8859_1));
        assertEquals(1, seen.size());
        assertEquals(5, lastArgCount);
        assertEquals("set " + "k".repeat(64) + "... v (+2 more)", seen.get(0));
    }

    @Test
    void streamsHugeValuesThroughInPieces() {
        byte[] request = RawClient.encode(List.of("SET", "big", "x".repeat(1_000_000)));
        ByteBuffer buffer = ByteBuffer.wrap(request);
        for (int from = 0; from < request.length; from += 1000) {
            framer.feed(buffer, from, Math.min(from + 1000, request.length), this::record);
        }
        assertEquals(List.of("SET big " + "x".repeat(64) + "..."), seen);
    }

    @Test
    void comparesArgumentsIgnoringCase() {
        List<Boolean> checks = new ArrayList<>();
        framer.feed(ByteBuffer.wrap("client Reply off\r\n".getBytes(StandardCharsets.US_ASCII)), 0, 18, request -> {
            checks.add(request.argIs(0, "CLIENT"));
            checks.add(request.argIs(1, "REPLY"));
            checks.add(request.argIs(2, "OFF"));
            checks.add(request.argIs(2, "OF"));
            checks.add(request.argIs(3, "OFF"));
        });
        assertEquals(List.of(true, true, true, false, false), checks);
    }

    @Test
    void stopsOnBytesThatAreNotResp() {
        assertFailsWith("*x\r\n", "invalid multibulk length");
        assertFailsWith("*1\r\n:5\r\n", "expected '$', got ':'");
        assertFailsWith("*1\r\n$-1\r\n", "invalid bulk length");
        assertFailsWith("*1\r\n$\r\n", "invalid bulk length");
    }

    private void assertFailsWith(String bytes, String error) {
        framer = new RequestFramer();
        seen.clear();
        feed(bytes + "PING\r\n");
        assertTrue(framer.failed(), bytes);
        assertEquals(error, framer.error());
        assertEquals(List.of(), seen, "nothing is framed after a failure");
    }

    @Test
    void reportsNoFailureForValidInput() {
        feed(PIPELINE);
        assertFalse(framer.failed());
    }

    private long lastArgCount;

    private void feed(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.ISO_8859_1);
        framer.feed(ByteBuffer.wrap(bytes), 0, bytes.length, this::record);
    }

    // Describes a request as its kept arguments, joined by spaces.
    private void record(RequestFramer request) {
        lastArgCount = request.argCount();
        List<String> args = new ArrayList<>();
        for (int i = 0; i < Math.min(request.argCount(), RequestFramer.CAPTURED_ARGS); i++) {
            String arg = new String(request.captured(i), 0, request.capturedLength(i), StandardCharsets.ISO_8859_1);
            args.add(request.truncated(i) ? arg + "..." : arg);
        }
        if (request.argCount() > RequestFramer.CAPTURED_ARGS) {
            args.add("(+" + (request.argCount() - RequestFramer.CAPTURED_ARGS) + " more)");
        }
        seen.add(String.join(" ", args));
    }
}
