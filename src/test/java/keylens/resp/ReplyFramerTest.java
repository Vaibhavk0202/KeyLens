package keylens.resp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReplyFramerTest {

    // One reply of each kind, with what the framer should notice about it.
    private static final List<String[]> REPLIES = List.of(
            new String[] {"+OK\r\n", ""},
            new String[] {"-ERR unknown command\r\n", "error"},
            new String[] {":42\r\n", ""},
            new String[] {"$12\r\nhello\r\nworld\r\n", ""}, // a value may contain CRLF
            new String[] {"$0\r\n\r\n", ""},
            new String[] {"$-1\r\n", "null"},
            new String[] {"*-1\r\n", "null"},
            new String[] {"*0\r\n", ""},
            new String[] {"*2\r\n*2\r\n:1\r\n$-1\r\n*0\r\n", ""}, // a nil inside doesn't make the reply nil
            // RESP3
            new String[] {"_\r\n", "null"},
            new String[] {"#t\r\n", ""},
            new String[] {",3.14\r\n", ""},
            new String[] {"(12345678901234567890\r\n", ""},
            new String[] {"!9\r\nERR oops!\r\n", "error"},
            new String[] {"=8\r\ntxt:abcd\r\n", ""},
            new String[] {"%2\r\n+a\r\n:1\r\n+b\r\n*1\r\n:2\r\n", ""},
            new String[] {"~2\r\n+a\r\n+b\r\n", ""},
            new String[] {">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n", "push"},
            new String[] {"|1\r\n+ttl\r\n:3600\r\n$2\r\nok\r\n", ""}); // an attribute, then the value

    private ReplyFramer framer = new ReplyFramer();
    private final List<String> seen = new ArrayList<>();

    @Test
    void findsTheEndOfEveryReplyType() {
        for (String[] reply : REPLIES) {
            framer = new ReplyFramer();
            seen.clear();
            feed(reply[0]);
            assertEquals(List.of(expected(reply)), seen, reply[0]);
        }
    }

    @Test
    void findsTheSameRepliesWhereverTheReadsAreCut() {
        StringBuilder stream = new StringBuilder();
        List<String> expected = new ArrayList<>();
        for (String[] reply : REPLIES) {
            stream.append(reply[0]);
            expected.add(expected(reply));
        }
        byte[] bytes = stream.toString().getBytes(StandardCharsets.ISO_8859_1);
        for (int cut = 0; cut <= bytes.length; cut++) {
            framer = new ReplyFramer();
            seen.clear();
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            framer.feed(buffer, 0, cut, this::record);
            framer.feed(buffer, cut, bytes.length, this::record);
            assertEquals(expected, seen, "cut at " + cut);
        }
    }

    @Test
    void skipsBulkDataByLengthEvenWhenItLooksLikeResp() {
        String value = "*3\r\n$-1\r\n+OK\r\n".repeat(50_000); // 700 KB that would confuse a scanner
        String bulk = "$" + value.length() + "\r\n" + value + "\r\n";
        feed(bulk + "+OK\r\n");
        assertEquals(List.of("$ " + bulk.length(), "+ 5"), seen);
    }

    @Test
    void stopsOnBytesThatAreNotResp() {
        feed("?what\r\n+OK\r\n");
        assertTrue(framer.stopped());
        assertEquals("unexpected reply type '?'", framer.error());
        assertEquals(List.of(), seen);

        framer = new ReplyFramer();
        feed("$?\r\n;4\r\nHell\r\n;0\r\n");
        assertEquals("streamed RESP3 values are not supported", framer.error());
    }

    @Test
    void canBeStoppedFromTheListener() {
        byte[] bytes = "+A\r\n+B\r\n".getBytes(StandardCharsets.US_ASCII);
        framer.feed(ByteBuffer.wrap(bytes), 0, bytes.length, reply -> {
            seen.add(String.valueOf(reply.type()));
            reply.stop();
        });
        assertEquals(List.of("+"), seen);
        assertTrue(framer.stopped());
        assertEquals(null, framer.error());
    }

    // The type byte, the size, and any flags: "$ 5 null".
    private static String expected(String[] reply) {
        String description = reply[0].charAt(0) + " " + reply[0].length();
        return reply[1].isEmpty() ? description : description + " " + reply[1];
    }

    private void feed(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.ISO_8859_1);
        framer.feed(ByteBuffer.wrap(bytes), 0, bytes.length, this::record);
    }

    private void record(ReplyFramer reply) {
        String description = reply.type() + " " + reply.size();
        if (reply.isNull()) description += " null";
        if (reply.isError()) description += " error";
        if (reply.isPush()) description += " push";
        seen.add(description);
    }
}
