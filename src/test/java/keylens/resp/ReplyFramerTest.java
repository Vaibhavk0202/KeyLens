package keylens.resp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReplyFramerTest {

    // One reply of each kind, then what the framer should notice about it: its type, its length
    // (items, pairs for a map, or bytes for a string), the nils inside it, and any flags.
    private static final List<String[]> REPLIES = List.of(
            new String[] {"+OK\r\n", "+ 0 0"},
            new String[] {"-ERR unknown command\r\n", "- 0 0 error"},
            new String[] {":42\r\n", ": 0 0"},
            new String[] {"$12\r\nhello\r\nworld\r\n", "$ 12 0"}, // a value may contain CRLF
            new String[] {"$0\r\n\r\n", "$ 0 0"},
            new String[] {"$-1\r\n", "$ -1 0 null"},
            new String[] {"*-1\r\n", "* -1 0 null"},
            new String[] {"*0\r\n", "* 0 0"},
            new String[] {"*2\r\n*2\r\n:1\r\n$-1\r\n*0\r\n", "* 2 1"}, // a nil inside doesn't make the reply nil
            new String[] {"*4\r\n$1\r\na\r\n$-1\r\n*-1\r\n$1\r\nb\r\n", "* 4 2"}, // MGET with two keys missing
            // RESP3
            new String[] {"_\r\n", "_ -1 0 null"},
            new String[] {"#t\r\n", "# 0 0"},
            new String[] {",3.14\r\n", ", 0 0"},
            new String[] {"(12345678901234567890\r\n", "( 0 0"},
            new String[] {"!9\r\nERR oops!\r\n", "! 9 0 error"},
            new String[] {"=8\r\ntxt:abcd\r\n", "= 8 0"},
            new String[] {"%2\r\n+a\r\n:1\r\n+b\r\n*1\r\n:2\r\n", "% 2 0"},
            new String[] {"~2\r\n+a\r\n+b\r\n", "~ 2 0"},
            new String[] {"*3\r\n$1\r\na\r\n_\r\n$1\r\nb\r\n", "* 3 1"},
            new String[] {">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n", "> 2 0 push"},
            // Attributes describe the value after them, which is the reply.
            new String[] {"|1\r\n+ttl\r\n:3600\r\n$2\r\nok\r\n", "$ 2 0"},
            new String[] {"|1\r\n+ttl\r\n*1\r\n$-1\r\n|0\r\n_\r\n", "_ -1 0 null"},
            new String[] {"*2\r\n|1\r\n+a\r\n$-1\r\n:1\r\n$-1\r\n", "* 2 1"});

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
        assertEquals(List.of("$ " + bulk.length() + " " + value.length() + " 0", "+ 5 0 0"), seen);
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

    // The type byte, the size in bytes, the length, the nils inside, and any flags: "$ 7 1 0".
    private static String expected(String[] reply) {
        String[] notice = reply[1].split(" ", 2);
        return notice[0] + " " + reply[0].length() + " " + notice[1];
    }

    private void feed(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.ISO_8859_1);
        framer.feed(ByteBuffer.wrap(bytes), 0, bytes.length, this::record);
    }

    private void record(ReplyFramer reply) {
        String description = reply.type() + " " + reply.size() + " " + reply.length() + " " + reply.nilItems();
        if (reply.isNull()) description += " null";
        if (reply.isError()) description += " error";
        if (reply.isPush()) description += " push";
        seen.add(description);
    }
}
