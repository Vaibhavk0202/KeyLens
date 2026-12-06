package keylens.resp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import keylens.testing.CapturingChannel;

class ReplyWriterTest {

    @Test
    void encodesEveryReplyType() throws IOException {
        ReplyWriter replies = new ReplyWriter(8); // deliberately tiny, so the buffer has to grow
        replies.ok();
        replies.pong();
        replies.simpleString("QUEUED");
        replies.error("ERR boom");
        replies.integer(0);
        replies.integer(-42);
        replies.integer(Long.MIN_VALUE);
        replies.integer(Long.MAX_VALUE);
        replies.bulk(ascii("hello"));
        replies.bulk(new byte[0]);
        replies.nullBulk();
        replies.arrayHeader(2);
        assertEquals(
                "+OK\r\n+PONG\r\n+QUEUED\r\n-ERR boom\r\n:0\r\n:-42\r\n:-9223372036854775808\r\n"
                        + ":9223372036854775807\r\n$5\r\nhello\r\n$0\r\n\r\n$-1\r\n*2\r\n",
                CapturingChannel.drain(replies));
    }

    @Test
    void lineBreaksInsideErrorsBecomeSpaces() throws IOException {
        ReplyWriter replies = new ReplyWriter(64);
        replies.error("ERR bad\r\nthing");
        assertEquals("-ERR bad  thing\r\n", CapturingChannel.drain(replies));
    }

    @Test
    void keepsWhatTheSocketCouldNotTake() throws IOException {
        ReplyWriter replies = new ReplyWriter(64);
        replies.bulk(ascii("abcdefghij")); // 17 bytes on the wire
        CapturingChannel slowSocket = new CapturingChannel(5);
        assertFalse(replies.writeTo(slowSocket));
        assertEquals(12, replies.pending());
        while (!replies.writeTo(slowSocket)) {
            // keep writing, as the event loop does when the socket drains
        }
        assertEquals("$10\r\nabcdefghij\r\n", slowSocket.received());
        assertEquals(0, replies.pending());
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }
}
