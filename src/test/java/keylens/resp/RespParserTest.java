package keylens.resp;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class RespParserTest {

    private static final String SET_THEN_PING =
            "*3\r\n$3\r\nSET\r\n$5\r\nhello\r\n$5\r\nworld\r\n*1\r\n$4\r\nPING\r\n";
    private static final List<List<String>> SET_THEN_PING_WORDS =
            List.of(List.of("SET", "hello", "world"), List.of("PING"));

    @Test
    void parsesOneCommand() {
        assertEquals(List.of(List.of("GET", "foo")), parseAll(new RespParser(), "*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n"));
    }

    @Test
    void returnsPipelinedCommandsOneAtATime() {
        RespParser parser = new RespParser();
        ByteBuffer in = bytes(SET_THEN_PING);
        assertEquals(List.of("SET", "hello", "world"), words(parser.next(in)));
        assertEquals(List.of("PING"), words(parser.next(in)));
        assertNull(parser.next(in));
    }

    @Test
    void sameResultWhereverTheInputIsSplit() {
        for (int split = 0; split <= SET_THEN_PING.length(); split++) {
            RespParser parser = new RespParser();
            List<List<String>> commands = new ArrayList<>(parseAll(parser, SET_THEN_PING.substring(0, split)));
            commands.addAll(parseAll(parser, SET_THEN_PING.substring(split)));
            assertEquals(SET_THEN_PING_WORDS, commands, "split at byte " + split);
        }
    }

    @Test
    void sameResultOneByteAtATime() {
        RespParser parser = new RespParser();
        List<List<String>> commands = new ArrayList<>();
        for (char c : SET_THEN_PING.toCharArray()) {
            commands.addAll(parseAll(parser, String.valueOf(c)));
        }
        assertEquals(SET_THEN_PING_WORDS, commands);
    }

    @Test
    void bulkStringsAreBinarySafe() {
        // The first value contains "\r\n"; only its length prefix says where it ends.
        String input = "*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n*2\r\n$4\r\nECHO\r\n$0\r\n\r\n";
        assertEquals(List.of(List.of("ECHO", "a\r\nb"), List.of("ECHO", "")), parseAll(new RespParser(), input));
    }

    @Test
    void parsesInlineCommands() {
        assertEquals(
                List.of(List.of("PING"), List.of("SET", "a", "b"), List.of("GET", "a")),
                parseAll(new RespParser(), "PING\r\nSET a b\n  GET \t a  \r\n"));
    }

    @Test
    void skipsEmptyLinesAndEmptyArrays() {
        assertEquals(List.of(List.of("PING")), parseAll(new RespParser(), "\r\n\n*0\r\n*-1\r\nPING\r\n"));
    }

    @Test
    void rejectsMalformedInput() {
        assertProtocolError("*abc\r\n", "Protocol error: invalid multibulk length");
        assertProtocolError("*99999999999\r\n", "Protocol error: invalid multibulk length");
        assertProtocolError("*2000000\r\n", "Protocol error: invalid multibulk length");
        assertProtocolError("*1\r\n:3\r\n", "Protocol error: expected '$', got ':'");
        assertProtocolError("*1\r\n$-5\r\n", "Protocol error: invalid bulk length");
        assertProtocolError("*1\r\n$1x\r\n", "Protocol error: invalid bulk length");
        assertProtocolError("*1\r\n$3\r\nGETX\r\n", "Protocol error: expected CRLF after bulk data");
    }

    @Test
    void rejectsHugeInlineRequests() {
        assertProtocolError("x".repeat(RespParser.MAX_INLINE_LENGTH + 1), "Protocol error: too big inline request");
    }

    private static List<List<String>> parseAll(RespParser parser, String input) {
        ByteBuffer in = bytes(input);
        List<List<String>> commands = new ArrayList<>();
        byte[][] command;
        while ((command = parser.next(in)) != null) {
            commands.add(words(command));
        }
        assertFalse(in.hasRemaining(), "the parser must consume all of its input");
        return commands;
    }

    private static void assertProtocolError(String input, String message) {
        RespProtocolException e = assertThrows(RespProtocolException.class, () -> parseAll(new RespParser(), input));
        assertEquals(message, e.getMessage());
    }

    private static List<String> words(byte[][] command) {
        List<String> words = new ArrayList<>();
        for (byte[] arg : command) {
            words.add(new String(arg, StandardCharsets.ISO_8859_1));
        }
        return words;
    }

    private static ByteBuffer bytes(String text) {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.ISO_8859_1));
    }
}
