package keylens.cli;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import keylens.server.EventLoopServer;
import keylens.toy.ToyRedis;

@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD) // a stuck socket read can't hang the build
class CliTest {

    private final ByteArrayOutputStream out = new ByteArrayOutputStream();
    private final ByteArrayOutputStream err = new ByteArrayOutputStream();

    @Test
    void splitsTypedLinesLikeRedisCli() {
        assertEquals(List.of("SET", "greeting", "hello world"), Cli.split("SET greeting \"hello world\""));
        assertEquals(List.of("GET", "key"), Cli.split("  GET \t key  "));
        assertEquals(List.of("ECHO", "it's"), Cli.split("ECHO 'it\\'s'"));
        assertEquals(List.of("ECHO", "a\\nb"), Cli.split("ECHO 'a\\nb'"), "single quotes keep backslashes");
        assertEquals(List.of("ECHO", "a\"b\n\t\\"), Cli.split("ECHO \"a\\\"b\\n\\t\\\\\""));
        assertEquals(List.of("ECHO", ""), Cli.split("ECHO \"\""));
        assertEquals(List.of("ECHO", "abcd ef"), Cli.split("ECHO ab\"cd ef\""));
        assertEquals(List.of(), Cli.split("   "));
    }

    @Test
    void rejectsUnbalancedQuotes() {
        assertThrows(IllegalArgumentException.class, () -> Cli.split("GET \"key"));
        assertThrows(IllegalArgumentException.class, () -> Cli.split("GET 'key"));
        assertThrows(IllegalArgumentException.class, () -> Cli.split("GET \"a\"b"));
        assertThrows(IllegalArgumentException.class, () -> Cli.split("GET \"ends with a backslash\\"));
    }

    @Test
    void formatsRepliesLikeRedisCli() {
        assertEquals("OK", Cli.format(new RespClient.SimpleString("OK")));
        assertEquals("(error) ERR syntax error", Cli.format(new RespClient.ErrorReply("ERR syntax error")));
        assertEquals("(integer) -42", Cli.format(-42L));
        assertEquals("(nil)", Cli.format(null));
        assertEquals("\"hello world\"", Cli.format(bytes("hello world")));
        assertEquals("(empty array)", Cli.format(List.of()));
    }

    @Test
    void escapesBytesThatAreNotPrintable() {
        byte[] value = {'a', '"', '\\', '\n', '\r', '\t', 7, '\b', 0, 0x7f, (byte) 0xe2};
        // ~ stands for a backslash, to keep the expected text readable.
        assertEquals("\"a~\"~~~n~r~t~a~b~x00~x7f~xe2\"".replace('~', '\\'), Cli.format(value));
    }

    @Test
    void numbersAndIndentsNestedArrays() {
        Object reply = List.of(Arrays.asList(bytes("a"), null), bytes("c"));
        assertEquals("1) 1) \"a\"\n   2) (nil)\n2) \"c\"", Cli.format(reply));
    }

    @Test
    void rightAlignsIndexesInLongArrays() {
        List<Long> items = LongStream.rangeClosed(1, 10).boxed().toList();
        String[] lines = Cli.format(items).split("\n");
        assertEquals(10, lines.length);
        assertEquals(" 1) (integer) 1", lines[0]);
        assertEquals("10) (integer) 10", lines[9]);
    }

    @Test
    void explainsWhenNoServerIsListening() throws IOException {
        int port;
        try (ServerSocket closed = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            port = closed.getLocalPort();
        }
        assertEquals(1, run("-p", String.valueOf(port), "PING"));
        assertEquals("Could not connect to 127.0.0.1:" + port + ". Is the server running?\n", text(err));
    }

    @Test
    void rejectsBadArguments() {
        assertEquals(2, run("-p"));
        assertEquals(2, run("-p", "six"));
        assertEquals(2, run("-p", "70000"));
        assertEquals((Cli.USAGE + "\n").repeat(3), text(err));
    }

    @Nested
    class WithARunningServer {

        private EventLoopServer server;
        private Thread loop;

        @BeforeEach
        void start() throws IOException {
            server = new EventLoopServer(new InetSocketAddress("127.0.0.1", 0), new ToyRedis(System::currentTimeMillis));
            loop = new Thread(() -> {
                try {
                    server.run();
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }, "event-loop");
            loop.start();
        }

        @AfterEach
        void stop() throws InterruptedException {
            server.close();
            loop.join(5_000);
        }

        @Test
        void runsTypedCommandsUntilQuit() throws IOException {
            String typed = """
                    PING
                    SET greeting "hello world"
                    GET greeting

                    EXISTS greeting
                    GET missing
                    GET "unclosed
                    FLY away
                    quit
                    PING
                    """;
            assertEquals(0, runWithInput(typed, "-p", String.valueOf(server.port())));
            assertEquals("""
                    > PONG
                    > OK
                    > "hello world"
                    > > (integer) 1
                    > (nil)
                    > Invalid argument(s)
                    > (error) ERR unknown command 'FLY', with args beginning with: 'away'\s
                    >\s""".replace(">", "127.0.0.1:" + server.port() + ">"), text(out));
            assertEquals("", text(err));
        }

        @Test
        void runsOneCommandFromTheArguments() throws IOException {
            String port = String.valueOf(server.port());
            assertEquals(0, run("-p", port, "SET", "greeting", "hello world"));
            assertEquals(0, run("-h", "127.0.0.1", "-p", port, "GET", "greeting"));
            assertEquals("OK\n\"hello world\"\n", text(out));
        }
    }

    private int run(String... args) {
        return runWithInput("", args);
    }

    private int runWithInput(String typed, String... args) {
        return Cli.run(args, new ByteArrayInputStream(bytes(typed)),
                new PrintStream(out, true, StandardCharsets.UTF_8), new PrintStream(err, true, StandardCharsets.UTF_8));
    }

    // What was printed, with Windows line endings turned into "\n" so the tests pass on any OS.
    private static String text(ByteArrayOutputStream printed) {
        return printed.toString(StandardCharsets.UTF_8).replace(System.lineSeparator(), "\n");
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
