package keylens.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import keylens.toy.ToyRedis;

/** Talks to a real server over TCP, the way redis-cli would. */
class EventLoopServerTest {

    private EventLoopServer server;
    private Thread loop;

    @BeforeEach
    void start() throws IOException {
        ToyRedis redis = new ToyRedis(System::currentTimeMillis);
        server = new EventLoopServer(new InetSocketAddress("127.0.0.1", 0), redis,
                redis::activeExpireCycle, ToyRedis.ACTIVE_EXPIRE_INTERVAL); // wired as in Main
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
    void answersPipelinedCommandsThatArriveInPieces() throws Exception {
        try (Socket socket = connect()) {
            OutputStream out = socket.getOutputStream();
            // Cut in the middle of a value, so the server has to keep its place between reads.
            out.write(ascii("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nva"));
            out.flush();
            Thread.sleep(50);
            out.write(ascii("lue\r\n*2\r\n$3\r\nGET\r\n$3\r\nkey\r\nPING\r\n"));
            out.flush();
            assertReply(socket, "+OK\r\n$5\r\nvalue\r\n+PONG\r\n");
        }
    }

    @Test
    void clientsShareOneKeyspace() throws Exception {
        try (Socket first = connect(); Socket second = connect()) {
            send(first, "SET shared 1\r\n");
            assertReply(first, "+OK\r\n");
            send(second, "INCR shared\r\n");
            assertReply(second, ":2\r\n");
        }
    }

    @Test
    void repliesWithAnErrorThenHangsUpOnBadProtocol() throws Exception {
        try (Socket socket = connect()) {
            send(socket, "*1\r\n:oops\r\n");
            assertReply(socket, "-ERR Protocol error: expected '$', got ':'\r\n");
            assertEquals(-1, socket.getInputStream().read(), "the server should close the connection");
        }
    }

    @Test
    void finishesLargeRepliesAfterTheSocketFillsUp() throws Exception {
        String value = "x".repeat(100_000);
        int gets = 50; // about 5 MB of replies, far more than a socket buffer holds
        try (Socket socket = connect()) {
            // Multibulk, since an inline command can't be longer than 64 KB.
            send(socket, "*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$100000\r\n" + value + "\r\n" + "GET big\r\n".repeat(gets));
            StringBuilder expected = new StringBuilder("+OK\r\n");
            for (int i = 0; i < gets; i++) {
                expected.append("$100000\r\n").append(value).append("\r\n");
            }
            assertReply(socket, expected.toString());
        }
    }

    @Test
    void timerDeletesExpiredKeysWhileNoClientSendsAnything() throws Exception {
        try (Socket socket = connect()) {
            send(socket, "SET temp v PX 50\r\nSET keep v\r\n");
            assertReply(socket, "+OK\r\n+OK\r\n");
            Thread.sleep(500); // room for several timer runs, with no traffic to wake the loop
            // If only incoming commands woke the loop, the timer would run after this reply, not before.
            send(socket, "DBSIZE\r\n");
            assertReply(socket, ":1\r\n");
        }
    }

    @Test
    void keepsServingAfterAClientDisconnectsMidCommand() throws Exception {
        try (Socket quitter = connect()) {
            send(quitter, "*2\r\n$3\r\nGET\r\n$5\r\nhal");
        }
        try (Socket socket = connect()) {
            send(socket, "PING\r\n");
            assertReply(socket, "+PONG\r\n");
        }
    }

    private Socket connect() throws IOException {
        Socket socket = new Socket("127.0.0.1", server.port());
        socket.setSoTimeout(5_000);
        return socket;
    }

    private static void send(Socket socket, String text) throws IOException {
        socket.getOutputStream().write(ascii(text));
        socket.getOutputStream().flush();
    }

    private static void assertReply(Socket socket, String expected) throws IOException {
        byte[] received = socket.getInputStream().readNBytes(expected.length());
        assertEquals(expected, new String(received, StandardCharsets.ISO_8859_1));
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }
}
