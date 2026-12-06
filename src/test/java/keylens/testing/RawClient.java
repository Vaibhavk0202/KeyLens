package keylens.testing;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import keylens.resp.ReplyFramer;

/**
 * A test client that sends RESP and reads each reply back as its exact bytes, so replies from two
 * servers can be compared byte for byte. Replies are returned as ISO-8859-1 strings, one char per
 * byte, which keeps assertion messages readable.
 */
public final class RawClient implements AutoCloseable {

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;
    private final ReplyFramer framer = new ReplyFramer();
    private final ByteBuffer oneByte = ByteBuffer.allocate(1);
    private boolean replyDone;
    private final ReplyFramer.Listener onReply = reply -> replyDone = true;

    public RawClient(int port) throws IOException {
        socket = new Socket("127.0.0.1", port);
        socket.setSoTimeout(5_000);
        socket.setTcpNoDelay(true);
        in = new BufferedInputStream(socket.getInputStream(), 64 * 1024);
        out = socket.getOutputStream();
    }

    /** Sends one command as a RESP array of bulk strings. */
    public void send(String... words) throws IOException {
        sendRaw(encode(List.of(words)));
    }

    public void sendRaw(byte[] bytes) throws IOException {
        out.write(bytes);
        out.flush();
    }

    public void sendRaw(String text) throws IOException {
        sendRaw(text.getBytes(StandardCharsets.ISO_8859_1));
    }

    /** Sends a command and returns its reply. */
    public String call(String... words) throws IOException {
        send(words);
        return reply();
    }

    /** Reads the next reply, or push message, and returns its bytes. */
    public String reply() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        replyDone = false;
        while (!replyDone) {
            int b = in.read();
            if (b == -1) throw new EOFException("connection closed after " + bytes.size() + " bytes of a reply");
            bytes.write(b);
            oneByte.put(0, (byte) b);
            framer.feed(oneByte, 0, 1, onReply);
            if (framer.error() != null) throw new IOException("not a reply: " + framer.error());
        }
        return bytes.toString(StandardCharsets.ISO_8859_1);
    }

    /** Whether the server closed the connection, waiting up to the socket timeout for it to happen. */
    public boolean closedByPeer() throws IOException {
        try {
            return in.read() == -1;
        } catch (SocketTimeoutException e) {
            return false;
        }
    }

    /** Whether nothing arrives, and the connection stays open, for {@code millis}. */
    public boolean quietFor(int millis) throws IOException {
        socket.setSoTimeout(millis);
        try {
            in.read();
            return false; // a byte arrived, or the connection closed
        } catch (SocketTimeoutException e) {
            return true;
        } finally {
            socket.setSoTimeout(5_000);
        }
    }

    public void shutdownOutput() throws IOException {
        socket.shutdownOutput();
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }

    /** Encodes a command as a RESP array of bulk strings, in UTF-8. */
    public static byte[] encode(List<String> words) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bytes.writeBytes(("*" + words.size() + "\r\n").getBytes(StandardCharsets.US_ASCII));
        for (String word : words) {
            byte[] data = word.getBytes(StandardCharsets.UTF_8);
            bytes.writeBytes(("$" + data.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
            bytes.writeBytes(data);
            bytes.writeBytes("\r\n".getBytes(StandardCharsets.US_ASCII));
        }
        return bytes.toByteArray();
    }
}
