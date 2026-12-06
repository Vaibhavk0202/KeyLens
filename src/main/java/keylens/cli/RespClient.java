package keylens.cli;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * A blocking RESP2 client: sends one command, then waits for its reply.
 *
 * <p>Replies come back as plain Java values: {@link SimpleString}, {@link ErrorReply}, {@code Long},
 * {@code byte[]} for bulk strings, {@code List<Object>} for arrays, and {@code null} for nil.
 */
public final class RespClient implements AutoCloseable {

    /** A simple-string reply, such as {@code +OK}. */
    public record SimpleString(String text) {
    }

    /** An error reply, such as {@code -ERR syntax error}. */
    public record ErrorReply(String message) {
    }

    private final Socket socket;
    private final InputStream in;
    private final OutputStream out;

    public RespClient(String host, int port) throws IOException {
        socket = new Socket(host, port);
        socket.setTcpNoDelay(true);
        in = new BufferedInputStream(socket.getInputStream());
        out = socket.getOutputStream();
    }

    /** Sends one command, its words encoded as UTF-8, and returns the reply. */
    public Object call(List<String> words) throws IOException {
        ByteArrayOutputStream request = new ByteArrayOutputStream();
        writeAscii(request, "*" + words.size() + "\r\n");
        for (String word : words) {
            byte[] bytes = word.getBytes(StandardCharsets.UTF_8);
            writeAscii(request, "$" + bytes.length + "\r\n");
            request.write(bytes);
            writeAscii(request, "\r\n");
        }
        request.writeTo(out);
        out.flush();
        return readReply();
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }

    private Object readReply() throws IOException {
        int type = in.read();
        if (type == -1) throw new EOFException("the server closed the connection");
        String line = readLine();
        return switch (type) {
            case '+' -> new SimpleString(line);
            case '-' -> new ErrorReply(line);
            case ':' -> parseNumber(line);
            case '$' -> readBulk(parseLength(line));
            case '*' -> readArray(parseLength(line));
            default -> throw new IOException("unexpected reply type '" + (char) type + "'");
        };
    }

    private static long parseNumber(String line) throws IOException {
        try {
            return Long.parseLong(line);
        } catch (NumberFormatException e) {
            throw new IOException("expected a number in the reply, got '" + line + "'");
        }
    }

    // A bulk string or array length; -1 means nil.
    private static int parseLength(String line) throws IOException {
        long length = parseNumber(line);
        if (length < -1 || length > Integer.MAX_VALUE) throw new IOException("bad length in the reply: " + length);
        return (int) length;
    }

    private byte[] readBulk(int length) throws IOException {
        if (length < 0) return null;
        byte[] data = in.readNBytes(length);
        if (data.length < length) throw new EOFException("the server closed the connection");
        if (!readLine().isEmpty()) throw new IOException("expected CRLF after bulk data");
        return data;
    }

    private List<Object> readArray(int count) throws IOException {
        if (count < 0) return null;
        List<Object> items = new ArrayList<>(Math.min(count, 1024));
        for (int i = 0; i < count; i++) {
            items.add(readReply());
        }
        return items;
    }

    // Reads up to "\n" and drops the "\r" before it.
    private String readLine() throws IOException {
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != '\n') {
            if (b == -1) throw new EOFException("the server closed the connection");
            line.write(b);
        }
        byte[] bytes = line.toByteArray();
        int length = bytes.length > 0 && bytes[bytes.length - 1] == '\r' ? bytes.length - 1 : bytes.length;
        return new String(bytes, 0, length, StandardCharsets.UTF_8);
    }

    private static void writeAscii(ByteArrayOutputStream target, String text) {
        target.writeBytes(text.getBytes(StandardCharsets.US_ASCII));
    }
}
