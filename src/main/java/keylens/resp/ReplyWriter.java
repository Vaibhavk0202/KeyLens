package keylens.resp;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;

/**
 * Collects RESP2 replies for one connection until they are written to its socket.
 *
 * <p>Replies to a whole batch of pipelined commands pile up here, so the event loop can send them
 * with one write. Frequent replies are pre-encoded, so writing them is a plain copy. Text in simple
 * strings and errors is written one byte per char (ISO-8859-1), so raw client bytes decoded that way
 * come back out unchanged.
 */
public final class ReplyWriter {

    private static final byte[] OK = ascii("+OK\r\n");
    private static final byte[] PONG = ascii("+PONG\r\n");
    private static final byte[] NULL_BULK = ascii("$-1\r\n");

    private ByteBuffer buffer;

    public ReplyWriter(int initialCapacity) {
        buffer = ByteBuffer.allocate(initialCapacity);
    }

    public void ok() {
        put(OK);
    }

    public void pong() {
        put(PONG);
    }

    public void nullBulk() {
        put(NULL_BULK);
    }

    public void simpleString(String text) {
        ensure(text.length() + 3);
        buffer.put((byte) '+');
        putLine(text);
    }

    /** {@code message} starts with the error code, as in Redis: "ERR syntax error". */
    public void error(String message) {
        ensure(message.length() + 3);
        buffer.put((byte) '-');
        putLine(message);
    }

    public void integer(long value) {
        ensure(23);
        buffer.put((byte) ':');
        putLong(value);
        putCrlf();
    }

    public void bulk(byte[] value) {
        ensure(value.length + 15);
        buffer.put((byte) '$');
        putLong(value.length);
        putCrlf();
        buffer.put(value);
        putCrlf();
    }

    public void arrayHeader(int count) {
        ensure(15);
        buffer.put((byte) '*');
        putLong(count);
        putCrlf();
    }

    /** Number of bytes waiting to be written. */
    public int pending() {
        return buffer.position();
    }

    /**
     * Writes as much as the channel accepts right now; the rest waits for the next call.
     *
     * @return true if everything was written
     */
    public boolean writeTo(WritableByteChannel channel) throws IOException {
        buffer.flip();
        try {
            channel.write(buffer);
            return !buffer.hasRemaining();
        } finally {
            buffer.compact();
        }
    }

    private void put(byte[] bytes) {
        ensure(bytes.length);
        buffer.put(bytes);
    }

    // CR and LF inside the text become spaces, so the reply stays on one line.
    private void putLine(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            buffer.put(c == '\r' || c == '\n' ? (byte) ' ' : (byte) c);
        }
        putCrlf();
    }

    private void putCrlf() {
        buffer.put((byte) '\r');
        buffer.put((byte) '\n');
    }

    // Writes the decimal digits of value without creating a String.
    private void putLong(long value) {
        if (value == Long.MIN_VALUE) {
            buffer.put(ascii(Long.toString(value)));
            return;
        }
        if (value < 0) {
            buffer.put((byte) '-');
            value = -value;
        }
        int start = buffer.position();
        do {
            buffer.put((byte) ('0' + value % 10));
            value /= 10;
        } while (value > 0);
        for (int end = buffer.position() - 1; start < end; start++, end--) { // digits came out backwards
            byte b = buffer.get(start);
            buffer.put(start, buffer.get(end));
            buffer.put(end, b);
        }
    }

    private void ensure(int extra) {
        if (buffer.remaining() >= extra) return;
        ByteBuffer bigger = ByteBuffer.allocate(Math.max(buffer.capacity() * 2, buffer.position() + extra));
        buffer.flip();
        bigger.put(buffer);
        buffer = bigger;
    }

    private static byte[] ascii(String text) {
        return text.getBytes(StandardCharsets.US_ASCII);
    }
}
