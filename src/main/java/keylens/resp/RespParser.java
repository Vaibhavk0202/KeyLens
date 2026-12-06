package keylens.resp;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Incremental parser for client requests in RESP2.
 *
 * <p>Feed it whatever bytes have arrived. It returns one complete command at a time and keeps its
 * place when a command is split across reads, so no byte is ever parsed twice. It consumes every
 * byte it is given, which lets all connections share one read buffer.
 *
 * <p>Two request forms are accepted, as in Redis: multibulk ({@code *2\r\n$3\r\nGET\r\n$1\r\nk\r\n}),
 * which redis-cli and client libraries send, and inline ({@code GET k\r\n}), which is what you type
 * into telnet or nc.
 */
public final class RespParser {

    /** Same limit as Redis. */
    public static final int MAX_ARGS = 1024 * 1024;
    /** Redis allows 512 MB; 64 MB is plenty for this project. */
    public static final int MAX_BULK_LENGTH = 64 * 1024 * 1024;
    /** Same limit as Redis (PROTO_INLINE_MAX_SIZE). */
    public static final int MAX_INLINE_LENGTH = 64 * 1024;

    private enum State { START, ARRAY_LENGTH, BULK_PREFIX, BULK_LENGTH, BULK_DATA, BULK_CR, BULK_LF, INLINE }

    private State state = State.START;

    // The length line being read, such as "123\r\n".
    private long number;
    private boolean negative;
    private boolean sawDigit;
    private boolean sawCr;

    // The multibulk command being assembled.
    private byte[][] args;
    private int argIndex;
    private byte[] bulk;
    private int bulkFilled;

    // The inline command being assembled.
    private byte[] inline = new byte[128];
    private int inlineLength;

    /**
     * Returns the next complete command, or {@code null} once {@code in} is used up without completing
     * one. Call it in a loop until it returns {@code null}.
     *
     * @throws RespProtocolException if the bytes are not valid RESP
     */
    public byte[][] next(ByteBuffer in) {
        while (in.hasRemaining()) {
            switch (state) {
                case START -> {
                    byte b = in.get();
                    if (b == '*') {
                        startLength();
                        state = State.ARRAY_LENGTH;
                    } else {
                        inlineLength = 0;
                        state = State.INLINE;
                        if (appendInline(b)) {
                            byte[][] command = finishInline();
                            if (command != null) return command;
                        }
                    }
                }
                case ARRAY_LENGTH -> {
                    if (!readLength(in, "invalid multibulk length")) return null;
                    if (number > MAX_ARGS) throw error("invalid multibulk length");
                    if (number <= 0) {
                        state = State.START; // "*0" and "*-1": Redis ignores empty commands
                    } else {
                        args = new byte[(int) number][];
                        argIndex = 0;
                        state = State.BULK_PREFIX;
                    }
                }
                case BULK_PREFIX -> {
                    byte b = in.get();
                    if (b != '$') throw error("expected '$', got '" + printable(b) + "'");
                    startLength();
                    state = State.BULK_LENGTH;
                }
                case BULK_LENGTH -> {
                    if (!readLength(in, "invalid bulk length")) return null;
                    if (number < 0 || number > MAX_BULK_LENGTH) throw error("invalid bulk length");
                    bulk = new byte[(int) number];
                    bulkFilled = 0;
                    state = bulk.length == 0 ? State.BULK_CR : State.BULK_DATA;
                }
                case BULK_DATA -> {
                    int n = Math.min(in.remaining(), bulk.length - bulkFilled);
                    in.get(bulk, bulkFilled, n);
                    bulkFilled += n;
                    if (bulkFilled == bulk.length) state = State.BULK_CR;
                }
                case BULK_CR -> {
                    if (in.get() != '\r') throw error("expected CRLF after bulk data");
                    state = State.BULK_LF;
                }
                case BULK_LF -> {
                    if (in.get() != '\n') throw error("expected CRLF after bulk data");
                    args[argIndex++] = bulk;
                    bulk = null;
                    if (argIndex < args.length) {
                        state = State.BULK_PREFIX;
                    } else {
                        byte[][] command = args;
                        args = null;
                        state = State.START;
                        return command;
                    }
                }
                case INLINE -> {
                    if (appendInline(in.get())) {
                        byte[][] command = finishInline();
                        if (command != null) return command;
                    }
                }
            }
        }
        return null;
    }

    private void startLength() {
        number = 0;
        negative = false;
        sawDigit = false;
        sawCr = false;
    }

    /** Reads the rest of a length line. Returns true once its "\r\n" has been read. */
    private boolean readLength(ByteBuffer in, String problem) {
        while (in.hasRemaining()) {
            byte b = in.get();
            if (sawCr) {
                if (b != '\n' || !sawDigit) throw error(problem);
                if (negative) number = -number;
                return true;
            }
            if (b == '\r') {
                sawCr = true;
            } else if (b == '-' && !sawDigit && !negative) {
                negative = true;
            } else if (b >= '0' && b <= '9') {
                sawDigit = true;
                number = number * 10 + (b - '0');
                if (number > Integer.MAX_VALUE) throw error(problem);
            } else {
                throw error(problem);
            }
        }
        return false;
    }

    /** Adds one byte to the inline line. Returns true when the line is complete. */
    private boolean appendInline(byte b) {
        if (b == '\n') return true;
        if (inlineLength == MAX_INLINE_LENGTH) throw error("too big inline request");
        if (inlineLength == inline.length) {
            inline = Arrays.copyOf(inline, Math.min(inline.length * 2, MAX_INLINE_LENGTH));
        }
        inline[inlineLength++] = b;
        return false;
    }

    /** Splits the finished inline line on spaces and tabs. Returns null for an empty line. */
    private byte[][] finishInline() {
        state = State.START;
        int end = inlineLength;
        if (end > 0 && inline[end - 1] == '\r') end--;
        List<byte[]> words = new ArrayList<>();
        int i = 0;
        while (i < end) {
            while (i < end && isBlank(inline[i])) i++;
            int start = i;
            while (i < end && !isBlank(inline[i])) i++;
            if (i > start) words.add(Arrays.copyOfRange(inline, start, i));
        }
        return words.isEmpty() ? null : words.toArray(new byte[0][]);
    }

    private static boolean isBlank(byte b) {
        return b == ' ' || b == '\t';
    }

    private static String printable(byte b) {
        return b >= 0x20 && b < 0x7f ? String.valueOf((char) b) : String.format("\\x%02x", b & 0xff);
    }

    private static RespProtocolException error(String problem) {
        return new RespProtocolException("Protocol error: " + problem);
    }
}
