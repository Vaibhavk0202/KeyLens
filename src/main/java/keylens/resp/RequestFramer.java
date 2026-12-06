package keylens.resp;

import java.nio.ByteBuffer;

/**
 * Finds where each request ends in a stream of bytes from a client, without copying or changing
 * them. A proxy forwards the original bytes; this only watches them go by.
 *
 * <p>Unlike {@link RespParser}, it never holds a whole request: a 100 MB value streams through
 * while the framer only counts down its length. It keeps just the start of the first
 * {@value #CAPTURED_ARGS} arguments, enough for the command name, a subcommand and the first key.
 *
 * <p>Like Redis, it accepts multibulk requests ({@code *2\r\n$3\r\nGET\r\n$1\r\nk\r\n}) and inline
 * ones ({@code GET k\r\n}), and skips empty lines and {@code *0}, which get no reply. On bytes that
 * aren't RESP it stops for good and reports {@link #failed()}; Redis will answer those with an error.
 */
public final class RequestFramer {

    /** How many leading arguments are kept for the listener. */
    public static final int CAPTURED_ARGS = 3;
    /** How many bytes of each kept argument are stored; the rest is only counted. */
    public static final int CAPTURE_LIMIT = 64;

    /** Told about each complete request, while its captured arguments are still readable. */
    public interface Listener {
        void onRequest(RequestFramer request);
    }

    private enum State { START, COUNT, COUNT_LF, BULK_PREFIX, BULK_LENGTH, BULK_LENGTH_LF, BULK_DATA, BULK_CRLF, INLINE, FAILED }

    private State state = State.START;
    private String error;

    // The number on the current "*" or "$" line.
    private long number;
    private int digits;
    private boolean negative;

    private long argCount;   // arguments in the current request
    private long argsLeft;   // multibulk arguments still to come
    private long bytesLeft;  // bytes of the current bulk argument (or its CRLF) still to come
    private int argIndex;    // which argument is being read
    private boolean inWord;  // inline requests: inside a word

    private final byte[][] captured = new byte[CAPTURED_ARGS][CAPTURE_LIMIT];
    private final int[] capturedLength = new int[CAPTURED_ARGS];
    private final long[] fullLength = new long[CAPTURED_ARGS];

    private long streamOffset;   // bytes fed so far, over all calls
    private long requestStart;   // stream offset where the current request began
    private long requestBytes;   // size of the request just completed

    /**
     * Scans the bytes in {@code buffer} from index {@code from} to {@code to} (exclusive), which
     * continue the stream where the last call stopped. Calls {@code listener} for each request
     * that ends in them. The buffer's position and limit are not used or changed.
     */
    public void feed(ByteBuffer buffer, int from, int to, Listener listener) {
        long base = streamOffset - from; // stream offset of buffer index 0
        streamOffset += to - from;
        int i = from;
        while (i < to) {
            switch (state) {
                case START -> {
                    clearArgs();
                    requestStart = base + i;
                    if (buffer.get(i) == '*') {
                        startNumber();
                        state = State.COUNT;
                        i++;
                    } else {
                        inWord = false;
                        state = State.INLINE; // this byte is the first of the line
                    }
                }
                case COUNT -> {
                    byte b = buffer.get(i++);
                    if (b == '\r') {
                        if (digits == 0) {
                            fail("invalid multibulk length");
                        } else {
                            state = State.COUNT_LF;
                        }
                    } else if (!digit(b)) {
                        fail("invalid multibulk length");
                    }
                }
                case COUNT_LF -> {
                    i++; // like Redis, skip the byte after '\r' without checking it
                    long count = value();
                    if (count <= 0) {
                        state = State.START; // "*0" or "*-1": Redis skips it and sends no reply
                    } else {
                        argCount = count;
                        argsLeft = count;
                        argIndex = 0;
                        state = State.BULK_PREFIX;
                    }
                }
                case BULK_PREFIX -> {
                    byte b = buffer.get(i++);
                    if (b == '$') {
                        startNumber();
                        state = State.BULK_LENGTH;
                    } else {
                        fail("expected '$', got '" + (char) b + "'");
                    }
                }
                case BULK_LENGTH -> {
                    byte b = buffer.get(i++);
                    if (b == '\r') {
                        if (digits == 0 || negative) {
                            fail("invalid bulk length");
                        } else {
                            state = State.BULK_LENGTH_LF;
                        }
                    } else if (!digit(b)) {
                        fail("invalid bulk length");
                    }
                }
                case BULK_LENGTH_LF -> {
                    i++;
                    long length = value();
                    if (argIndex < CAPTURED_ARGS) fullLength[argIndex] = length;
                    if (length == 0) {
                        bytesLeft = 2;
                        state = State.BULK_CRLF;
                    } else {
                        bytesLeft = length;
                        state = State.BULK_DATA;
                    }
                }
                case BULK_DATA -> {
                    int n = (int) Math.min(bytesLeft, to - i);
                    if (argIndex < CAPTURED_ARGS) capture(buffer, i, n);
                    i += n;
                    bytesLeft -= n;
                    if (bytesLeft == 0) {
                        bytesLeft = 2;
                        state = State.BULK_CRLF;
                    }
                }
                case BULK_CRLF -> {
                    int n = (int) Math.min(bytesLeft, to - i);
                    i += n; // Redis doesn't check these two bytes either
                    bytesLeft -= n;
                    if (bytesLeft == 0) {
                        argIndex++;
                        if (--argsLeft == 0) {
                            state = State.START;
                            requestBytes = base + i - requestStart;
                            listener.onRequest(this);
                        } else {
                            state = State.BULK_PREFIX;
                        }
                    }
                }
                case INLINE -> {
                    byte b = buffer.get(i++);
                    if (b == '\n') {
                        state = State.START;
                        requestBytes = base + i - requestStart;
                        if (argCount > 0) listener.onRequest(this); // a blank line is not a request
                    } else if (b == ' ' || b == '\t' || b == '\r' || b == 0x0b || b == 0x0c) {
                        inWord = false;
                    } else {
                        if (!inWord) {
                            inWord = true;
                            argIndex = (int) Math.min(argCount, Integer.MAX_VALUE);
                            argCount++;
                        }
                        if (argIndex < CAPTURED_ARGS) {
                            fullLength[argIndex]++;
                            if (capturedLength[argIndex] < CAPTURE_LIMIT) {
                                captured[argIndex][capturedLength[argIndex]++] = b;
                            }
                        }
                    }
                }
                case FAILED -> i = to;
            }
        }
    }

    /** Arguments in the request just completed. */
    public long argCount() {
        return argCount;
    }

    /** Size in bytes of the request just completed, however many reads it arrived in. */
    public long requestBytes() {
        return requestBytes;
    }

    /** How many bytes of argument {@code index} were kept (at most {@link #CAPTURE_LIMIT}). */
    public int capturedLength(int index) {
        return index < argCount && index < CAPTURED_ARGS ? capturedLength[index] : 0;
    }

    /** Whether argument {@code index} was longer than what was kept. */
    public boolean truncated(int index) {
        return index < argCount && index < CAPTURED_ARGS && fullLength[index] > capturedLength[index];
    }

    /**
     * The kept bytes of argument {@code index}, valid from 0 to {@link #capturedLength(int)}. The
     * array is reused for the next request, so read it during {@link Listener#onRequest} only.
     */
    public byte[] captured(int index) {
        return captured[index];
    }

    /** Whether argument {@code index} is exactly {@code upperCase}, ignoring ASCII case. */
    public boolean argIs(int index, String upperCase) {
        if (index >= argCount || index >= CAPTURED_ARGS || truncated(index)) return false;
        if (capturedLength[index] != upperCase.length()) return false;
        for (int i = 0; i < upperCase.length(); i++) {
            int b = captured[index][i];
            if (b >= 'a' && b <= 'z') b -= 'a' - 'A';
            if (b != upperCase.charAt(i)) return false;
        }
        return true;
    }

    /** Whether the stream stopped making sense as RESP. Nothing more is framed after that. */
    public boolean failed() {
        return state == State.FAILED;
    }

    /** Why framing stopped, or null. */
    public String error() {
        return error;
    }

    private void clearArgs() {
        argCount = 0;
        for (int i = 0; i < CAPTURED_ARGS; i++) {
            capturedLength[i] = 0;
            fullLength[i] = 0;
        }
    }

    private void capture(ByteBuffer buffer, int index, int n) {
        int room = CAPTURE_LIMIT - capturedLength[argIndex];
        int copy = Math.min(room, n);
        if (copy > 0) {
            buffer.get(index, captured[argIndex], capturedLength[argIndex], copy);
            capturedLength[argIndex] += copy;
        }
    }

    private void startNumber() {
        number = 0;
        digits = 0;
        negative = false;
    }

    private boolean digit(byte b) {
        if (b == '-' && digits == 0 && !negative) {
            negative = true;
            return true;
        }
        if (b < '0' || b > '9' || digits == 18) return false;
        number = number * 10 + (b - '0');
        digits++;
        return true;
    }

    private long value() {
        return negative ? -number : number;
    }

    private void fail(String message) {
        error = message;
        state = State.FAILED;
    }
}
