package keylens.analytics;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

/**
 * The layout of one record in a {@link RecordRing}: what the event loop knows about a request
 * once its reply is complete. Every record has the same size, so writing one takes a few stores
 * and a copy of the key's first bytes, and allocates nothing.
 *
 * <pre>
 * offset  size  field
 *      0     8  when the reply was complete (System.nanoTime)
 *      8     8  latency: from the end of the request to the end of its reply, in nanoseconds
 *     16     8  reply size in bytes
 *     24     4  command id, from the CommandTable
 *     28     4  request size in bytes (capped)
 *     32     4  reply length: items in an array, set or map, bytes in a string, -1 for nil
 *     36     4  nil values inside the reply, such as MGET's missing keys
 *     40     1  reply type: its first byte, such as '$' or '*'
 *     41     1  flags: ERROR, NIL, HAS_KEY, KEY_TRUNCATED
 *     42     1  bytes of the key kept, at most 64
 *     64    64  the key's first bytes
 * </pre>
 */
public final class RequestRecord {

    public static final int SIZE = 128;
    public static final int MAX_KEY_BYTES = 64;

    /** The reply was an error. */
    public static final int ERROR = 1;
    /** The reply was nil. */
    public static final int NIL = 2;
    /** The command has a key, kept in the record. */
    public static final int HAS_KEY = 4;
    /** The key was longer than {@link #MAX_KEY_BYTES}, so only its start is kept. */
    public static final int KEY_TRUNCATED = 8;

    private static final int END_NANOS = 0;
    private static final int LATENCY = 8;
    private static final int REPLY_BYTES = 16;
    private static final int COMMAND = 24;
    private static final int REQUEST_BYTES = 28;
    private static final int REPLY_LENGTH = 32;
    private static final int NIL_ITEMS = 36;
    private static final int REPLY_TYPE = 40;
    private static final int FLAGS = 41;
    private static final int KEY_LENGTH = 42;
    /** Where the key's bytes start, relative to the record. */
    public static final int KEY = 64;

    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());
    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.nativeOrder());

    private RequestRecord() {
    }

    /** Writes everything but the key's bytes, which the caller copies to {@code at + KEY}. */
    public static void write(byte[] b, int at, long endNanos, long latencyNanos, long replyBytes, int command,
            long requestBytes, long replyLength, long nilItems, char replyType, int flags, int keyLength) {
        LONG.set(b, at + END_NANOS, endNanos);
        LONG.set(b, at + LATENCY, latencyNanos);
        LONG.set(b, at + REPLY_BYTES, replyBytes);
        INT.set(b, at + COMMAND, command);
        INT.set(b, at + REQUEST_BYTES, (int) Math.min(requestBytes, Integer.MAX_VALUE));
        INT.set(b, at + REPLY_LENGTH, (int) Math.max(Math.min(replyLength, Integer.MAX_VALUE), -1));
        INT.set(b, at + NIL_ITEMS, (int) Math.min(nilItems, Integer.MAX_VALUE));
        b[at + REPLY_TYPE] = (byte) replyType;
        b[at + FLAGS] = (byte) flags;
        b[at + KEY_LENGTH] = (byte) keyLength;
    }

    public static long endNanos(byte[] b, int at) {
        return (long) LONG.get(b, at + END_NANOS);
    }

    public static long latencyNanos(byte[] b, int at) {
        return (long) LONG.get(b, at + LATENCY);
    }

    public static long replyBytes(byte[] b, int at) {
        return (long) LONG.get(b, at + REPLY_BYTES);
    }

    public static int command(byte[] b, int at) {
        return (int) INT.get(b, at + COMMAND);
    }

    public static int requestBytes(byte[] b, int at) {
        return (int) INT.get(b, at + REQUEST_BYTES);
    }

    public static int replyLength(byte[] b, int at) {
        return (int) INT.get(b, at + REPLY_LENGTH);
    }

    public static int nilItems(byte[] b, int at) {
        return (int) INT.get(b, at + NIL_ITEMS);
    }

    public static char replyType(byte[] b, int at) {
        return (char) (b[at + REPLY_TYPE] & 0xff);
    }

    public static int flags(byte[] b, int at) {
        return b[at + FLAGS] & 0xff;
    }

    public static int keyLength(byte[] b, int at) {
        return b[at + KEY_LENGTH] & 0xff;
    }
}
