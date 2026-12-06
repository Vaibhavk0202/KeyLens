package keylens.resp;

import java.nio.ByteBuffer;

/**
 * Finds where each reply ends in a stream of bytes from Redis, without copying or changing them.
 * It understands RESP2 and the RESP3 types Redis sends after {@code HELLO 3}, including push
 * messages, which arrive on their own rather than as the reply to a request.
 *
 * <p>Nesting needs no stack, just one counter: how many values are still needed to finish the
 * current reply. An array of n items turns one needed value into n, a map of n pairs into 2n, and
 * the reply is complete when the count reaches zero. A bulk string of any size is skipped by
 * counting down its length, never scanned.
 */
public final class ReplyFramer {

    /** Told about each complete reply. */
    public interface Listener {
        void onReply(ReplyFramer reply);
    }

    private enum State { TYPE, LINE, NUMBER, NUMBER_LF, DATA, STOPPED }

    private State state = State.TYPE;
    private String error;

    private byte type;         // type byte of the value being read
    private boolean topValue;  // whether that value is the reply itself rather than a part of it
    private long attributeEnd; // inside an attribute's pairs: the count of needed values where they end; else 0
    private long number;
    private int digits;
    private boolean negative;
    private long bytesLeft;    // bulk data plus its CRLF still to come
    private long needed;       // values still needed to finish the current reply; 0 between replies

    private byte replyType;
    private boolean replyIsNull;
    private long replySize;
    private long replyLength;  // items in a top-level aggregate, or bytes in a top-level string
    private long nilItems;     // nil values inside the reply

    /**
     * Scans the bytes in {@code buffer} from index {@code from} to {@code to} (exclusive), which
     * continue the stream where the last call stopped, and calls {@code listener} for each reply
     * that ends in them. The buffer's position and limit are not used or changed.
     */
    public void feed(ByteBuffer buffer, int from, int to, Listener listener) {
        int i = from;
        while (i < to) {
            switch (state) {
                case TYPE -> {
                    byte b = buffer.get(i++);
                    if (needed == 0) { // a new reply
                        topValue = true;
                        replyIsNull = false;
                        replySize = 0;
                        replyLength = 0;
                        nilItems = 0;
                        attributeEnd = 0;
                        needed = 1;
                    } else if (needed == attributeEnd) {
                        // An attribute's pairs are done, and this is the value they describe. If the
                        // attribute came first in the reply, this value is the reply.
                        topValue = attributeEnd == 1;
                        attributeEnd = 0;
                    } else {
                        topValue = false;
                    }
                    if (topValue) replyType = b;
                    replySize++;
                    type = b;
                    switch (b) {
                        case '+', '-', ':', ',', '(', '#' -> state = State.LINE;
                        case '_' -> { // the RESP3 null
                            if (topValue) {
                                replyIsNull = true;
                                replyLength = -1;
                            } else if (attributeEnd == 0) {
                                nilItems++;
                            }
                            state = State.LINE;
                        }
                        case '$', '!', '=', '*', '%', '~', '>', '|' -> {
                            number = 0;
                            digits = 0;
                            negative = false;
                            state = State.NUMBER;
                        }
                        default -> fail("unexpected reply type '" + (char) b + "'");
                    }
                }
                case LINE -> {
                    int start = i;
                    while (i < to && buffer.get(i) != '\n') i++;
                    if (i < to) {
                        i++; // the '\n'
                        replySize += i - start;
                        valueDone(listener);
                    } else {
                        replySize += i - start;
                    }
                }
                case NUMBER -> {
                    byte b = buffer.get(i++);
                    replySize++;
                    if (b == '\r') {
                        if (digits == 0) {
                            fail("missing length");
                        } else {
                            state = State.NUMBER_LF;
                        }
                    } else if (b == '-' && digits == 0 && !negative) {
                        negative = true;
                    } else if (b >= '0' && b <= '9' && digits < 18) {
                        number = number * 10 + (b - '0');
                        digits++;
                    } else {
                        fail(b == '?' ? "streamed RESP3 values are not supported" : "bad length");
                    }
                }
                case NUMBER_LF -> {
                    i++;
                    replySize++;
                    length(negative ? -number : number, listener);
                }
                case DATA -> {
                    int n = (int) Math.min(bytesLeft, to - i);
                    i += n;
                    bytesLeft -= n;
                    replySize += n;
                    if (bytesLeft == 0) valueDone(listener);
                }
                case STOPPED -> i = to;
            }
        }
    }

    /**
     * The first byte of the reply just completed, such as '+', '$' or '*'. For a reply that starts
     * with RESP3 attributes, the first byte of the value they describe.
     */
    public char type() {
        return (char) replyType;
    }

    /** Whether the reply was nil: {@code $-1}, {@code *-1}, or RESP3's {@code _}. */
    public boolean isNull() {
        return replyIsNull;
    }

    /** Whether the reply was an error, such as {@code -ERR ...}. */
    public boolean isError() {
        return replyType == '-' || replyType == '!';
    }

    /** Whether it was a RESP3 push message, which answers no request. */
    public boolean isPush() {
        return replyType == '>';
    }

    /** The reply's size in bytes, headers included. */
    public long size() {
        return replySize;
    }

    /**
     * For a reply that is an array, set, map or push: how many items it has (pairs, for a map).
     * For a string: its length in bytes. -1 for nil, and 0 for other types.
     */
    public long length() {
        return replyLength;
    }

    /** How many nil values the reply contains, such as one per missing key in an MGET reply. */
    public long nilItems() {
        return nilItems;
    }

    /** Stops framing for good: later bytes are ignored. Safe to call from {@link Listener#onReply}. */
    public void stop() {
        state = State.STOPPED;
    }

    /** Whether framing stopped, because of {@link #stop()} or bytes that aren't RESP. */
    public boolean stopped() {
        return state == State.STOPPED;
    }

    /** Why framing failed, or null. */
    public String error() {
        return error;
    }

    // Handles the number on a "$", "*" or similar line.
    private void length(long n, Listener listener) {
        if (n < -1) {
            fail("bad length");
            return;
        }
        if (topValue && type != '|') replyLength = n;
        switch (type) {
            case '$', '!', '=' -> {
                if (n == -1) {
                    nullValue(listener);
                } else {
                    bytesLeft = n + 2; // the data and its CRLF
                    state = State.DATA;
                }
            }
            case '|' -> {
                // Attributes come before the value they describe, so they add to it, not replace it.
                if (attributeEnd == 0) attributeEnd = needed; // where its pairs end, unless inside another's
                needed += 2 * Math.max(n, 0);
                state = State.TYPE;
            }
            default -> { // '*', '%', '~' and '>'
                if (n == -1) {
                    nullValue(listener);
                } else {
                    needed += type == '%' ? 2 * n : n;
                    valueDone(listener); // the aggregate is replaced by its items
                }
            }
        }
    }

    private void nullValue(Listener listener) {
        if (topValue) {
            replyIsNull = true;
        } else if (attributeEnd == 0) { // a nil in an attribute is not part of the reply
            nilItems++;
        }
        valueDone(listener);
    }

    private void valueDone(Listener listener) {
        state = State.TYPE;
        if (--needed == 0) listener.onReply(this); // which may call stop()
    }

    private void fail(String message) {
        error = message;
        state = State.STOPPED;
    }
}
