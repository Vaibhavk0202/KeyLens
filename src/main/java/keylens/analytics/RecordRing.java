package keylens.analytics;

import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Hands fixed-size records from the event loop to the analytics thread: a single-producer,
 * single-consumer ring buffer with no locks, in which the writer never waits. When the ring is
 * full, the new record is dropped and counted, so a reader that falls behind costs accuracy but
 * never adds latency to a request.
 *
 * <p>Each side publishes how far it has got with a release store and reads the other side's
 * position with an acquire load, which also makes the record bytes written before a position
 * visible to the thread that reads it. The two positions sit on different cache lines, so the
 * threads don't slow each other down by writing to the same line ("false sharing"), and the writer
 * only reads the reader's position when it has used up the room it knew about.
 *
 * <p>Records are {@link RequestRecord#SIZE} bytes in one {@code byte[]}, laid out by
 * {@link RequestRecord}. Reading may happen on different threads one after another, as long as
 * they take turns under a lock; {@link Analytics} does that.
 */
public final class RecordRing {

    // Positions in `cursors`. A cache line is 64 bytes, 8 longs; these are 32 longs apart.
    private static final int WRITTEN = 8;      // records published (written by the writer)
    private static final int WRITE_LIMIT = 9;  // the writer's own: it may write below this without checking the reader
    private static final int DROPPED = 10;     // records dropped because the ring was full (written by the writer)
    private static final int READ = 40;        // records consumed (written by the reader)

    private final byte[] buffer;
    private final int capacity;
    private final int mask;
    private final AtomicLongArray cursors = new AtomicLongArray(56);

    /** @param capacity how many records fit, a power of two */
    public RecordRing(int capacity) {
        if (capacity < 1 || Integer.bitCount(capacity) != 1) throw new IllegalArgumentException("capacity must be a power of two");
        this.capacity = capacity;
        this.mask = capacity - 1;
        this.buffer = new byte[Math.multiplyExact(capacity, RequestRecord.SIZE)];
        cursors.setPlain(WRITE_LIMIT, capacity);
    }

    /** The bytes that hold the records. Write or read only at offsets this ring hands out. */
    public byte[] buffer() {
        return buffer;
    }

    public int capacity() {
        return capacity;
    }

    // ---- Writer side: the event loop thread only ----

    /**
     * Where the next record goes, as an offset in {@link #buffer()}, or -1 if the ring is full, in
     * which case the record is counted as dropped. After writing it, call {@link #publish()}.
     */
    public int claim() {
        long next = cursors.getPlain(WRITTEN);
        if (next >= cursors.getPlain(WRITE_LIMIT)) {
            long limit = cursors.getAcquire(READ) + capacity;
            cursors.setPlain(WRITE_LIMIT, limit);
            if (next >= limit) {
                cursors.setRelease(DROPPED, cursors.getPlain(DROPPED) + 1);
                return -1;
            }
        }
        return (int) (next & mask) * RequestRecord.SIZE;
    }

    /** Makes the record just written at the offset from {@link #claim()} visible to the reader. */
    public void publish() {
        cursors.setRelease(WRITTEN, cursors.getPlain(WRITTEN) + 1);
    }

    // ---- Reader side: one thread at a time ----

    /** How many published records are waiting to be read. */
    public int available() {
        return (int) (cursors.getAcquire(WRITTEN) - cursors.getPlain(READ));
    }

    /** Where the {@code i}-th waiting record starts, counting from 0 for the oldest. */
    public int offset(int i) {
        return (int) ((cursors.getPlain(READ) + i) & mask) * RequestRecord.SIZE;
    }

    /** Hands the oldest {@code n} waiting records back to the writer. */
    public void release(int n) {
        cursors.setRelease(READ, cursors.getPlain(READ) + n);
    }

    // ---- Any thread ----

    /** Records published since the start. */
    public long published() {
        return cursors.getAcquire(WRITTEN);
    }

    /** Records dropped since the start, because the ring was full. */
    public long dropped() {
        return cursors.getAcquire(DROPPED);
    }
}
