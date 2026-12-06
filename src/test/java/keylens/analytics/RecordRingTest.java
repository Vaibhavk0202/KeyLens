package keylens.analytics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class RecordRingTest {

    @Test
    void handsRecordsOverInOrderAndDropsNewOnesWhenFull() {
        RecordRing ring = new RecordRing(4);
        for (int i = 0; i < 4; i++) write(ring, i);
        assertEquals(-1, ring.claim(), "full: the record is dropped, not waited for");
        assertEquals(1, ring.dropped());
        assertEquals(4, ring.available());
        assertEquals(0, read(ring, 0));
        assertEquals(3, read(ring, 3));

        ring.release(2);
        assertEquals(2, ring.available());
        write(ring, 4); // goes in a freed slot
        assertEquals(3, ring.available());
        assertEquals(2, read(ring, 0));
        assertEquals(4, read(ring, 2));
        assertEquals(5, ring.published());
    }

    @Test
    void needsAPowerOfTwo() {
        assertThrows(IllegalArgumentException.class, () -> new RecordRing(1000));
    }

    @Test
    void passesRecordsBetweenThreadsWithoutLosingOrCorruptingAny() throws Exception {
        RecordRing ring = new RecordRing(1024);
        int attempts = 3_000_000;
        AtomicLong written = new AtomicLong();
        Thread writer = new Thread(() -> {
            long next = 0;
            for (int i = 0; i < attempts; i++) {
                int at = ring.claim();
                if (at < 0) continue; // the reader is behind: dropped and counted
                RequestRecord.write(ring.buffer(), at, next, ~next, next * 3, (int) next, next % 1000, next % 7, 0, '$', 0, 0);
                ring.publish();
                next++;
            }
            written.set(next);
        });
        writer.start();
        long expected = 0;
        byte[] buffer = ring.buffer();
        while (writer.isAlive() || ring.available() > 0) {
            int n = ring.available();
            for (int i = 0; i < n; i++) {
                int at = ring.offset(i);
                // Every field of every record arrives whole, in order, with none skipped.
                assertEquals(expected, RequestRecord.endNanos(buffer, at));
                assertEquals(~expected, RequestRecord.latencyNanos(buffer, at));
                assertEquals(expected * 3, RequestRecord.replyBytes(buffer, at));
                assertEquals((int) expected, RequestRecord.command(buffer, at));
                assertEquals(expected % 1000, RequestRecord.requestBytes(buffer, at));
                assertEquals(expected % 7, RequestRecord.replyLength(buffer, at));
                expected++;
            }
            ring.release(n);
        }
        writer.join();
        assertEquals(written.get(), expected);
        assertEquals(attempts, expected + ring.dropped());
        assertTrue(expected > 0);
    }

    private static void write(RecordRing ring, long value) {
        int at = ring.claim();
        assertTrue(at >= 0);
        RequestRecord.write(ring.buffer(), at, value, 0, 0, 0, 0, 0, 0, '+', 0, 0);
        ring.publish();
    }

    private static long read(RecordRing ring, int i) {
        return RequestRecord.endNanos(ring.buffer(), ring.offset(i));
    }
}
