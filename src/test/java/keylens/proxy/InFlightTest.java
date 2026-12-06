package keylens.proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import keylens.analytics.RequestRecord;

class InFlightTest {

    private final InFlight queue = new InFlight();

    @Test
    void keepsRequestsInOrderWhileGrowingAndWrappingAround() {
        int next = 0;
        int expected = 0;
        for (int i = 0; i < 10; i++) queue.add(next * 10L, next++, 0, null, 0, 0);
        for (int i = 0; i < 5; i++) expected = removeAndCheck(expected);
        for (int i = 0; i < 30; i++) queue.add(next * 10L, next++, 0, null, 0, 0); // wraps, then grows twice
        assertEquals(35, queue.size());
        while (!queue.isEmpty()) expected = removeAndCheck(expected);
        assertEquals(next, expected);
    }

    @Test
    void refusesMoreThanItsLimit() {
        for (int i = 0; i < InFlight.MAX; i++) {
            assertTrue(queue.add(i, 1, 0, null, 0, 0));
        }
        assertFalse(queue.add(0, 1, 0, null, 0, 0));
        assertEquals(InFlight.MAX, queue.size());
    }

    @Test
    void keepsEachRequestsKeyWhileTheKeyRingWrapsAndGrows() {
        int added = 0;
        int removed = 0;
        for (int round = 0; round < 60; round++) {
            for (int i = 0; i < 7; i++) {
                byte[] key = key(added).getBytes(StandardCharsets.US_ASCII);
                assertTrue(queue.add(added, 1, key.length + 10L, key, key.length, RequestRecord.HAS_KEY));
                added++;
            }
            for (int i = 0; i < 5; i++) checkKeyAndRemove(removed++);
        }
        while (!queue.isEmpty()) checkKeyAndRemove(removed++);
        assertEquals(added, removed);
    }

    @Test
    void refusesMoreThanItsLimitOfKeyBytes() {
        byte[] key = new byte[RequestRecord.MAX_KEY_BYTES];
        for (int i = 0; i < InFlight.MAX_KEY_BYTES / key.length; i++) {
            assertTrue(queue.add(i, 1, 100, key, key.length, RequestRecord.HAS_KEY));
        }
        assertFalse(queue.add(0, 1, 100, key, key.length, RequestRecord.HAS_KEY));
        assertTrue(queue.add(0, 1, 100, null, 0, 0), "a request without a key still fits");
    }

    // Keys of many lengths, all within the 64 bytes a record keeps.
    private static String key(int n) {
        return "key:" + n + ":" + "x".repeat(n % 50);
    }

    private void checkKeyAndRemove(int n) {
        String expected = key(n);
        assertEquals(expected.length(), queue.oldestKeyLength());
        assertEquals(RequestRecord.HAS_KEY, queue.oldestKeyFlags());
        assertEquals(expected.length() + 10, queue.oldestRequestBytes());
        byte[] copy = new byte[RequestRecord.MAX_KEY_BYTES];
        queue.copyOldestKey(copy, 0);
        assertEquals(expected, new String(copy, 0, queue.oldestKeyLength(), StandardCharsets.US_ASCII));
        queue.removeOldest();
    }

    private int removeAndCheck(int expected) {
        assertEquals(expected, queue.oldestCommand());
        assertEquals(expected * 10L, queue.oldestStart());
        queue.removeOldest();
        return expected + 1;
    }
}
