package keylens.proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class InFlightTest {

    private final InFlight queue = new InFlight();

    @Test
    void keepsRequestsInOrderWhileGrowingAndWrappingAround() {
        int next = 0;
        int expected = 0;
        for (int i = 0; i < 10; i++) queue.add(next * 10L, next++);
        for (int i = 0; i < 5; i++) expected = removeAndCheck(expected);
        for (int i = 0; i < 30; i++) queue.add(next * 10L, next++); // wraps, then grows twice
        assertEquals(35, queue.size());
        while (!queue.isEmpty()) expected = removeAndCheck(expected);
        assertEquals(next, expected);
    }

    @Test
    void refusesMoreThanItsLimit() {
        for (int i = 0; i < InFlight.MAX; i++) {
            assertTrue(queue.add(i, 1));
        }
        assertFalse(queue.add(0, 1));
        assertEquals(InFlight.MAX, queue.size());
    }

    private int removeAndCheck(int expected) {
        assertEquals(expected, queue.oldestCommand());
        assertEquals(expected * 10L, queue.oldestStart());
        queue.removeOldest();
        return expected + 1;
    }
}
