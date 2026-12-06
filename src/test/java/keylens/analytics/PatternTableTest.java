package keylens.analytics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class PatternTableTest {

    @Test
    void givesEachPatternAnIdAndCountsNewOnesAsOtherOnceFull() {
        PatternTable table = new PatternTable(3);
        int user = id(table, "user:{id}");
        int session = id(table, "session:{id}");
        int config = id(table, "config");
        assertNotEquals(user, session);
        assertEquals(user, id(table, "user:{id}"));
        assertEquals(PatternTable.OTHER, id(table, "cart:{id}"), "the table is full");
        assertEquals(config, id(table, "config"), "patterns already in the table keep their ids");
        assertEquals("user:{id}", table.name(user));
        assertEquals("(other)", table.name(PatternTable.OTHER));
        assertEquals("(no key)", table.name(PatternTable.NO_KEY));
        assertEquals(5, table.size());
    }

    @Test
    void showsBytesThatArentPrintableAsRedisCliDoes() {
        assertEquals("caf\\xc3\\xa9:{id}", display("café:{id}"));
        assertEquals("back\\x5cslash", display("back\\slash"));
        assertEquals("(empty key)", display(""));
    }

    private static int id(PatternTable table, String pattern) {
        byte[] bytes = pattern.getBytes(StandardCharsets.UTF_8);
        byte[] padded = new byte[bytes.length + 10]; // longer than the pattern, like the analytics buffer
        System.arraycopy(bytes, 0, padded, 0, bytes.length);
        return table.idOf(padded, bytes.length);
    }

    private static String display(String pattern) {
        byte[] bytes = pattern.getBytes(StandardCharsets.UTF_8);
        return PatternTable.display(bytes, bytes.length);
    }
}
