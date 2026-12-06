package keylens.analytics;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class CommandTableTest {

    private final CommandTable table = new CommandTable();

    @Test
    void givesOneIdPerNameIgnoringCase() {
        int get = table.idOf("GET");
        assertEquals(get, table.idOf("get"));
        assertEquals(get, idOf("gEt"));
        assertNotEquals(get, table.idOf("SET"));
        assertEquals("GET", table.name(idOf("get")));
    }

    @Test
    void findNeverAddsAName() {
        int size = table.size();
        assertEquals(-1, table.find("HSET"));
        assertEquals(size, table.size());
        int hset = table.idOf("hset");
        assertEquals(hset, table.find("HSET"));
    }

    @Test
    void countsEverythingAsOtherOnceFull() {
        for (int i = 1; i < CommandTable.MAX_COMMANDS; i++) {
            assertEquals(i, table.idOf("CMD" + i));
        }
        assertEquals(CommandTable.OTHER, table.idOf("ONE-TOO-MANY"));
        assertEquals(7, table.idOf("cmd7"), "names already in the table still have their ids");
        assertEquals("(other)", table.name(CommandTable.OTHER));
    }

    @Test
    void knowsWhichArgumentIsTheKey() {
        assertEquals(1, table.keyArgument(table.idOf("GET")));
        assertEquals(1, table.keyArgument(table.idOf("hset")));
        assertEquals(0, table.keyArgument(table.idOf("PING")));
        assertEquals(0, table.keyArgument(table.idOf("EVAL")), "EVAL's keys come after the script");
        assertEquals(2, table.keyArgument(table.idOf("OBJECT")), "OBJECT ENCODING key");
        assertEquals(1, table.keyArgument(table.idOf("JSON.GET")), "commands it doesn't know have their key first");
        assertEquals(0, table.keyArgument(CommandTable.OTHER));
    }

    @Test
    void countsNamesThatCannotBeCommandsAsOther() {
        assertEquals(CommandTable.OTHER, table.idOf(""));
        assertEquals(CommandTable.OTHER, table.idOf("X".repeat(33)));
        assertEquals(CommandTable.OTHER, table.idOf("TWO WORDS"));
        assertEquals(CommandTable.OTHER, table.idOf(new byte[] {'G', (byte) 0xe9, 'T'}, 3));
    }

    private int idOf(String name) {
        byte[] bytes = name.getBytes(StandardCharsets.US_ASCII);
        byte[] padded = new byte[64]; // like the framer's capture buffer: longer than the name
        System.arraycopy(bytes, 0, padded, 0, bytes.length);
        return table.idOf(padded, bytes.length);
    }
}
