package keylens.analytics;

import java.nio.charset.StandardCharsets;

/**
 * Gives each command name a small number, so the proxy can count per command without creating a
 * String for every request. Names are matched ignoring ASCII case. After {@value #MAX_COMMANDS}
 * distinct names, or for names that don't look like a command, everything else counts as
 * {@link #OTHER}, which keeps the table's memory fixed whatever clients send.
 *
 * <p>Only the event loop adds names. The analytics thread reads the name of an id only after
 * finding that id in a record, and the ring publishes each record after the event loop wrote it,
 * so the name is already visible: no locks needed.
 */
public final class CommandTable {

    public static final int OTHER = 0;
    public static final int MAX_COMMANDS = 256;
    private static final int MAX_NAME_LENGTH = 32;

    private final byte[][] names = new byte[MAX_COMMANDS][];
    private final String[] labels = new String[MAX_COMMANDS];
    private final byte[] keyArguments = new byte[MAX_COMMANDS];
    private final int[] slots = new int[MAX_COMMANDS * 2]; // open addressing; 0 means empty
    private int size = 1;

    public CommandTable() {
        labels[OTHER] = "(other)"; // and no key argument: unknown requests don't create key patterns
    }

    /** The id of the name in {@code name[0..length)}, adding it if there is room. */
    public int idOf(byte[] name, int length) {
        return lookup(name, length, true);
    }

    /** The id of {@code name}, such as "GET", adding it if there is room. */
    public int idOf(String name) {
        byte[] bytes = name.getBytes(StandardCharsets.US_ASCII);
        return idOf(bytes, bytes.length);
    }

    /** The id of {@code name} if it was seen before, otherwise -1. Never adds anything. */
    public int find(String name) {
        byte[] bytes = name.getBytes(StandardCharsets.US_ASCII);
        return lookup(bytes, bytes.length, false);
    }

    private int lookup(byte[] name, int length, boolean add) {
        if (length == 0 || length > MAX_NAME_LENGTH) return OTHER;
        int hash = 0x811c9dc5; // FNV-1a over the upper-cased bytes
        for (int i = 0; i < length; i++) {
            int b = name[i];
            if (b < 0x21 || b > 0x7e) return OTHER; // not printable ASCII: not a command name
            hash = (hash ^ upper(b)) * 0x01000193;
        }
        int mask = slots.length - 1;
        for (int slot = hash & mask; ; slot = (slot + 1) & mask) {
            int id = slots[slot];
            if (id == 0) return add ? add(slot, name, length) : -1;
            if (sameIgnoringCase(names[id], name, length)) return id;
        }
    }

    /** The upper-case name for an id, or "(other)". */
    public String name(int id) {
        return labels[id];
    }

    /** Which argument is the command's key: 1 for most commands, 2 for a few such as OBJECT, 0 for none. */
    public int keyArgument(int id) {
        return keyArguments[id];
    }

    /** One more than the highest id handed out so far. */
    public int size() {
        return size;
    }

    private int add(int slot, byte[] name, int length) {
        if (size == MAX_COMMANDS) return OTHER;
        byte[] copy = new byte[length];
        for (int i = 0; i < length; i++) copy[i] = (byte) upper(name[i]);
        int id = size++;
        names[id] = copy;
        labels[id] = new String(copy, StandardCharsets.US_ASCII);
        keyArguments[id] = (byte) CommandKinds.keyArgument(labels[id]);
        slots[slot] = id;
        return id;
    }

    private static boolean sameIgnoringCase(byte[] stored, byte[] name, int length) {
        if (stored.length != length) return false;
        for (int i = 0; i < length; i++) {
            if (stored[i] != upper(name[i])) return false;
        }
        return true;
    }

    private static int upper(int b) {
        return b >= 'a' && b <= 'z' ? b - ('a' - 'A') : b;
    }
}
