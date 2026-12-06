package keylens.analytics;

import java.util.Arrays;

/**
 * Gives each key pattern a small number, so counters can live in plain arrays. It holds at most
 * a fixed number of patterns; once full, any new pattern counts as {@link #OTHER}, so a client
 * sending endless new key shapes can't make the proxy's memory grow.
 */
final class PatternTable {

    /** Patterns beyond the limit. */
    static final int OTHER = 0;
    /** Requests without a key, such as PING or INFO. */
    static final int NO_KEY = 1;

    private final int limit;
    private final byte[][] patterns;
    private final String[] names;
    private final int[] slots; // open addressing; 0 means empty, which works because real ids start at 2
    private int size = 2;

    /** @param limit how many patterns to keep, besides "(other)" and "(no key)" */
    PatternTable(int limit) {
        this.limit = limit;
        patterns = new byte[limit + 2][];
        names = new String[limit + 2];
        names[OTHER] = "(other)";
        names[NO_KEY] = "(no key)";
        slots = new int[Integer.highestOneBit(limit + 2) << 3]; // at most a quarter full
    }

    /** The id of the pattern in {@code pattern[0..length)}, adding it if there is room. */
    int idOf(byte[] pattern, int length) {
        int hash = 0x811c9dc5; // FNV-1a
        for (int i = 0; i < length; i++) hash = (hash ^ (pattern[i] & 0xff)) * 0x01000193;
        int mask = slots.length - 1;
        for (int slot = (hash ^ (hash >>> 16)) & mask; ; slot = (slot + 1) & mask) {
            int id = slots[slot];
            if (id == 0) {
                if (size == limit + 2) return OTHER;
                id = size++;
                patterns[id] = Arrays.copyOf(pattern, length);
                names[id] = display(pattern, length);
                slots[slot] = id;
                return id;
            }
            if (Arrays.equals(patterns[id], 0, patterns[id].length, pattern, 0, length)) return id;
        }
    }

    String name(int id) {
        return names[id];
    }

    /** One more than the highest id handed out. */
    int size() {
        return size;
    }

    int limit() {
        return limit;
    }

    // Printable ASCII as it is, other bytes as \xHH like redis-cli shows them.
    static String display(byte[] pattern, int length) {
        if (length == 0) return "(empty key)";
        StringBuilder text = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            int b = pattern[i] & 0xff;
            if (b >= 0x20 && b < 0x7f && b != '\\') {
                text.append((char) b);
            } else {
                text.append(String.format("\\x%02x", b));
            }
        }
        return text.toString();
    }
}
