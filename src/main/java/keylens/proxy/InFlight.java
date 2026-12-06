package keylens.proxy;

/**
 * The requests sent to Redis whose replies haven't come back yet, oldest first. Redis answers
 * each connection's requests in order, so the next reply always belongs to the oldest entry.
 *
 * <p>Each entry keeps what the analytics record needs once the reply is in: when the request
 * ended, its command, its size, and the first bytes of its key. The keys go into one byte ring in
 * the same order, so memory follows the keys' real lengths. Growable rings of plain arrays, so
 * adding and removing never allocate in steady state.
 */
final class InFlight {

    /** A client this far ahead of its replies is no longer timed, so memory stays bounded. */
    static final int MAX = 1 << 20;
    /** The most key bytes held for one connection, for the same reason. */
    static final int MAX_KEY_BYTES = 16 << 20;

    private long[] startNanos = new long[16];
    private int[] commands = new int[16];
    private int[] requestBytes = new int[16];
    private int[] keyInfo = new int[16]; // key length, plus flags shifted left by 8
    private int head;
    private int size;

    private byte[] keys = new byte[1024];
    private int keysHead;
    private int keysUsed;

    /**
     * Adds a request. Returns false, adding nothing, when {@link #MAX} requests or
     * {@link #MAX_KEY_BYTES} of keys are already waiting.
     *
     * @param key the key's first bytes, or null if the command has no key
     * @param keyFlags flags from {@link keylens.analytics.RequestRecord} about the key
     */
    boolean add(long start, int command, long bytes, byte[] key, int keyLength, int keyFlags) {
        if (size == startNanos.length) {
            if (size == MAX) return false;
            grow();
        }
        if (keysUsed + keyLength > keys.length) {
            if (keysUsed + keyLength > MAX_KEY_BYTES) return false;
            growKeys(keysUsed + keyLength);
        }
        int tail = (head + size) & (startNanos.length - 1);
        startNanos[tail] = start;
        commands[tail] = command;
        requestBytes[tail] = (int) Math.min(bytes, Integer.MAX_VALUE);
        keyInfo[tail] = keyLength | keyFlags << 8;
        if (keyLength > 0) {
            int at = (keysHead + keysUsed) & (keys.length - 1);
            int first = Math.min(keyLength, keys.length - at);
            System.arraycopy(key, 0, keys, at, first);
            System.arraycopy(key, first, keys, 0, keyLength - first);
            keysUsed += keyLength;
        }
        size++;
        return true;
    }

    boolean isEmpty() {
        return size == 0;
    }

    int size() {
        return size;
    }

    long oldestStart() {
        return startNanos[head];
    }

    int oldestCommand() {
        return commands[head];
    }

    int oldestRequestBytes() {
        return requestBytes[head];
    }

    int oldestKeyLength() {
        return keyInfo[head] & 0xff;
    }

    int oldestKeyFlags() {
        return keyInfo[head] >>> 8;
    }

    /** Copies the oldest request's key bytes to {@code to[at..]}. */
    void copyOldestKey(byte[] to, int at) {
        int length = oldestKeyLength();
        int first = Math.min(length, keys.length - keysHead);
        System.arraycopy(keys, keysHead, to, at, first);
        System.arraycopy(keys, 0, to, at + first, length - first);
    }

    void removeOldest() {
        int keyLength = oldestKeyLength();
        keysHead = (keysHead + keyLength) & (keys.length - 1);
        keysUsed -= keyLength;
        head = (head + 1) & (startNanos.length - 1);
        size--;
    }

    private void grow() {
        int capacity = startNanos.length * 2;
        long[] newStarts = new long[capacity];
        int[] newCommands = new int[capacity];
        int[] newBytes = new int[capacity];
        int[] newKeyInfo = new int[capacity];
        for (int i = 0; i < size; i++) {
            int from = (head + i) & (startNanos.length - 1);
            newStarts[i] = startNanos[from];
            newCommands[i] = commands[from];
            newBytes[i] = requestBytes[from];
            newKeyInfo[i] = keyInfo[from];
        }
        startNanos = newStarts;
        commands = newCommands;
        requestBytes = newBytes;
        keyInfo = newKeyInfo;
        head = 0;
    }

    private void growKeys(int needed) {
        int capacity = keys.length;
        while (capacity < needed) capacity *= 2;
        byte[] grown = new byte[capacity];
        int first = Math.min(keysUsed, keys.length - keysHead);
        System.arraycopy(keys, keysHead, grown, 0, first);
        System.arraycopy(keys, 0, grown, first, keysUsed - first);
        keys = grown;
        keysHead = 0;
    }
}
