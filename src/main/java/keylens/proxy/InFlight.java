package keylens.proxy;

/**
 * The requests sent to Redis whose replies haven't come back yet, oldest first. Redis answers
 * each connection's requests in order, so the next reply always belongs to the oldest entry.
 * A growable ring of two parallel arrays, so adding and removing never allocate in steady state.
 */
final class InFlight {

    /** A client this far ahead of its replies is no longer timed, so memory stays bounded. */
    static final int MAX = 1 << 20;

    private long[] startNanos = new long[16];
    private int[] commands = new int[16];
    private int head;
    private int size;

    /** Adds a request; returns false, adding nothing, when {@link #MAX} are already waiting. */
    boolean add(long start, int command) {
        if (size == startNanos.length) {
            if (size == MAX) return false;
            grow();
        }
        int tail = (head + size) & (startNanos.length - 1);
        startNanos[tail] = start;
        commands[tail] = command;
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

    void removeOldest() {
        head = (head + 1) & (startNanos.length - 1);
        size--;
    }

    private void grow() {
        long[] newStarts = new long[startNanos.length * 2];
        int[] newCommands = new int[commands.length * 2];
        for (int i = 0; i < size; i++) {
            int from = (head + i) & (startNanos.length - 1);
            newStarts[i] = startNanos[from];
            newCommands[i] = commands[from];
        }
        startNanos = newStarts;
        commands = newCommands;
        head = 0;
    }
}
