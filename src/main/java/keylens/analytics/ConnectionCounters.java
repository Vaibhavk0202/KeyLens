package keylens.analytics;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Events the event loop counts itself, because they are rare or have no request: connections
 * opening and closing, connections that stop being timed, and RESP3 push messages. Safe to update
 * and read from any thread.
 */
public final class ConnectionCounters {

    private final AtomicLong opened = new AtomicLong();
    private final AtomicLong open = new AtomicLong();
    private final AtomicLong pushes = new AtomicLong();
    private final AtomicLongArray passThrough = new AtomicLongArray(PassThroughReason.values().length);

    public void connectionOpened() {
        opened.incrementAndGet();
        open.incrementAndGet();
    }

    public void connectionClosed() {
        open.decrementAndGet();
    }

    /** A RESP3 push message went by, such as a client-side caching invalidation. */
    public void push() {
        pushes.incrementAndGet();
    }

    /** A connection stopped being timed, and why. */
    public void passThrough(PassThroughReason reason) {
        passThrough.incrementAndGet(reason.ordinal());
    }

    public long opened() {
        return opened.get();
    }

    public long open() {
        return open.get();
    }

    public long pushes() {
        return pushes.get();
    }

    public long passThroughConnections(PassThroughReason reason) {
        return passThrough.get(reason.ordinal());
    }
}
