package keylens.analytics;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Everything the proxy has measured since it started, at one moment. Immutable, so any thread may
 * read it. Rows come busiest first. Latencies are in nanoseconds, within 1%.
 *
 * @param recordsProcessed requests the analytics thread has counted
 * @param recordsDropped requests not counted because the analytics thread fell behind
 * @param patternLimit how many key patterns are kept before new ones count as "(other)"
 * @param patternsTracked how many patterns are kept now
 */
public record Snapshot(
        Instant since,
        Duration uptime,
        long recordsProcessed,
        long recordsDropped,
        int ringCapacity,
        long connectionsOpened,
        long connectionsOpen,
        long pushes,
        Map<PassThroughReason, Long> passThroughByReason,
        int patternLimit,
        int patternsTracked,
        List<CommandRow> commands,
        List<PatternRow> patterns) {

    /** Replies to one command. */
    public record CommandRow(String name, long replies, long errors, long p50Nanos, long p90Nanos, long p99Nanos,
            long p999Nanos, long maxNanos) {
    }

    /**
     * Requests whose key has one pattern. Reads are the requests that can hit or miss, counted
     * per key for MGET and per field for HMGET.
     */
    public record PatternRow(String pattern, long requests, long reads, long hits, long misses, long errors,
            long requestBytes, long replyBytes, long p50Nanos, long p99Nanos, long maxNanos) {

        /** Hits per read, from 0 to 1, or NaN if nothing was read. */
        public double hitRate() {
            return reads == 0 ? Double.NaN : (double) hits / reads;
        }
    }

    /** The row for {@code name}, or a row of zeros if it wasn't seen. */
    public CommandRow command(String name) {
        for (CommandRow row : commands) {
            if (row.name().equals(name)) return row;
        }
        return new CommandRow(name, 0, 0, 0, 0, 0, 0, 0);
    }

    /** The row for {@code pattern}, such as "user:{id}", or a row of zeros if it wasn't seen. */
    public PatternRow pattern(String pattern) {
        for (PatternRow row : patterns) {
            if (row.pattern().equals(pattern)) return row;
        }
        return new PatternRow(pattern, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    }

    /** Replies timed, over all commands. */
    public long replies() {
        long total = 0;
        for (CommandRow row : commands) total += row.replies();
        return total;
    }

    /** Connections that stopped being timed for this reason. */
    public long passThrough(PassThroughReason reason) {
        return passThroughByReason.getOrDefault(reason, 0L);
    }
}
