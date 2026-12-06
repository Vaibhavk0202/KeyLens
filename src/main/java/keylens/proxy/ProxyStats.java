package keylens.proxy;

import java.io.PrintStream;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.HdrHistogram.Histogram;

/**
 * Counts and latency for each command, kept by the proxy's event-loop thread alone, so it needs no
 * locks. Latency is Redis's round trip as the proxy sees it: from the last byte of a request to the
 * last byte of its reply. Each histogram has a fixed size, whatever the traffic.
 */
public final class ProxyStats {

    private static final long HIGHEST_NANOS = TimeUnit.HOURS.toNanos(1);
    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final CommandTable commands;
    private final Histogram[] latency = new Histogram[CommandTable.MAX_COMMANDS];
    private final long[] errors = new long[CommandTable.MAX_COMMANDS];
    private final Histogram recent = newHistogram(); // since the last interval report
    private final long[] passThrough = new long[PassThroughReason.values().length];
    private long recentSince = System.nanoTime();
    private long pushes;
    private long connectionsOpened;
    private long connectionsOpen;

    ProxyStats(CommandTable commands) {
        this.commands = commands;
    }

    void reply(int command, long nanos, boolean error) {
        long value = Math.min(Math.max(nanos, 0), HIGHEST_NANOS);
        Histogram histogram = latency[command];
        if (histogram == null) {
            histogram = newHistogram();
            latency[command] = histogram;
        }
        histogram.recordValue(value);
        recent.recordValue(value);
        if (error) errors[command]++;
    }

    void push() {
        pushes++;
    }

    void passThrough(PassThroughReason reason) {
        passThrough[reason.ordinal()]++;
    }

    void connectionOpened() {
        connectionsOpened++;
        connectionsOpen++;
    }

    void connectionClosed() {
        connectionsOpen--;
    }

    /** How many replies to {@code command} were timed. */
    public long replies(String command) {
        int id = commands.find(command);
        Histogram histogram = id < 0 ? null : latency[id];
        return histogram == null ? 0 : histogram.getTotalCount();
    }

    /** The slowest round trip timed for {@code command}, in nanoseconds (within 1%), or 0. */
    public long maxNanos(String command) {
        int id = commands.find(command);
        Histogram histogram = id < 0 ? null : latency[id];
        return histogram == null ? 0 : histogram.getMaxValue();
    }

    /** How many replies were timed in all. */
    public long replies() {
        long total = 0;
        for (Histogram histogram : latency) {
            if (histogram != null) total += histogram.getTotalCount();
        }
        return total;
    }

    /** How many of those replies were errors. */
    public long errors(String command) {
        int id = commands.find(command);
        return id < 0 ? 0 : errors[id];
    }

    /** How many connections stopped being timed for this reason. */
    public long passThroughConnections(PassThroughReason reason) {
        return passThrough[reason.ordinal()];
    }

    /** RESP3 push messages forwarded, such as client-side caching invalidations. */
    public long pushes() {
        return pushes;
    }

    public long connectionsOpened() {
        return connectionsOpened;
    }

    public long connectionsOpen() {
        return connectionsOpen;
    }

    /** Prints one line about the replies since the last call, if there were any. */
    void printInterval(PrintStream out) {
        long now = System.nanoTime();
        long count = recent.getTotalCount();
        if (count > 0) {
            double seconds = (now - recentSince) / 1e9;
            out.println(String.format(Locale.ROOT, "%s  %,d replies in %.0f s (%,.0f/s), Redis round trip p50 %s ms, p99 %s ms, max %s ms",
                    LocalTime.now().format(CLOCK), count, seconds, count / seconds,
                    millis(recent.getValueAtPercentile(50)), millis(recent.getValueAtPercentile(99)), millis(recent.getMaxValue())));
        }
        recent.reset();
        recentSince = now;
    }

    /** Prints a table of every command seen, busiest first. */
    public void printSummary(PrintStream out) {
        List<Integer> seen = new ArrayList<>();
        for (int id = 0; id < latency.length; id++) {
            if (latency[id] != null) seen.add(id);
        }
        if (seen.isEmpty()) {
            out.println("No replies were timed.");
        } else {
            seen.sort(Comparator.comparingLong((Integer id) -> latency[id].getTotalCount()).reversed());
            out.println("Redis round trip per command, from the end of each request to the end of its reply:");
            out.println(String.format(Locale.ROOT, "  %-16s %12s %9s %9s %9s %8s", "command", "replies", "p50 ms", "p99 ms", "max ms", "errors"));
            for (int id : seen) {
                Histogram histogram = latency[id];
                out.println(String.format(Locale.ROOT, "  %-16s %,12d %9s %9s %9s %,8d", commands.name(id), histogram.getTotalCount(),
                        millis(histogram.getValueAtPercentile(50)), millis(histogram.getValueAtPercentile(99)),
                        millis(histogram.getMaxValue()), errors[id]));
            }
        }
        for (PassThroughReason reason : PassThroughReason.values()) {
            long count = passThrough[reason.ordinal()];
            if (count > 0) {
                out.println(String.format(Locale.ROOT, "  %,d connection(s) forwarded without timing after %s", count, reason.description()));
            }
        }
        if (pushes > 0) out.println(String.format(Locale.ROOT, "  %,d RESP3 push message(s) forwarded", pushes));
    }

    private static Histogram newHistogram() {
        return new Histogram(HIGHEST_NANOS, 2); // 2 significant digits: within 1%
    }

    private static String millis(long nanos) {
        return String.format(Locale.ROOT, "%.3f", nanos / 1e6);
    }
}
