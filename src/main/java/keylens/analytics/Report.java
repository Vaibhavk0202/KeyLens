package keylens.analytics;

import java.io.PrintStream;
import java.util.Locale;

/** Prints a {@link Snapshot} as plain-text tables: what the proxy shows when it stops. */
public final class Report {

    private static final int PATTERN_WIDTH = 32;

    private Report() {
    }

    public static void print(Snapshot snapshot, PrintStream out) {
        if (snapshot.commands().isEmpty()) {
            out.println("No replies were timed.");
        } else {
            printPatterns(snapshot, out);
            out.println();
            printCommands(snapshot, out);
        }
        for (PassThroughReason reason : PassThroughReason.values()) {
            long count = snapshot.passThrough(reason);
            if (count > 0) {
                out.println(String.format(Locale.ROOT, "  %,d connection(s) forwarded without timing after %s", count, reason.description()));
            }
        }
        if (snapshot.pushes() > 0) out.println(String.format(Locale.ROOT, "  %,d RESP3 push message(s) forwarded", snapshot.pushes()));
        if (snapshot.recordsDropped() > 0) {
            out.println(String.format(Locale.ROOT, "  %,d request(s) not counted because the analytics thread fell behind",
                    snapshot.recordsDropped()));
        }
        if (snapshot.patternsTracked() >= snapshot.patternLimit()) {
            out.println(String.format(Locale.ROOT, "  Pattern limit of %,d reached: newer patterns count as (other)", snapshot.patternLimit()));
        }
    }

    private static void printPatterns(Snapshot snapshot, PrintStream out) {
        out.println("Per key pattern. Latency is Redis's round trip, from the end of each request to the end of its reply:");
        out.println(String.format(Locale.ROOT, "  %-" + PATTERN_WIDTH + "s %10s %10s %10s %9s %9s %9s %9s",
                "pattern", "requests", "hits", "misses", "hit rate", "p50 ms", "p99 ms", "max ms"));
        for (Snapshot.PatternRow row : snapshot.patterns()) {
            boolean read = row.reads() > 0;
            out.println(String.format(Locale.ROOT, "  %-" + PATTERN_WIDTH + "s %,10d %10s %10s %9s %9s %9s %9s",
                    fit(row.pattern()), row.requests(),
                    read ? String.format(Locale.ROOT, "%,d", row.hits()) : "-",
                    read ? String.format(Locale.ROOT, "%,d", row.misses()) : "-",
                    read ? String.format(Locale.ROOT, "%.1f%%", 100 * row.hitRate()) : "-",
                    millis(row.p50Nanos()), millis(row.p99Nanos()), millis(row.maxNanos())));
        }
    }

    private static void printCommands(Snapshot snapshot, PrintStream out) {
        out.println("Per command:");
        out.println(String.format(Locale.ROOT, "  %-16s %12s %9s %9s %9s %8s", "command", "replies", "p50 ms", "p99 ms", "max ms", "errors"));
        for (Snapshot.CommandRow row : snapshot.commands()) {
            out.println(String.format(Locale.ROOT, "  %-16s %,12d %9s %9s %9s %,8d", row.name(), row.replies(),
                    millis(row.p50Nanos()), millis(row.p99Nanos()), millis(row.maxNanos()), row.errors()));
        }
    }

    private static String fit(String pattern) {
        return pattern.length() <= PATTERN_WIDTH ? pattern : pattern.substring(0, PATTERN_WIDTH - 3) + "...";
    }

    static String millis(long nanos) {
        return String.format(Locale.ROOT, "%.3f", nanos / 1e6);
    }
}
