package keylens.analytics;

import java.io.Closeable;
import java.io.PrintStream;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.PackedHistogram;

/**
 * The counting side of the proxy. The event loop hands it one {@link RequestRecord} per timed
 * request through a {@link RecordRing}, and never waits for it; this thread turns each record's
 * key into a pattern and counts hits, misses, bytes and latency per pattern and per command.
 *
 * <p>All counters change under one lock, which the analytics thread takes once per batch of
 * records. {@link #snapshot()} takes the same lock and first counts every record published so
 * far, so a snapshot includes every request whose reply has already reached the app. It works
 * from any thread, and still works after {@link #close()}.
 */
public final class Analytics implements Closeable {

    /** Records the ring holds: 8 MB, enough for about 60 ms at a million requests per second. */
    public static final int RING_CAPACITY = 1 << 16;
    /** Key patterns kept; newer ones count as "(other)". */
    public static final int MAX_PATTERNS = 1000;

    private static final long HIGHEST_NANOS = TimeUnit.HOURS.toNanos(1);
    // How long to nap when the ring is empty. The ring holds 65 ms of traffic at a million requests
    // per second, so napping a millisecond loses nothing, and an idle proxy wakes only 1,000 times a second.
    private static final long IDLE_PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    private static final int BATCH = 256; // records counted before handing their slots back to the writer
    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final RecordRing ring;
    private final boolean recording;
    private final CommandTable commands = new CommandTable();
    private final ConnectionCounters connections = new ConnectionCounters();
    private final PrintStream log;
    private final long reportEveryNanos;
    private final Instant since = Instant.now();
    private final long sinceNanos = System.nanoTime();
    private final ReentrantLock lock = new ReentrantLock(true); // fair, so a snapshot never waits behind many batches
    private final Thread thread;
    private volatile boolean running = true;

    // Everything below changes only while `lock` is held.
    private final PatternTable patterns;
    private final byte[] pattern = new byte[KeyPatterns.MAX_PATTERN_BYTES];
    private final Histogram[] commandLatency = new Histogram[CommandTable.MAX_COMMANDS];
    private final long[] commandErrors = new long[CommandTable.MAX_COMMANDS];
    private final CommandKinds.Read[] readKinds = new CommandKinds.Read[CommandTable.MAX_COMMANDS];
    private final long[] requests;
    private final long[] reads;
    private final long[] hits;
    private final long[] errors;
    private final long[] requestBytes;
    private final long[] replyBytes;
    private final Histogram[] patternLatency;
    private final Histogram recent = new Histogram(HIGHEST_NANOS, 2); // since the last interval report
    private long recentReads;
    private long recentHits;
    private long recentSince = sinceNanos;
    private long processed;

    private Analytics(PrintStream log, Duration reportEvery, boolean recording, int ringCapacity, int maxPatterns) {
        this.log = log;
        this.reportEveryNanos = reportEvery.toNanos();
        this.recording = recording;
        this.ring = new RecordRing(recording ? ringCapacity : 1); // with recording off, nothing writes to it
        this.patterns = new PatternTable(maxPatterns);
        int size = maxPatterns + 2;
        requests = new long[size];
        reads = new long[size];
        hits = new long[size];
        errors = new long[size];
        requestBytes = new long[size];
        replyBytes = new long[size];
        patternLatency = new Histogram[size];
        thread = new Thread(this::loop, "analytics");
        thread.setDaemon(true);
    }

    /**
     * Starts the analytics thread.
     *
     * @param reportEvery how often to print a line about recent traffic, or {@link Duration#ZERO} for never
     * @param recording false to have the proxy hand over no records at all, to measure what counting
     *     costs; then no thread starts either
     */
    public static Analytics start(PrintStream log, Duration reportEvery, boolean recording) {
        return start(log, reportEvery, recording, RING_CAPACITY, MAX_PATTERNS);
    }

    static Analytics start(PrintStream log, Duration reportEvery, boolean recording, int ringCapacity, int maxPatterns) {
        Analytics analytics = new Analytics(log, reportEvery, recording, ringCapacity, maxPatterns);
        if (recording) analytics.thread.start();
        return analytics;
    }

    /** Where the event loop writes its records, or null when recording is off. */
    public RecordRing ring() {
        return recording ? ring : null;
    }

    /** Command names and ids, shared with the event loop, which adds to it. */
    public CommandTable commands() {
        return commands;
    }

    public ConnectionCounters connections() {
        return connections;
    }

    /** Counts every record published so far, then returns all the numbers. Safe from any thread. */
    public Snapshot snapshot() {
        lock.lock();
        try {
            drain(ring.available());
            return build();
        } finally {
            lock.unlock();
        }
    }

    /** Stops the analytics thread. Records published later are still counted by {@link #snapshot()}. */
    @Override
    public void close() {
        running = false;
        LockSupport.unpark(thread);
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void loop() {
        long nextReport = sinceNanos + reportEveryNanos;
        while (running) {
            int counted;
            lock.lock();
            try {
                counted = drain(ring.capacity());
                if (reportEveryNanos > 0 && System.nanoTime() - nextReport >= 0) {
                    printInterval();
                    nextReport = System.nanoTime() + reportEveryNanos;
                }
            } finally {
                lock.unlock();
            }
            if (counted == 0) LockSupport.parkNanos(IDLE_PARK_NANOS);
        }
    }

    // Counts up to `max` waiting records, handing their slots back in batches. Call with the lock held.
    private int drain(int max) {
        byte[] buffer = ring.buffer();
        int total = 0;
        while (total < max) {
            int n = Math.min(Math.min(ring.available(), BATCH), max - total);
            if (n == 0) break;
            for (int i = 0; i < n; i++) count(buffer, ring.offset(i));
            ring.release(n);
            total += n;
        }
        processed += total;
        return total;
    }

    private void count(byte[] b, int at) {
        int command = RequestRecord.command(b, at);
        long latency = Math.min(Math.max(RequestRecord.latencyNanos(b, at), 0), HIGHEST_NANOS);
        int flags = RequestRecord.flags(b, at);
        boolean error = (flags & RequestRecord.ERROR) != 0;

        Histogram histogram = commandLatency[command];
        if (histogram == null) {
            histogram = new Histogram(HIGHEST_NANOS, 2); // 2 significant digits: within 1%
            commandLatency[command] = histogram;
        }
        histogram.recordValue(latency);
        recent.recordValue(latency);
        if (error) commandErrors[command]++;

        int id;
        if ((flags & RequestRecord.HAS_KEY) == 0) {
            id = PatternTable.NO_KEY;
        } else {
            boolean truncated = (flags & RequestRecord.KEY_TRUNCATED) != 0;
            int length = KeyPatterns.normalize(b, at + RequestRecord.KEY, RequestRecord.keyLength(b, at), truncated, pattern);
            id = patterns.idOf(pattern, length);
        }
        requests[id]++;
        requestBytes[id] += RequestRecord.requestBytes(b, at);
        replyBytes[id] += RequestRecord.replyBytes(b, at);
        Histogram perPattern = patternLatency[id];
        if (perPattern == null) {
            perPattern = new PackedHistogram(HIGHEST_NANOS, 2); // grows with the latencies seen, so 1,000 stay small
            patternLatency[id] = perPattern;
        }
        perPattern.recordValue(latency);
        if (error) {
            errors[id]++;
            return;
        }
        switch (readKind(command)) {
            case VALUE -> read(id, 1, (flags & RequestRecord.NIL) != 0 ? 1 : 0);
            case COLLECTION -> {
                boolean empty = (flags & RequestRecord.NIL) != 0 || RequestRecord.replyLength(b, at) == 0;
                read(id, 1, empty ? 1 : 0);
            }
            case ITEMS -> {
                int items = RequestRecord.replyLength(b, at);
                if (RequestRecord.replyType(b, at) == '*' && items > 0) read(id, items, RequestRecord.nilItems(b, at));
            }
            case NONE -> {
                // a write or other command: no hit or miss
            }
        }
    }

    private void read(int id, long count, long misses) {
        reads[id] += count;
        hits[id] += count - misses;
        recentReads += count;
        recentHits += count - misses;
    }

    private CommandKinds.Read readKind(int command) {
        CommandKinds.Read kind = readKinds[command];
        if (kind == null) {
            kind = CommandKinds.read(commands.name(command));
            readKinds[command] = kind;
        }
        return kind;
    }

    private Snapshot build() {
        List<Snapshot.CommandRow> commandRows = new ArrayList<>();
        for (int id = 0; id < commandLatency.length; id++) {
            Histogram h = commandLatency[id];
            if (h == null) continue;
            commandRows.add(new Snapshot.CommandRow(commands.name(id), h.getTotalCount(), commandErrors[id],
                    h.getValueAtPercentile(50), h.getValueAtPercentile(90), h.getValueAtPercentile(99),
                    h.getValueAtPercentile(99.9), h.getMaxValue()));
        }
        commandRows.sort(Comparator.comparingLong(Snapshot.CommandRow::replies).reversed().thenComparing(Snapshot.CommandRow::name));

        List<Snapshot.PatternRow> patternRows = new ArrayList<>();
        for (int id = 0; id < patterns.size(); id++) {
            if (requests[id] == 0) continue;
            Histogram h = patternLatency[id];
            patternRows.add(new Snapshot.PatternRow(patterns.name(id), requests[id], reads[id], hits[id], reads[id] - hits[id],
                    errors[id], requestBytes[id], replyBytes[id],
                    h.getValueAtPercentile(50), h.getValueAtPercentile(99), h.getMaxValue()));
        }
        patternRows.sort(Comparator.comparingLong(Snapshot.PatternRow::requests).reversed().thenComparing(Snapshot.PatternRow::pattern));

        Map<PassThroughReason, Long> passThrough = new EnumMap<>(PassThroughReason.class);
        for (PassThroughReason reason : PassThroughReason.values()) {
            long count = connections.passThroughConnections(reason);
            if (count > 0) passThrough.put(reason, count);
        }
        return new Snapshot(since, Duration.ofNanos(System.nanoTime() - sinceNanos), processed, ring.dropped(), ring.capacity(),
                connections.opened(), connections.open(), connections.pushes(), Map.copyOf(passThrough),
                patterns.limit(), patterns.size() - 2, List.copyOf(commandRows), List.copyOf(patternRows));
    }

    // One line about the replies since the last report, if there were any.
    private void printInterval() {
        long now = System.nanoTime();
        long count = recent.getTotalCount();
        if (count > 0) {
            double seconds = (now - recentSince) / 1e9;
            String hitRate = recentReads == 0 ? ""
                    : String.format(Locale.ROOT, ", hit rate %.1f%% of %,d reads", 100.0 * recentHits / recentReads, recentReads);
            log.println(String.format(Locale.ROOT, "%s  %,d replies in %.0f s (%,.0f/s), Redis round trip p50 %s ms, p99 %s ms, max %s ms%s",
                    LocalTime.now().format(CLOCK), count, seconds, count / seconds, Report.millis(recent.getValueAtPercentile(50)),
                    Report.millis(recent.getValueAtPercentile(99)), Report.millis(recent.getMaxValue()), hitRate));
        }
        recent.reset();
        recentReads = 0;
        recentHits = 0;
        recentSince = now;
    }
}
