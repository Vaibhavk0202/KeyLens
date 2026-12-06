package keylens.bench;

import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import keylens.resp.ReplyFramer;

/**
 * A scripted workload with known key patterns and known hit rates. It counts hits and misses
 * itself, from the replies it receives, so the proxy's per-pattern numbers can be checked against
 * an independent count:
 *
 * <pre>
 * java -jar keylens.jar workload [-h 127.0.0.1] [-p 6390] [--requests 20000] [--seed 1]
 * </pre>
 *
 * <p>It first deletes and then stores its keys, then reads more keys than it stored, so each
 * pattern gets its own hit rate. It uses only DEL, SET and GET, so it also runs against phase
 * 1's toy server, and sends requests in pipelined batches of {@value #BATCH}.
 */
public final class Workload {

    static final String USAGE = "usage: java -jar keylens.jar workload [-h host] [-p port] [--requests 20000] [--seed 1]";

    /** Requests sent with one key pattern, and the hits and misses among their replies. */
    public record Tally(String pattern, long requests, long reads, long hits, long misses) {
        public double hitRate() {
            return reads == 0 ? Double.NaN : (double) hits / reads;
        }
    }

    // Each pattern: how many keys are stored, and how many different ones are read. Reading more
    // than were stored gives the expected hit rate, such as 1,000 of 1,600 users: about 62%.
    private static final int USERS_STORED = 1_000;
    private static final int USERS_READ = 1_600;
    private static final int SESSIONS_STORED = 300;
    private static final int SESSIONS_READ = 1_000;
    private static final int PRODUCTS_STORED = 200;
    private static final int PRODUCTS_READ = 220;
    private static final int CARTS = 500;

    private static final String[] PATTERNS = {"user:{id}:profile", "session:{id}", "product:{id}", "config:feature-flags", "cart:{id}"};
    private static final int USER = 0;
    private static final int SESSION = 1;
    private static final int PRODUCT = 2;
    private static final int CONFIG = 3;
    private static final int CART = 4;

    private static final int BATCH = 64;

    private Workload() {
    }

    public static void main(String[] args) throws IOException {
        String host = "127.0.0.1";
        int port = 6390;
        int requests = 20_000;
        long seed = 1;
        try {
            for (int i = 0; i + 1 < args.length; i += 2) {
                switch (args[i]) {
                    case "-h" -> host = args[i + 1];
                    case "-p" -> port = Integer.parseInt(args[i + 1]);
                    case "--requests" -> requests = Integer.parseInt(args[i + 1]);
                    case "--seed" -> seed = Long.parseLong(args[i + 1]);
                    default -> throw new IllegalArgumentException(args[i]);
                }
            }
            if (args.length % 2 != 0 || requests < 0) throw new IllegalArgumentException();
        } catch (IllegalArgumentException e) {
            System.err.println(USAGE);
            System.exit(2);
        }
        PrintStream out = System.out;
        List<Tally> tallies = run(host, port, requests, seed);
        long total = 0;
        for (Tally tally : tallies) total += tally.requests();
        out.println(String.format(Locale.ROOT, "Sent %,d requests to %s:%d: %,d to set up the keys, then %,d reads and writes (seed %d).",
                total, host, port, total - requests, requests, seed));
        out.println("Hand count, from the replies this client received:");
        out.println(String.format(Locale.ROOT, "  %-24s %10s %10s %10s %10s %9s", "pattern", "requests", "reads", "hits", "misses", "hit rate"));
        for (Tally tally : tallies) {
            boolean read = tally.reads() > 0;
            out.println(String.format(Locale.ROOT, "  %-24s %,10d %,10d %10s %10s %9s", tally.pattern(), tally.requests(), tally.reads(),
                    read ? String.format(Locale.ROOT, "%,d", tally.hits()) : "-",
                    read ? String.format(Locale.ROOT, "%,d", tally.misses()) : "-",
                    read ? String.format(Locale.ROOT, "%.1f%%", 100 * tally.hitRate()) : "-"));
        }
        out.println("If these went through the proxy, its per-pattern numbers should match exactly. See them at");
        out.println("http://127.0.0.1:9390/ (the proxy's default --api address), or stop the proxy with Ctrl+C.");
    }

    /** Runs the workload and returns what it counted, one tally per pattern. */
    public static List<Tally> run(String host, int port, int requests, long seed) throws IOException {
        try (Connection redis = new Connection(host, port)) {
            setUp(redis);
            SplittableRandom random = new SplittableRandom(seed);
            for (int i = 0; i < requests; i++) {
                int dice = random.nextInt(100);
                if (dice < 40) {
                    redis.send(USER, true, "GET", user(1 + random.nextInt(USERS_READ)));
                } else if (dice < 65) {
                    redis.send(SESSION, true, "GET", session(1 + random.nextInt(SESSIONS_READ)));
                } else if (dice < 85) {
                    redis.send(PRODUCT, true, "GET", product(1 + random.nextInt(PRODUCTS_READ)));
                } else if (dice < 95) {
                    redis.send(CONFIG, true, "GET", "config:feature-flags");
                } else {
                    redis.send(CART, false, "SET", cart(1 + random.nextInt(CARTS)), "[\"sku-1\",\"sku-2\"]");
                }
            }
            redis.flush();
            List<Tally> tallies = new ArrayList<>();
            for (int p = 0; p < PATTERNS.length; p++) {
                tallies.add(new Tally(PATTERNS[p], redis.requests[p], redis.reads[p], redis.reads[p] - redis.misses[p], redis.misses[p]));
            }
            return tallies;
        }
    }

    /** The tallies by pattern, for looking one up. */
    public static Map<String, Tally> byPattern(List<Tally> tallies) {
        Map<String, Tally> map = new LinkedHashMap<>();
        for (Tally tally : tallies) map.put(tally.pattern(), tally);
        return map;
    }

    // Deletes every key the workload may touch, so hits depend only on what it stores next.
    private static void setUp(Connection redis) throws IOException {
        deleteAll(redis, USER, USERS_READ, Workload::user);
        deleteAll(redis, SESSION, SESSIONS_READ, Workload::session);
        deleteAll(redis, PRODUCT, PRODUCTS_READ, Workload::product);
        deleteAll(redis, CART, CARTS, Workload::cart);
        redis.send(CONFIG, false, "DEL", "config:feature-flags");
        for (int i = 1; i <= USERS_STORED; i++) {
            redis.send(USER, false, "SET", user(i), "{\"name\":\"user " + i + "\",\"plan\":\"" + (i % 7 == 0 ? "pro" : "free") + "\"}");
        }
        for (int i = 1; i <= SESSIONS_STORED; i++) {
            redis.send(SESSION, false, "SET", session(i), "{\"user\":" + i + "}", "EX", "3600");
        }
        for (int i = 1; i <= PRODUCTS_STORED; i++) {
            redis.send(PRODUCT, false, "SET", product(i), "{\"title\":\"product " + i + "\",\"text\":\"" + "x".repeat(400) + "\"}");
        }
        redis.send(CONFIG, false, "SET", "config:feature-flags", "{\"newCheckout\":true}");
    }

    private interface KeyName {
        String of(int id);
    }

    private static void deleteAll(Connection redis, int pattern, int count, KeyName name) throws IOException {
        for (int first = 1; first <= count; first += 100) {
            List<String> words = new ArrayList<>();
            words.add("DEL");
            for (int id = first; id < first + 100 && id <= count; id++) words.add(name.of(id));
            redis.send(pattern, false, words.toArray(String[]::new));
        }
    }

    static String user(int id) {
        return "user:" + id + ":profile";
    }

    // Session ids look like random tokens: 16 hex digits.
    static String session(int id) {
        return String.format(Locale.ROOT, "session:%016x", id * 0x9E3779B97F4A7C15L);
    }

    static String product(int id) {
        return "product:" + id;
    }

    static String cart(int id) {
        return "cart:" + id;
    }

    /** One connection, sending requests in pipelined batches and counting the replies. */
    private static final class Connection implements Closeable, ReplyFramer.Listener {

        final long[] requests = new long[PATTERNS.length];
        final long[] reads = new long[PATTERNS.length];
        final long[] misses = new long[PATTERNS.length];

        private final Socket socket;
        private final InputStream in;
        private final OutputStream out;
        private final ByteArrayOutputStream pending = new ByteArrayOutputStream();
        private final int[] batchPatterns = new int[BATCH];
        private final boolean[] batchReads = new boolean[BATCH];
        private final ReplyFramer framer = new ReplyFramer();
        private final byte[] buffer = new byte[64 * 1024];
        private int queued;
        private int answered;
        private String error;

        Connection(String host, int port) throws IOException {
            socket = new Socket(host, port);
            socket.setTcpNoDelay(true);
            in = socket.getInputStream();
            out = socket.getOutputStream();
        }

        void send(int pattern, boolean read, String... words) throws IOException {
            pending.writeBytes(LatencyBench.encode(words));
            batchPatterns[queued] = pattern;
            batchReads[queued] = read;
            if (++queued == BATCH) flush();
        }

        void flush() throws IOException {
            if (queued == 0) return;
            pending.writeTo(out);
            out.flush();
            pending.reset();
            answered = 0;
            ByteBuffer wrapped = ByteBuffer.wrap(buffer);
            while (answered < queued) {
                int n = in.read(buffer);
                if (n < 0) throw new IOException("the server closed the connection");
                framer.feed(wrapped, 0, n, this);
                if (framer.error() != null) throw new IOException("bad reply: " + framer.error());
            }
            queued = 0;
            if (error != null) throw new IOException("unexpected error reply: " + error);
        }

        @Override
        public void onReply(ReplyFramer reply) {
            int i = answered++;
            int pattern = batchPatterns[i];
            requests[pattern]++;
            if (reply.isError() && error == null) error = "reply " + reply.type() + " to a request for " + PATTERNS[pattern];
            if (batchReads[i]) {
                reads[pattern]++;
                if (reply.isNull()) misses[pattern]++;
            }
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }
}
