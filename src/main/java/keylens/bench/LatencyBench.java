package keylens.bench;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import org.HdrHistogram.Histogram;
import keylens.resp.ReplyFramer;

/**
 * Measures request latency to the microsecond, to compare Redis directly with Redis behind the
 * proxy. redis-benchmark can't resolve less than about 8 microseconds at these latencies, which is
 * the size of what the proxy adds.
 *
 * <p>Each client sends one request, waits for the whole reply, and records the round trip:
 *
 * <pre>
 * java -jar keylens.jar bench [-h 127.0.0.1] [-p 6379] [--clients 1] [--requests 100000] [--size 64]
 * </pre>
 */
public final class LatencyBench {

    static final String USAGE = "usage: java -jar keylens.jar bench [-h host] [-p port] [--clients 1] [--requests 100000] [--size 64]";

    private LatencyBench() {
    }

    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 6379;
        int clients = 1;
        int requests = 100_000;
        int size = 64;
        try {
            for (int i = 0; i + 1 < args.length; i += 2) {
                switch (args[i]) {
                    case "-h" -> host = args[i + 1];
                    case "-p" -> port = Integer.parseInt(args[i + 1]);
                    case "--clients" -> clients = Integer.parseInt(args[i + 1]);
                    case "--requests" -> requests = Integer.parseInt(args[i + 1]);
                    case "--size" -> size = Integer.parseInt(args[i + 1]);
                    default -> throw new IllegalArgumentException(args[i]);
                }
            }
            if (args.length % 2 != 0 || clients < 1 || requests < clients || size < 0) throw new IllegalArgumentException();
        } catch (IllegalArgumentException e) {
            System.err.println(USAGE);
            System.exit(2);
        }
        String value = "x".repeat(size);
        byte[] set = encode("SET", "bench:key", value);
        byte[] get = encode("GET", "bench:key");
        PrintStream out = System.out;
        out.println(String.format(Locale.ROOT, "%s:%d, %d client(s), %,d requests each for SET and GET, %d-byte value",
                host, port, clients, requests, size));
        report(out, "SET", run(host, port, clients, requests, set));
        report(out, "GET", run(host, port, clients, requests, get));
    }

    // Runs the clients at once and merges what they measured. Each warms up first, untimed.
    private static Histogram run(String host, int port, int clients, int requests, byte[] request) throws Exception {
        List<Client> running = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            running.add(new Client(host, port, request, requests / clients));
        }
        for (Client client : running) client.thread.start();
        Histogram all = new Histogram(TimeUnit.SECONDS.toNanos(10), 3);
        for (Client client : running) {
            client.thread.join();
            if (client.failure != null) throw client.failure;
            all.add(client.latency);
        }
        return all;
    }

    private static void report(PrintStream out, String command, Histogram latency) {
        out.println(String.format(Locale.ROOT, "%s  p50 %s us  p90 %s us  p99 %s us  p99.9 %s us  max %s us",
                command, micros(latency.getValueAtPercentile(50)), micros(latency.getValueAtPercentile(90)),
                micros(latency.getValueAtPercentile(99)), micros(latency.getValueAtPercentile(99.9)), micros(latency.getMaxValue())));
    }

    private static String micros(long nanos) {
        return String.format(Locale.ROOT, "%.1f", nanos / 1000.0);
    }

    static byte[] encode(String... words) {
        StringBuilder text = new StringBuilder("*").append(words.length).append("\r\n");
        for (String word : words) {
            text.append('$').append(word.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(word).append("\r\n");
        }
        return text.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static final class Client implements ReplyFramer.Listener {

        final Thread thread;
        final Histogram latency = new Histogram(TimeUnit.SECONDS.toNanos(10), 3);
        Exception failure;

        private final String host;
        private final int port;
        private final byte[] request;
        private final int count;
        private final ReplyFramer framer = new ReplyFramer();
        private boolean replied;

        Client(String host, int port, byte[] request, int count) {
            this.host = host;
            this.port = port;
            this.request = request;
            this.count = count;
            this.thread = new Thread(this::runSafely, "bench-client");
        }

        @Override
        public void onReply(ReplyFramer reply) {
            replied = true;
        }

        private void runSafely() {
            try {
                run();
            } catch (Exception e) {
                failure = e;
            }
        }

        private void run() throws IOException {
            try (Socket socket = new Socket(host, port)) {
                socket.setTcpNoDelay(true);
                InputStream in = socket.getInputStream();
                OutputStream out = socket.getOutputStream();
                byte[] buffer = new byte[64 * 1024];
                ByteBuffer wrapped = ByteBuffer.wrap(buffer);
                int warmup = Math.min(count, 20_000);
                for (int i = 0; i < warmup + count; i++) {
                    long start = System.nanoTime();
                    out.write(request);
                    replied = false;
                    while (!replied) {
                        int n = in.read(buffer);
                        if (n < 0) throw new IOException("the server closed the connection");
                        framer.feed(wrapped, 0, n, this);
                    }
                    long nanos = System.nanoTime() - start;
                    if (i >= warmup) latency.recordValue(Math.min(nanos, latency.getHighestTrackableValue()));
                }
            }
        }
    }
}
