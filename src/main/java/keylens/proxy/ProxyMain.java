package keylens.proxy;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.time.Duration;

/** Starts the proxy: {@code java -jar keylens.jar proxy [options]}. */
public final class ProxyMain {

    static final String USAGE = "usage: java -jar keylens.jar proxy [--port 6390] [--bind 127.0.0.1] [--upstream 127.0.0.1:6379]";

    private ProxyMain() {
    }

    public static void main(String[] args) throws IOException {
        int port = 6390;
        String bind = "127.0.0.1"; // localhost only by default: the proxy adds no password of its own
        String upstreamText = "127.0.0.1:6379";
        for (int i = 0; i < args.length; i++) {
            String value = i + 1 < args.length ? args[i + 1] : null;
            switch (args[i]) {
                case "--port" -> port = parsePort(value);
                case "--bind" -> bind = required(value);
                case "--upstream" -> upstreamText = required(value);
                default -> exitWithUsage();
            }
            i++;
        }
        InetSocketAddress upstream = parseHostPort(upstreamText);
        if (upstream.isUnresolved()) {
            System.err.println("Unknown host: " + upstream.getHostString());
            System.exit(1);
        }

        ProxyServer server = new ProxyServer(new InetSocketAddress(bind, port), upstream, System.out, Duration.ofSeconds(10));
        System.out.println("KeyLens proxy listening on " + bind + ":" + server.port() + ", forwarding to Redis at "
                + ProxyServer.address(upstream) + " (Ctrl+C to stop)");
        server.assumeUpstreamReachable(checkUpstream(upstream));

        Thread loop = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.close();
            try {
                loop.join(5_000); // let the loop thread print the summary before the JVM exits
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));
        server.run();
        System.out.println();
        server.stats().printSummary(System.out);
    }

    // Tries Redis once at startup, so a missing server is reported before the first app connects.
    private static boolean checkUpstream(InetSocketAddress upstream) {
        try (Socket socket = new Socket()) {
            socket.connect(upstream, 1_000);
            System.out.println("Redis at " + ProxyServer.address(upstream) + " is reachable.");
            return true;
        } catch (IOException e) {
            System.out.println("Warning: can't reach Redis at " + ProxyServer.address(upstream) + " yet (" + e.getMessage()
                    + "). Start it, or point --upstream at it. Until then, each request gets an error reply.");
            return false;
        }
    }

    static InetSocketAddress parseHostPort(String text) {
        int colon = text.lastIndexOf(':');
        String host = colon < 0 ? text : text.substring(0, colon);
        int port = colon < 0 ? 6379 : parsePort(text.substring(colon + 1));
        if (host.isEmpty()) exitWithUsage();
        return new InetSocketAddress(host, port);
    }

    private static int parsePort(String text) {
        try {
            int port = Integer.parseInt(required(text));
            if (port >= 0 && port <= 65535) return port;
        } catch (NumberFormatException e) {
            // reported below
        }
        exitWithUsage();
        return -1; // unreachable
    }

    private static String required(String value) {
        if (value == null) exitWithUsage();
        return value;
    }

    private static void exitWithUsage() {
        System.err.println(USAGE);
        System.exit(2);
    }
}
