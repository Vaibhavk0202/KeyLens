package keylens;

import java.io.IOException;
import java.net.InetSocketAddress;
import keylens.server.EventLoopServer;
import keylens.toy.ToyRedis;

/** Starts the phase 1 toy Redis server. */
public final class Main {

    private static final String USAGE = "usage: java -jar keylens.jar [--port 6380] [--bind 127.0.0.1]";

    public static void main(String[] args) throws IOException {
        int port = 6380;
        String bind = "127.0.0.1"; // localhost only by default, like Redis's protected mode
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--port" -> port = parsePort(valueAfter(args, i++));
                case "--bind" -> bind = valueAfter(args, i++);
                default -> exitWithUsage();
            }
        }
        ToyRedis redis = new ToyRedis(System::currentTimeMillis);
        EventLoopServer server = new EventLoopServer(new InetSocketAddress(bind, port), redis,
                redis::activeExpireCycle, ToyRedis.ACTIVE_EXPIRE_INTERVAL);
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));
        System.out.println("Toy Redis listening on " + bind + ":" + server.port() + " (Ctrl+C to stop)");
        server.run();
    }

    private static String valueAfter(String[] args, int i) {
        if (i + 1 >= args.length) exitWithUsage();
        return args[i + 1];
    }

    private static int parsePort(String text) {
        try {
            return Integer.parseInt(text);
        } catch (NumberFormatException e) {
            exitWithUsage();
            return -1; // unreachable
        }
    }

    private static void exitWithUsage() {
        System.err.println(USAGE);
        System.exit(2);
    }
}
