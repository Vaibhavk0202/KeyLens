package keylens;

import java.net.InetSocketAddress;
import java.util.Arrays;
import keylens.bench.LatencyBench;
import keylens.bench.Workload;
import keylens.cli.Cli;
import keylens.proxy.ProxyMain;
import keylens.server.EventLoopServer;
import keylens.toy.ToyRedis;

/** Starts the phase 1 toy Redis server, or with a command first, the proxy, a small client or a load tool. */
public final class Main {

    private static final String USAGE = """
            usage: java -jar keylens.jar [--port 6380] [--bind 127.0.0.1]                  start the toy server
                   java -jar keylens.jar proxy [--port 6390] [--upstream 127.0.0.1:6379]  start the proxy
                   java -jar keylens.jar cli [-h host] [-p port] [command ...]            talk to either
                   java -jar keylens.jar bench [-h host] [-p port] [--clients 1]          measure latency
                   java -jar keylens.jar workload [-h host] [-p port] [--requests 20000]  send known traffic""";

    public static void main(String[] args) throws Exception {
        String[] rest = args.length > 0 ? Arrays.copyOfRange(args, 1, args.length) : args;
        if (args.length > 0 && args[0].equals("cli")) {
            Cli.main(rest);
            return;
        }
        if (args.length > 0 && args[0].equals("proxy")) {
            ProxyMain.main(rest);
            return;
        }
        if (args.length > 0 && args[0].equals("bench")) {
            LatencyBench.main(rest);
            return;
        }
        if (args.length > 0 && args[0].equals("workload")) {
            Workload.main(rest);
            return;
        }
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
