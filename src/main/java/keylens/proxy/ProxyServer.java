package keylens.proxy;

import java.io.Closeable;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.Iterator;
import java.util.List;
import keylens.resp.RequestFramer;

/**
 * A transparent Redis proxy on one thread. Each app connection gets its own connection to Redis,
 * so transactions, pub/sub, blocking commands and per-connection settings work unchanged. Bytes
 * are forwarded exactly as they arrive; the proxy only frames them to time each request.
 *
 * <p>The loop is the same shape as phase 1's server, with two sockets per client instead of one.
 * See {@link ProxySession} for what happens on each.
 */
public final class ProxyServer implements Closeable {

    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final Selector selector;
    private final ServerSocketChannel listener;
    private final InetSocketAddress upstream;
    private final PrintStream log;
    private final long reportEveryNanos;
    private final CommandTable commands = new CommandTable();
    private final ProxyStats stats = new ProxyStats(commands);
    // For each command id, why it stops one-reply-per-request matching, or null if it doesn't.
    private final PassThroughReason[] passThroughCommands = new PassThroughReason[CommandTable.MAX_COMMANDS];
    private final int clientCommand;
    private boolean upstreamReachable = true; // only so that changes get logged once
    private volatile boolean running = true;

    /**
     * @param reportEvery how often to print a line of recent latency, or {@link Duration#ZERO} for never
     */
    public ProxyServer(InetSocketAddress address, InetSocketAddress upstream, PrintStream log, Duration reportEvery)
            throws IOException {
        this.upstream = upstream;
        this.log = log;
        this.reportEveryNanos = reportEvery.toNanos();
        for (String command : List.of("SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE")) {
            passThroughCommands[commands.idOf(command)] = PassThroughReason.PUB_SUB;
        }
        passThroughCommands[commands.idOf("MONITOR")] = PassThroughReason.MONITOR;
        passThroughCommands[commands.idOf("SYNC")] = PassThroughReason.REPLICATION;
        passThroughCommands[commands.idOf("PSYNC")] = PassThroughReason.REPLICATION;
        clientCommand = commands.idOf("CLIENT");

        selector = Selector.open();
        listener = ServerSocketChannel.open();
        listener.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        listener.bind(address, 511);
        listener.configureBlocking(false);
        listener.register(selector, SelectionKey.OP_ACCEPT);
    }

    /** The port actually bound, which matters when the proxy was started on port 0. */
    public int port() throws IOException {
        return ((InetSocketAddress) listener.getLocalAddress()).getPort();
    }

    /** What the proxy has measured. Read it from another thread only after {@link #run()} has returned. */
    public ProxyStats stats() {
        return stats;
    }

    /** Runs the event loop on the calling thread until {@link #close()} is called. */
    public void run() throws IOException {
        try {
            long nextReport = System.nanoTime() + reportEveryNanos;
            while (running) {
                if (reportEveryNanos > 0) {
                    selector.select(Math.max(1, (nextReport - System.nanoTime()) / 1_000_000));
                } else {
                    selector.select();
                }
                Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
                while (keys.hasNext()) {
                    SelectionKey key = keys.next();
                    keys.remove();
                    if (!key.isValid()) continue;
                    if (key.isAcceptable()) {
                        accept();
                    } else {
                        ((ProxySession) key.attachment()).handle(key);
                    }
                }
                if (reportEveryNanos > 0 && System.nanoTime() - nextReport >= 0) {
                    stats.printInterval(log);
                    nextReport = System.nanoTime() + reportEveryNanos;
                }
            }
        } finally {
            for (SelectionKey key : selector.keys()) {
                closeQuietly(key.channel());
            }
            selector.close();
        }
    }

    /** Stops the loop. Safe to call from any thread. */
    @Override
    public void close() {
        running = false;
        selector.wakeup();
    }

    InetSocketAddress upstream() {
        return upstream;
    }

    CommandTable commands() {
        return commands;
    }

    /** Whether a request makes replies stop matching requests one to one, and why. */
    PassThroughReason passThroughReason(int command, RequestFramer request) {
        if (command == clientCommand && request.argIs(1, "REPLY") && (request.argIs(2, "OFF") || request.argIs(2, "SKIP"))) {
            return PassThroughReason.CLIENT_REPLY;
        }
        return passThroughCommands[command];
    }

    void upstreamConnected() {
        if (!upstreamReachable) {
            upstreamReachable = true;
            log.println(LocalTime.now().format(CLOCK) + "  Redis at " + address(upstream) + " is reachable again");
        }
    }

    void upstreamFailed(String reason) {
        if (upstreamReachable) {
            upstreamReachable = false;
            log.println(LocalTime.now().format(CLOCK) + "  Can't reach Redis at " + address(upstream) + ": " + reason
                    + ". Each request gets an error reply until it is back.");
        }
    }

    /** Sets what the first connection attempt is compared with, so that only changes are logged. */
    void assumeUpstreamReachable(boolean reachable) {
        upstreamReachable = reachable;
    }

    static String address(InetSocketAddress address) {
        return address.getHostString() + ":" + address.getPort();
    }

    private void accept() {
        while (true) {
            SocketChannel client;
            try {
                client = listener.accept();
            } catch (IOException e) {
                log.println("accept failed: " + e.getMessage()); // for example, out of file descriptors
                return;
            }
            if (client == null) return; // no more pending connections
            SocketChannel toRedis = null;
            try {
                client.configureBlocking(false);
                client.setOption(StandardSocketOptions.TCP_NODELAY, true);
                toRedis = SocketChannel.open();
                toRedis.configureBlocking(false);
                toRedis.setOption(StandardSocketOptions.TCP_NODELAY, true);
                new ProxySession(this, stats, client, toRedis).start(selector);
            } catch (IOException e) {
                closeQuietly(client);
                if (toRedis != null) closeQuietly(toRedis);
            }
        }
    }

    static void closeQuietly(java.nio.channels.Channel channel) {
        try {
            channel.close();
        } catch (IOException ignored) {
            // nothing useful to do
        }
    }
}
