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
import keylens.analytics.Analytics;
import keylens.analytics.CommandTable;
import keylens.analytics.PassThroughReason;
import keylens.analytics.Snapshot;
import keylens.resp.RequestFramer;

/**
 * A transparent Redis proxy on one thread. Each app connection gets its own connection to Redis,
 * so transactions, pub/sub, blocking commands and per-connection settings work unchanged. Bytes
 * are forwarded exactly as they arrive; the proxy only frames them to time each request.
 *
 * <p>The loop is the same shape as phase 1's server, with two sockets per client instead of one.
 * See {@link ProxySession} for what happens on each. Counting happens on another thread, in
 * {@link Analytics}, which the loop feeds without ever waiting for it.
 */
public final class ProxyServer implements Closeable {

    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final Selector selector;
    private final ServerSocketChannel listener;
    private final InetSocketAddress upstream;
    private final PrintStream log;
    private final Analytics analytics;
    private final CommandTable commands;
    // For each command id, why it stops one-reply-per-request matching, or null if it doesn't.
    private final PassThroughReason[] passThroughCommands = new PassThroughReason[CommandTable.MAX_COMMANDS];
    private final int clientCommand;
    private boolean upstreamReachable = true; // only so that changes get logged once
    private volatile boolean running = true;

    /**
     * A proxy that counts every request.
     *
     * @param reportEvery how often to print a line about recent traffic, or {@link Duration#ZERO} for never
     */
    public ProxyServer(InetSocketAddress address, InetSocketAddress upstream, PrintStream log, Duration reportEvery)
            throws IOException {
        this(address, upstream, log, reportEvery, true);
    }

    /**
     * @param analyticsOn false to forward and time requests without handing them to the analytics
     *     thread, which only makes sense to measure what that costs
     */
    public ProxyServer(InetSocketAddress address, InetSocketAddress upstream, PrintStream log, Duration reportEvery,
            boolean analyticsOn) throws IOException {
        this.upstream = upstream;
        this.log = log;
        this.analytics = Analytics.start(log, reportEvery, analyticsOn);
        this.commands = analytics.commands();
        for (String command : List.of("SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE")) {
            passThroughCommands[commands.idOf(command)] = PassThroughReason.PUB_SUB;
        }
        passThroughCommands[commands.idOf("MONITOR")] = PassThroughReason.MONITOR;
        passThroughCommands[commands.idOf("SYNC")] = PassThroughReason.REPLICATION;
        passThroughCommands[commands.idOf("PSYNC")] = PassThroughReason.REPLICATION;
        clientCommand = commands.idOf("CLIENT");

        try {
            selector = Selector.open();
            listener = ServerSocketChannel.open();
            listener.setOption(StandardSocketOptions.SO_REUSEADDR, true);
            listener.bind(address, 511);
            listener.configureBlocking(false);
            listener.register(selector, SelectionKey.OP_ACCEPT);
        } catch (IOException e) {
            analytics.close(); // for example, the port is taken
            throw e;
        }
    }

    /** The port actually bound, which matters when the proxy was started on port 0. */
    public int port() throws IOException {
        return ((InetSocketAddress) listener.getLocalAddress()).getPort();
    }

    /** The counting side, for the stats API. */
    public Analytics analytics() {
        return analytics;
    }

    /**
     * Everything measured so far, including every request whose reply has reached its app. Safe
     * to call from any thread, while the proxy runs or after it stopped.
     */
    public Snapshot snapshot() {
        return analytics.snapshot();
    }

    /** Runs the event loop on the calling thread until {@link #close()} is called. */
    public void run() throws IOException {
        try {
            while (running) {
                selector.select();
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
            }
        } finally {
            for (SelectionKey key : selector.keys()) {
                closeQuietly(key.channel());
            }
            selector.close();
            analytics.close(); // snapshot() still counts whatever is left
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
                new ProxySession(this, analytics.connections(), analytics.ring(), client, toRedis).start(selector);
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
