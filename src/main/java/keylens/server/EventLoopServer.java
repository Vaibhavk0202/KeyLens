package keylens.server;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.time.Duration;
import java.util.Iterator;
import keylens.resp.RespProtocolException;

/**
 * A single-threaded, non-blocking TCP server. One thread owns every connection and runs every
 * command, so command handlers never need locks. Real Redis works the same way.
 *
 * <p>For each readable client, the loop reads once, runs every complete command in what arrived
 * (pipelining), then sends all of their replies with one write.
 *
 * <p>The loop can also run a timer task at a fixed interval, between batches of commands, like
 * Redis's serverCron. It runs on the same thread, so it needs no locks either.
 */
public final class EventLoopServer implements Closeable {

    private static final int READ_BUFFER_SIZE = 16 * 1024;
    /** A client whose unread replies grow past this is disconnected, like Redis's output buffer limit. */
    private static final int MAX_PENDING_REPLY_BYTES = 64 * 1024 * 1024;

    private final CommandHandler handler;
    private final Runnable timer; // null when there is none
    private final long timerIntervalNanos;
    private final Selector selector;
    private final ServerSocketChannel listener;
    // Shared by every connection: the parser consumes each byte it is given, so nothing is left behind.
    private final ByteBuffer readBuffer = ByteBuffer.allocateDirect(READ_BUFFER_SIZE);
    private volatile boolean running = true;

    public EventLoopServer(InetSocketAddress address, CommandHandler handler) throws IOException {
        this(address, handler, null, null);
    }

    /**
     * @param timer    runs on the event-loop thread about once every {@code interval}, even when no
     *                 client sends anything; it should finish quickly, since clients wait while it runs
     * @param interval how long to wait after one run of {@code timer} before the next
     */
    public EventLoopServer(InetSocketAddress address, CommandHandler handler, Runnable timer, Duration interval)
            throws IOException {
        if (timer != null && (interval == null || interval.isNegative() || interval.isZero())) {
            throw new IllegalArgumentException("a timer needs a positive interval");
        }
        this.handler = handler;
        this.timer = timer;
        this.timerIntervalNanos = timer == null ? 0 : interval.toNanos();
        this.selector = Selector.open();
        this.listener = ServerSocketChannel.open();
        listener.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        listener.bind(address, 511);
        listener.configureBlocking(false);
        listener.register(selector, SelectionKey.OP_ACCEPT);
    }

    /** The port actually bound, which matters when the server was started on port 0. */
    public int port() throws IOException {
        return ((InetSocketAddress) listener.getLocalAddress()).getPort();
    }

    /** Runs the event loop on the calling thread until {@link #close()} is called. */
    public void run() throws IOException {
        long timerDueAt = System.nanoTime() + timerIntervalNanos;
        try {
            while (running) {
                waitForEvents(timerDueAt);
                Iterator<SelectionKey> keys = selector.selectedKeys().iterator();
                while (keys.hasNext()) {
                    SelectionKey key = keys.next();
                    keys.remove();
                    if (!key.isValid()) continue;
                    if (key.isAcceptable()) {
                        accept();
                        continue;
                    }
                    Connection connection = (Connection) key.attachment();
                    try {
                        if (key.isReadable()) read(key, connection);
                        if (key.isValid() && key.isWritable()) write(key, connection);
                    } catch (IOException e) {
                        close(key, connection); // the client went away mid-read or mid-write
                    }
                }
                if (timer != null && System.nanoTime() - timerDueAt >= 0) {
                    runTimer();
                    // Counted from the end of this run, so a late run is not followed by a burst of catch-up runs.
                    timerDueAt = System.nanoTime() + timerIntervalNanos;
                }
            }
        } finally {
            for (SelectionKey key : selector.keys()) {
                key.channel().close();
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

    /** Waits until a socket is ready or, if there is a timer, until it is due, whichever comes first. */
    private void waitForEvents(long timerDueAt) throws IOException {
        if (timer == null) {
            selector.select();
            return;
        }
        long waitNanos = timerDueAt - System.nanoTime();
        if (waitNanos <= 0) {
            selector.selectNow(); // select(0) would wait forever
        } else {
            selector.select((waitNanos + 999_999) / 1_000_000); // rounded up, so the timer is due on waking
        }
    }

    private void runTimer() {
        try {
            timer.run();
        } catch (RuntimeException e) {
            e.printStackTrace(); // a failing timer must not take down the server either
        }
    }

    private void accept() {
        while (true) {
            SocketChannel channel;
            try {
                channel = listener.accept();
            } catch (IOException e) {
                System.err.println("accept failed: " + e.getMessage()); // for example, out of file descriptors
                return;
            }
            if (channel == null) return; // no more pending connections
            try {
                channel.configureBlocking(false);
                channel.setOption(StandardSocketOptions.TCP_NODELAY, true);
                channel.register(selector, SelectionKey.OP_READ, new Connection(channel));
            } catch (IOException e) {
                closeQuietly(channel);
            }
        }
    }

    private void read(SelectionKey key, Connection connection) throws IOException {
        readBuffer.clear();
        if (connection.channel.read(readBuffer) == -1) { // the client closed its side
            close(key, connection);
            return;
        }
        readBuffer.flip();
        try {
            byte[][] command;
            while ((command = connection.parser.next(readBuffer)) != null) {
                runCommand(command, connection);
            }
        } catch (RespProtocolException e) {
            connection.replies.error("ERR " + e.getMessage());
            connection.closeAfterWrite = true; // like Redis: send the error, then hang up
        }
        write(key, connection);
    }

    private void runCommand(byte[][] command, Connection connection) {
        try {
            handler.handle(command, connection.replies);
        } catch (RuntimeException e) {
            // A bug in one command must not take down the server.
            e.printStackTrace();
            connection.replies.error("ERR internal error: " + e);
        }
    }

    private void write(SelectionKey key, Connection connection) throws IOException {
        boolean done = connection.replies.pending() == 0 || connection.replies.writeTo(connection.channel);
        if (connection.replies.pending() > MAX_PENDING_REPLY_BYTES || (done && connection.closeAfterWrite)) {
            close(key, connection);
            return;
        }
        int interest = connection.closeAfterWrite ? 0 : SelectionKey.OP_READ;
        if (!done) interest |= SelectionKey.OP_WRITE; // the socket is full: finish when it drains
        key.interestOps(interest);
    }

    private static void close(SelectionKey key, Connection connection) {
        key.cancel();
        closeQuietly(connection.channel);
    }

    private static void closeQuietly(SocketChannel channel) {
        try {
            channel.close();
        } catch (IOException ignored) {
            // nothing useful to do
        }
    }
}
