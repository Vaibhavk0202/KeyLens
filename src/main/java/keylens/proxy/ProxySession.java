package keylens.proxy;

import java.io.IOException;
import java.net.ConnectException;
import java.nio.ByteBuffer;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import keylens.analytics.CommandTable;
import keylens.analytics.ConnectionCounters;
import keylens.analytics.PassThroughReason;
import keylens.analytics.RecordRing;
import keylens.analytics.RequestRecord;
import keylens.resp.ReplyFramer;
import keylens.resp.RequestFramer;

/**
 * One app connection and its own connection to Redis.
 *
 * <p>Each direction has one fixed buffer. Bytes are read into it, framed where they lie, and
 * written to the other socket from the same buffer, so they are never copied in Java. When a
 * buffer is full the proxy stops reading that side, which pushes back on the sender through TCP
 * instead of buffering without limit: memory per connection stays at two buffers.
 *
 * <p>Timing: each complete request goes into a FIFO with the time it arrived. Redis answers a
 * connection's requests in order, so each complete reply belongs to the oldest entry. The pair
 * then becomes one record in the analytics ring; all the counting happens on that other thread.
 */
final class ProxySession implements RequestFramer.Listener, ReplyFramer.Listener {

    static final int BUFFER_SIZE = 16 * 1024;
    /** While Redis is unreachable, stop reading requests once this many error replies are waiting. */
    private static final int MAX_OWED_ERRORS = 1024;

    private final ProxyServer server;
    private final ConnectionCounters counters;
    private final RecordRing records; // null when analytics recording is off
    private final SocketChannel client;
    private final SocketChannel redis;
    private SelectionKey clientKey;
    private SelectionKey redisKey; // null once Redis turned out to be unreachable

    // Both buffers stay in "fill" mode: bytes waiting to be written are [0, position).
    private final ByteBuffer toRedis = ByteBuffer.allocateDirect(BUFFER_SIZE);
    private final ByteBuffer toClient = ByteBuffer.allocateDirect(BUFFER_SIZE);

    private final RequestFramer requests = new RequestFramer();
    private final ReplyFramer replies = new ReplyFramer();
    private final InFlight inFlight = new InFlight();
    private long batchNanos; // when the bytes being framed were read

    private boolean connected;
    private boolean clientDone; // the app closed its side
    private boolean redisDone;  // Redis closed its side
    private boolean redisOutputShut;
    private boolean closed;

    private boolean timing = true;     // replies are being matched to requests
    private boolean stopTimingSoon;    // a request broke one-reply-per-request: stop once earlier replies are in

    private byte[] unreachableReply;   // set when Redis can't be reached: what each request gets instead
    private int owedErrors;

    ProxySession(ProxyServer server, ConnectionCounters counters, RecordRing records, SocketChannel client, SocketChannel redis) {
        this.server = server;
        this.counters = counters;
        this.records = records;
        this.client = client;
        this.redis = redis;
    }

    void start(Selector selector) throws IOException {
        clientKey = client.register(selector, 0, this);
        counters.connectionOpened();
        try {
            connected = redis.connect(server.upstream());
            redisKey = redis.register(selector, 0, this);
            if (connected) server.upstreamConnected();
        } catch (IOException e) {
            redisUnreachable(e); // some failures, like "network unreachable", are known at once
        }
        updateInterest();
    }

    /** Handles whatever {@code key}, one of this session's two sockets, is ready for. */
    void handle(SelectionKey key) {
        try {
            if (key == redisKey) {
                if (key.isConnectable()) finishConnect();
                if (!closed && redisKey != null && key.isReadable()) readRedis();
                if (!closed && redisKey != null && key.isValid() && key.isWritable()) writeRedis();
            } else {
                if (key.isReadable()) readClient();
                if (!closed && key.isValid() && key.isWritable()) writeClient();
            }
            if (!closed) updateInterest();
        } catch (IOException e) {
            close(); // either side went away mid-read or mid-write
        }
    }

    @Override
    public void onRequest(RequestFramer request) {
        if (unreachableReply != null) {
            owedErrors++;
            return;
        }
        if (stopTimingSoon) return;
        CommandTable commands = server.commands();
        int command = request.truncated(0) ? CommandTable.OTHER : commands.idOf(request.captured(0), request.capturedLength(0));
        PassThroughReason reason = server.passThroughReason(command, request);
        if (reason != null) {
            stopTiming(reason);
            return;
        }
        int keyArgument = records == null ? 0 : commands.keyArgument(command);
        boolean added;
        if (keyArgument > 0 && keyArgument < request.argCount()) {
            int flags = RequestRecord.HAS_KEY | (request.truncated(keyArgument) ? RequestRecord.KEY_TRUNCATED : 0);
            added = inFlight.add(batchNanos, command, request.requestBytes(), request.captured(keyArgument),
                    request.capturedLength(keyArgument), flags);
        } else {
            added = inFlight.add(batchNanos, command, request.requestBytes(), null, 0, 0);
        }
        if (!added) stopTiming(PassThroughReason.TOO_MANY_IN_FLIGHT);
    }

    @Override
    public void onReply(ReplyFramer reply) {
        if (reply.isPush()) {
            counters.push(); // RESP3 pushes answer no request
            return;
        }
        if (inFlight.isEmpty()) {
            stopTiming(PassThroughReason.UNEXPECTED_REPLY); // the queue is empty, so this stops at once
            return;
        }
        if (records != null) record(reply);
        inFlight.removeOldest();
        if (stopTimingSoon && inFlight.isEmpty()) {
            timing = false;
            replies.stop(); // what follows can't be matched to requests
        }
    }

    // Hands the oldest request and its reply to the analytics thread. Never waits: if the ring is
    // full, the record is dropped, and the ring counts it.
    private void record(ReplyFramer reply) {
        int at = records.claim();
        if (at < 0) return;
        byte[] buffer = records.buffer();
        int flags = inFlight.oldestKeyFlags() | (reply.isError() ? RequestRecord.ERROR : 0) | (reply.isNull() ? RequestRecord.NIL : 0);
        RequestRecord.write(buffer, at, batchNanos, batchNanos - inFlight.oldestStart(), reply.size(), inFlight.oldestCommand(),
                inFlight.oldestRequestBytes(), reply.length(), reply.nilItems(), reply.type(), flags, inFlight.oldestKeyLength());
        inFlight.copyOldestKey(buffer, at + RequestRecord.KEY);
        records.publish();
    }

    private void finishConnect() throws IOException {
        try {
            if (!redis.finishConnect()) return;
        } catch (IOException e) {
            redisUnreachable(e);
            return;
        }
        connected = true;
        server.upstreamConnected();
    }

    private void readClient() throws IOException {
        int start = toRedis.position();
        int n = client.read(toRedis);
        if (n < 0) {
            clientDone = true;
            if (unreachableReply == null) {
                shutDownRedisOutputIfDone();
            } else {
                finishIfDone();
            }
            return;
        }
        if (n == 0) return;
        batchNanos = System.nanoTime();
        if (unreachableReply != null || !stopTimingSoon) {
            requests.feed(toRedis, start, start + n, this);
        }
        if (unreachableReply != null) {
            toRedis.clear(); // nowhere to send it: each request was counted as owing an error
            if (requests.failed()) clientDone = true; // can't tell where requests end any more
            writeClient();
            return;
        }
        if (requests.failed()) stopTiming(PassThroughReason.BAD_REQUEST);
        writeRedis();
    }

    private void readRedis() throws IOException {
        int start = toClient.position();
        int n = redis.read(toClient);
        if (n < 0) {
            redisDone = true;
            finishIfDone();
            return;
        }
        if (n == 0) return;
        if (timing) {
            batchNanos = System.nanoTime();
            replies.feed(toClient, start, start + n, this);
            if (replies.error() != null && timing) {
                stopTiming(PassThroughReason.BAD_REPLY);
                timing = false; // even with requests still waiting: their replies can't be found any more
            }
        }
        writeClient();
    }

    private void writeRedis() throws IOException {
        if (toRedis.position() > 0) {
            toRedis.flip();
            redis.write(toRedis);
            toRedis.compact();
        }
        shutDownRedisOutputIfDone();
    }

    private void writeClient() throws IOException {
        if (unreachableReply != null) {
            while (owedErrors > 0 && toClient.remaining() >= unreachableReply.length) {
                toClient.put(unreachableReply);
                owedErrors--;
            }
        }
        if (toClient.position() > 0) {
            toClient.flip();
            client.write(toClient);
            toClient.compact();
        }
        finishIfDone();
    }

    // The app closed its side: once its last requests are sent, tell Redis, which then closes too.
    private void shutDownRedisOutputIfDone() throws IOException {
        if (clientDone && connected && !redisOutputShut && toRedis.position() == 0) {
            redis.shutdownOutput();
            redisOutputShut = true;
        }
    }

    // Closes both sockets once one side is finished and everything owed to the app was delivered.
    private void finishIfDone() {
        boolean delivered = toClient.position() == 0 && owedErrors == 0;
        if (delivered && (redisDone || (clientDone && unreachableReply != null))) close();
    }

    private void stopTiming(PassThroughReason reason) {
        if (stopTimingSoon) return;
        stopTimingSoon = true;
        counters.passThrough(reason);
        if (inFlight.isEmpty()) {
            timing = false;
            replies.stop();
        }
    }

    private void redisUnreachable(IOException e) {
        String reason = e instanceof ConnectException && e.getMessage() != null ? e.getMessage() : e.toString();
        reason = reason.replace('\r', ' ').replace('\n', ' ');
        server.upstreamFailed(reason);
        unreachableReply = ("-ERR KeyLens can't reach Redis at " + ProxyServer.address(server.upstream()) + ": " + reason + "\r\n")
                .getBytes(StandardCharsets.UTF_8);
        if (redisKey != null) redisKey.cancel();
        redisKey = null;
        ProxyServer.closeQuietly(redis);
    }

    private void updateInterest() {
        boolean mayRead = unreachableReply != null ? owedErrors < MAX_OWED_ERRORS : connected && !redisDone;
        int clientOps = 0;
        if (!clientDone && mayRead && toRedis.hasRemaining()) clientOps |= SelectionKey.OP_READ;
        if (toClient.position() > 0 || owedErrors > 0) clientOps |= SelectionKey.OP_WRITE;
        setInterest(clientKey, clientOps);
        if (redisKey != null) {
            int redisOps = 0;
            if (!connected) {
                redisOps = SelectionKey.OP_CONNECT;
            } else {
                if (!redisDone && toClient.hasRemaining()) redisOps |= SelectionKey.OP_READ;
                if (toRedis.position() > 0) redisOps |= SelectionKey.OP_WRITE;
            }
            setInterest(redisKey, redisOps);
        }
    }

    // Changing interest has a cost (a lock now, a system call on the next select), so skip no-ops.
    private static void setInterest(SelectionKey key, int ops) {
        if (key.interestOps() != ops) key.interestOps(ops);
    }

    private void close() {
        if (closed) return;
        closed = true;
        clientKey.cancel();
        if (redisKey != null) redisKey.cancel();
        ProxyServer.closeQuietly(client);
        ProxyServer.closeQuietly(redis);
        counters.connectionClosed();
    }
}
