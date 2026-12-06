package keylens.toy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.function.LongSupplier;
import java.util.random.RandomGenerator;
import keylens.resp.ReplyWriter;
import keylens.server.CommandHandler;

/**
 * A tiny Redis with string values only: PING, ECHO, SET (EX, PX, NX, XX), GET, MGET, DEL, EXISTS,
 * INCR, TTL, PTTL, DBSIZE, and just enough CONFIG GET for redis-benchmark. It runs on the
 * event-loop thread, so a plain HashMap is safe.
 *
 * <p>Expired keys are deleted in two ways, as in Redis: when they are next touched (lazy expiry),
 * and by {@link #activeExpireCycle()}, which the event loop runs ten times a second to find the
 * expired keys that nobody touches any more (active expiry).
 */
public final class ToyRedis implements CommandHandler {

    /** How often the event loop should run {@link #activeExpireCycle()}: Redis's default of hz 10. */
    public static final Duration ACTIVE_EXPIRE_INTERVAL = Duration.ofMillis(100);

    private static final String NOT_AN_INTEGER = "ERR value is not an integer or out of range";
    /** How many keys with a TTL active expiry looks at per round. */
    private static final int ACTIVE_EXPIRE_SAMPLE_SIZE = 20;
    /** Active expiry may use a quarter of each 100 ms period, as in Redis. */
    private static final long ACTIVE_EXPIRE_BUDGET_NANOS = Duration.ofMillis(25).toNanos();

    /** A stored value; {@code expiresAtMillis} is 0 when the key never expires. */
    private record Entry(byte[] value, long expiresAtMillis) {
        boolean expiredAt(long now) {
            return expiresAtMillis != 0 && expiresAtMillis <= now;
        }

        boolean hasTtl() {
            return expiresAtMillis != 0;
        }
    }

    private final Map<Key, Entry> data = new HashMap<>();
    /** The keys in {@code data} that have a TTL, so active expiry can sample them. Change both via store and delete. */
    private final RandomKeySet keysWithTtl = new RandomKeySet();
    private final RandomGenerator random = new SplittableRandom();
    private final LongSupplier clockMillis;

    public ToyRedis(LongSupplier clockMillis) {
        this.clockMillis = clockMillis;
    }

    @Override
    public void handle(byte[][] args, ReplyWriter reply) {
        switch (text(args[0]).toUpperCase(Locale.ROOT)) {
            case "PING" -> ping(args, reply);
            case "ECHO" -> echo(args, reply);
            case "SET" -> set(args, reply);
            case "GET" -> get(args, reply);
            case "MGET" -> mget(args, reply);
            case "DEL" -> del(args, reply);
            case "EXISTS" -> exists(args, reply);
            case "INCR" -> incr(args, reply);
            case "TTL" -> ttl(args, reply, false);
            case "PTTL" -> ttl(args, reply, true);
            case "DBSIZE" -> dbsize(args, reply);
            case "CONFIG" -> config(args, reply);
            default -> unknownCommand(args, reply);
        }
    }

    /**
     * Active expiry: deletes expired keys that nobody touches, which lazy expiry never would.
     * Like Redis, it samples 20 keys that have a TTL, deletes the expired ones, and samples again
     * while more than a quarter of the sample had expired. It stops after 25 ms, so a burst of
     * expirations can't keep every client waiting.
     *
     * <p>Call it only from the event-loop thread, like {@link #handle}.
     *
     * @return the number of keys deleted
     */
    public int activeExpireCycle() {
        return activeExpireCycle(ACTIVE_EXPIRE_BUDGET_NANOS);
    }

    /** {@link #activeExpireCycle()} with a given time budget. It always runs at least one round. */
    int activeExpireCycle(long budgetNanos) {
        long started = System.nanoTime();
        long now = clockMillis.getAsLong();
        int deleted = 0;
        while (!keysWithTtl.isEmpty()) {
            int sampled = Math.min(ACTIVE_EXPIRE_SAMPLE_SIZE, keysWithTtl.size());
            int expired = 0;
            for (int i = 0; i < sampled; i++) {
                Key key = keysWithTtl.random(random); // the same key may come up twice in a round
                if (data.get(key).expiredAt(now)) {
                    delete(key);
                    expired++;
                }
            }
            deleted += expired;
            boolean fewLeft = expired * 4 <= sampled; // at most 25% had expired, so few expired keys remain
            if (fewLeft || System.nanoTime() - started >= budgetNanos) break;
        }
        return deleted;
    }

    /** For tests: how many keys active expiry would sample from. */
    int keysWithTtlCount() {
        return keysWithTtl.size();
    }

    private void ping(byte[][] args, ReplyWriter reply) {
        if (args.length == 1) {
            reply.pong();
        } else if (args.length == 2) {
            reply.bulk(args[1]);
        } else {
            wrongArity(args, reply);
        }
    }

    private void echo(byte[][] args, ReplyWriter reply) {
        if (args.length != 2) {
            wrongArity(args, reply);
            return;
        }
        reply.bulk(args[1]);
    }

    private void set(byte[][] args, ReplyWriter reply) {
        if (args.length < 3) {
            wrongArity(args, reply);
            return;
        }
        boolean nx = false;
        boolean xx = false;
        long ttlMillis = 0;
        for (int i = 3; i < args.length; i++) {
            String option = text(args[i]).toUpperCase(Locale.ROOT);
            switch (option) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "EX", "PX" -> {
                    if (i + 1 == args.length || ttlMillis != 0) {
                        reply.error("ERR syntax error");
                        return;
                    }
                    Long amount = parseLong(args[++i]);
                    if (amount == null) {
                        reply.error(NOT_AN_INTEGER);
                        return;
                    }
                    if (amount <= 0 || (option.equals("EX") && amount > Long.MAX_VALUE / 1000)) {
                        reply.error("ERR invalid expire time in 'set' command");
                        return;
                    }
                    ttlMillis = option.equals("EX") ? amount * 1000 : amount;
                }
                default -> {
                    reply.error("ERR syntax error");
                    return;
                }
            }
        }
        if (nx && xx) {
            reply.error("ERR syntax error");
            return;
        }
        long now = clockMillis.getAsLong();
        if (ttlMillis > Long.MAX_VALUE - now) {
            reply.error("ERR invalid expire time in 'set' command");
            return;
        }
        Key key = new Key(args[1]);
        boolean exists = lookup(key, now) != null;
        if ((nx && exists) || (xx && !exists)) {
            reply.nullBulk();
            return;
        }
        store(key, new Entry(args[2], ttlMillis == 0 ? 0 : now + ttlMillis));
        reply.ok();
    }

    private void get(byte[][] args, ReplyWriter reply) {
        if (args.length != 2) {
            wrongArity(args, reply);
            return;
        }
        Entry entry = lookup(new Key(args[1]), clockMillis.getAsLong());
        if (entry == null) {
            reply.nullBulk();
        } else {
            reply.bulk(entry.value());
        }
    }

    private void mget(byte[][] args, ReplyWriter reply) {
        if (args.length < 2) {
            wrongArity(args, reply);
            return;
        }
        long now = clockMillis.getAsLong();
        reply.arrayHeader(args.length - 1);
        for (int i = 1; i < args.length; i++) {
            Entry entry = lookup(new Key(args[i]), now);
            if (entry == null) {
                reply.nullBulk();
            } else {
                reply.bulk(entry.value());
            }
        }
    }

    private void del(byte[][] args, ReplyWriter reply) {
        if (args.length < 2) {
            wrongArity(args, reply);
            return;
        }
        long now = clockMillis.getAsLong();
        int removed = 0;
        for (int i = 1; i < args.length; i++) {
            Key key = new Key(args[i]);
            if (lookup(key, now) != null) {
                delete(key);
                removed++;
            }
        }
        reply.integer(removed);
    }

    private void exists(byte[][] args, ReplyWriter reply) {
        if (args.length < 2) {
            wrongArity(args, reply);
            return;
        }
        long now = clockMillis.getAsLong();
        int found = 0;
        for (int i = 1; i < args.length; i++) {
            if (lookup(new Key(args[i]), now) != null) found++; // a repeated key counts again, as in Redis
        }
        reply.integer(found);
    }

    private void incr(byte[][] args, ReplyWriter reply) {
        if (args.length != 2) {
            wrongArity(args, reply);
            return;
        }
        Key key = new Key(args[1]);
        Entry entry = lookup(key, clockMillis.getAsLong());
        long current = 0;
        if (entry != null) {
            Long parsed = parseLong(entry.value());
            if (parsed == null) {
                reply.error(NOT_AN_INTEGER);
                return;
            }
            current = parsed;
        }
        if (current == Long.MAX_VALUE) {
            reply.error("ERR increment or decrement would overflow");
            return;
        }
        long next = current + 1;
        long expiresAt = entry == null ? 0 : entry.expiresAtMillis(); // INCR keeps the key's TTL
        store(key, new Entry(Long.toString(next).getBytes(StandardCharsets.US_ASCII), expiresAt));
        reply.integer(next);
    }

    /** TTL in seconds or PTTL in milliseconds: -2 if the key is missing, -1 if it never expires. */
    private void ttl(byte[][] args, ReplyWriter reply, boolean inMillis) {
        if (args.length != 2) {
            wrongArity(args, reply);
            return;
        }
        long now = clockMillis.getAsLong();
        Entry entry = lookup(new Key(args[1]), now);
        if (entry == null) {
            reply.integer(-2);
        } else if (!entry.hasTtl()) {
            reply.integer(-1);
        } else {
            long millisLeft = entry.expiresAtMillis() - now; // above 0, or lookup would have deleted the key
            reply.integer(inMillis ? millisLeft : (millisLeft + 500) / 1000); // TTL rounds, as Redis's does
        }
    }

    // Like Redis's DBSIZE, this counts keys that have expired but have not been deleted yet,
    // which makes it a way to watch active expiry at work.
    private void dbsize(byte[][] args, ReplyWriter reply) {
        if (args.length != 1) {
            wrongArity(args, reply);
            return;
        }
        reply.integer(data.size());
    }

    // Only CONFIG GET, and only so tools like redis-benchmark start without warnings.
    private static void config(byte[][] args, ReplyWriter reply) {
        if (args.length != 3 || !text(args[1]).equalsIgnoreCase("GET")) {
            reply.error("ERR only CONFIG GET <parameter> is supported");
            return;
        }
        String parameter = text(args[2]).toLowerCase(Locale.ROOT);
        String value = switch (parameter) {
            case "save" -> "";
            case "appendonly" -> "no";
            default -> null;
        };
        if (value == null) {
            reply.arrayHeader(0);
            return;
        }
        reply.arrayHeader(2);
        reply.bulk(parameter.getBytes(StandardCharsets.US_ASCII));
        reply.bulk(value.getBytes(StandardCharsets.US_ASCII));
    }

    /** Returns the live entry for key, deleting it first if it has expired. */
    private Entry lookup(Key key, long now) {
        Entry entry = data.get(key);
        if (entry != null && entry.expiredAt(now)) {
            delete(key);
            return null;
        }
        return entry;
    }

    /** Puts entry under key and keeps keysWithTtl up to date. A plain SET costs one map operation. */
    private void store(Key key, Entry entry) {
        Entry previous = data.put(key, entry);
        boolean hadTtl = previous != null && previous.hasTtl();
        if (entry.hasTtl() && !hadTtl) {
            keysWithTtl.add(key);
        } else if (hadTtl && !entry.hasTtl()) {
            keysWithTtl.remove(key);
        }
    }

    private void delete(Key key) {
        Entry removed = data.remove(key);
        if (removed != null && removed.hasTtl()) keysWithTtl.remove(key);
    }

    private static void wrongArity(byte[][] args, ReplyWriter reply) {
        reply.error("ERR wrong number of arguments for '" + text(args[0]).toLowerCase(Locale.ROOT) + "' command");
    }

    private static void unknownCommand(byte[][] args, ReplyWriter reply) {
        StringBuilder message = new StringBuilder("ERR unknown command '")
                .append(text(args[0]))
                .append("', with args beginning with: ");
        for (int i = 1; i < args.length && message.length() < 256; i++) {
            String arg = text(args[i]);
            message.append('\'').append(arg, 0, Math.min(arg.length(), 128)).append("' ");
        }
        reply.error(message.toString());
    }

    /**
     * Parses a decimal integer the way Redis does: no spaces, no '+', no leading zeros.
     * Returns null when the bytes are not a valid 64-bit integer.
     */
    static Long parseLong(byte[] bytes) {
        int length = bytes.length;
        if (length == 0 || length > 20) return null;
        if (length == 1 && bytes[0] == '0') return 0L;
        boolean negative = bytes[0] == '-';
        int i = negative ? 1 : 0;
        if (i == length || bytes[i] < '1' || bytes[i] > '9') return null; // also rejects "-0" and "007"
        long value = 0; // built up as a negative number so that Long.MIN_VALUE fits
        for (; i < length; i++) {
            int digit = bytes[i] - '0';
            if (digit < 0 || digit > 9) return null;
            if (value < (Long.MIN_VALUE + digit) / 10) return null; // would overflow
            value = value * 10 - digit;
        }
        if (negative) return value;
        return value == Long.MIN_VALUE ? null : -value;
    }

    // ISO-8859-1 maps each byte to one char and back, so raw bytes survive the round trip.
    private static String text(byte[] bytes) {
        return new String(bytes, StandardCharsets.ISO_8859_1);
    }
}
