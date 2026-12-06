package keylens.analytics;

import java.util.Map;
import java.util.Set;

/**
 * What the proxy needs to know about particular commands: which argument is the key, and for
 * reads, how the reply shows a hit or a miss. Commands not listed have their key first, like
 * {@code GET key}, and don't count as hits or misses.
 */
public final class CommandKinds {

    /** How a read's reply tells a hit from a miss. */
    public enum Read {
        /** Not counted as a hit or a miss, like {@code SET} or {@code INCR}. */
        NONE,
        /** One value, and nil means a miss: {@code GET}, {@code HGET}, {@code ZSCORE}. */
        VALUE,
        /** A whole collection, and empty means a miss, because Redis deletes empty collections: {@code HGETALL}, {@code SMEMBERS}. */
        COLLECTION,
        /** One value per key or field, and each nil is a miss: {@code MGET}, {@code HMGET}. */
        ITEMS
    }

    // Commands whose first argument isn't a key: server commands, pub/sub channels, scripts
    // (EVAL's keys come after the script), and commands that start with a count of keys.
    private static final Set<String> NO_KEY = Set.of(
            "ACL", "ASKING", "AUTH", "BGREWRITEAOF", "BGSAVE", "BLMPOP", "BZMPOP", "CLIENT", "CLUSTER", "COMMAND",
            "CONFIG", "DBSIZE", "DEBUG", "DISCARD", "ECHO", "EVAL", "EVALSHA", "EVALSHA_RO", "EVAL_RO", "EXEC",
            "FAILOVER", "FCALL", "FCALL_RO", "FLUSHALL", "FLUSHDB", "FUNCTION", "HELLO", "HOTKEYS", "INFO", "KEYS",
            "LASTSAVE", "LATENCY", "LOLWUT", "MIGRATE", "MODULE", "MONITOR", "MULTI", "PING", "PSUBSCRIBE", "PSYNC",
            "PUBLISH", "PUBSUB", "PUNSUBSCRIBE", "QUIT", "RANDOMKEY", "READONLY", "READWRITE", "REPLCONF", "REPLICAOF",
            "RESET", "ROLE", "SAVE", "SCAN", "SCRIPT", "SELECT", "SHUTDOWN", "SLAVEOF", "SLOWLOG", "SPUBLISH",
            "SSUBSCRIBE", "SUBSCRIBE", "SUNSUBSCRIBE", "SWAPDB", "SYNC", "TIME", "UNSUBSCRIBE", "UNWATCH", "WAIT",
            "WAITAOF", "XREAD", "XREADGROUP");

    // Commands whose key comes second: after a subcommand (OBJECT ENCODING key), an operation
    // (BITOP AND dest ...), or a count of keys (LMPOP 2 key1 key2 ...).
    private static final Set<String> KEY_SECOND = Set.of(
            "BITOP", "LMPOP", "MEMORY", "OBJECT", "SINTERCARD", "XGROUP", "XINFO", "ZDIFF", "ZINTER", "ZINTERCARD",
            "ZMPOP", "ZUNION");

    private static final Map<String, Read> READS = Map.ofEntries(
            Map.entry("GET", Read.VALUE),
            Map.entry("GETEX", Read.VALUE),
            Map.entry("GETDEL", Read.VALUE),
            Map.entry("HGET", Read.VALUE),
            Map.entry("LINDEX", Read.VALUE),
            Map.entry("ZSCORE", Read.VALUE),
            Map.entry("JSON.GET", Read.VALUE),
            Map.entry("HGETALL", Read.COLLECTION),
            Map.entry("HKEYS", Read.COLLECTION),
            Map.entry("HVALS", Read.COLLECTION),
            Map.entry("SMEMBERS", Read.COLLECTION),
            Map.entry("LRANGE", Read.COLLECTION),
            Map.entry("ZRANGE", Read.COLLECTION),
            Map.entry("ZREVRANGE", Read.COLLECTION),
            Map.entry("ZRANGEBYSCORE", Read.COLLECTION),
            Map.entry("ZREVRANGEBYSCORE", Read.COLLECTION),
            Map.entry("ZRANGEBYLEX", Read.COLLECTION),
            Map.entry("ZREVRANGEBYLEX", Read.COLLECTION),
            Map.entry("XRANGE", Read.COLLECTION),
            Map.entry("XREVRANGE", Read.COLLECTION),
            Map.entry("MGET", Read.ITEMS),
            Map.entry("HMGET", Read.ITEMS));

    private CommandKinds() {
    }

    /** Which argument of {@code command} (upper case) is its key: 1, 2, or 0 for none. */
    public static int keyArgument(String command) {
        if (NO_KEY.contains(command)) return 0;
        return KEY_SECOND.contains(command) ? 2 : 1;
    }

    /** How a reply to {@code command} (upper case) shows a hit or a miss. */
    public static Read read(String command) {
        return READS.getOrDefault(command, Read.NONE);
    }
}
