package keylens.analytics;

/**
 * Why a connection stopped matching replies to requests. Its bytes are still forwarded unchanged;
 * the proxy just stops timing them, because one reply per request no longer holds.
 */
public enum PassThroughReason {
    PUB_SUB("pub/sub, where messages arrive without requests"),
    MONITOR("MONITOR, which streams every command"),
    CLIENT_REPLY("CLIENT REPLY OFF or SKIP, which silence replies"),
    REPLICATION("SYNC or PSYNC, a replica's data stream"),
    BAD_REQUEST("a request that wasn't valid RESP"),
    BAD_REPLY("a reply that wasn't valid RESP"),
    UNEXPECTED_REPLY("a reply that no request asked for"),
    TOO_MANY_IN_FLIGHT("over a million requests, or 16 MB of their keys, waiting for replies");

    private final String description;

    PassThroughReason(String description) {
        this.description = description;
    }

    public String description() {
        return description;
    }
}
