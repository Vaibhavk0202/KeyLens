package keylens.analytics;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class KeyPatternsTest {

    // Each key, then its pattern.
    private static final String[][] EXAMPLES = {
            {"user:1042:cart", "user:{id}:cart"},
            {"user:1042", "user:{id}"},
            {"product:popular", "product:popular"},
            {"config:feature-flags", "config:feature-flags"},
            {"cache:v2:user:42", "cache:v2:user:{id}"},
            {"key:000000012345", "key:{id}"},
            {"key:__rand_int__", "key:__rand_int__"},
            {"mykey", "mykey"},
            // ids that aren't plain numbers
            {"session:abc123def456", "session:{id}"},
            {"session:550e8400-e29b-41d4-a716-446655440000", "session:{id}"},
            {"session:Zx8k-Q2pL9mN4_vR7tYw", "session:{id}"},
            {"token:cjld2cjxh0000qzrmn831i7rn", "token:{id}"},
            {"user:alice@example.com:profile", "user:{id}:profile"},
            {"visits:2024-12-06", "visits:{id}"},
            // ids inside a part
            {"user_1042", "user_{id}"},
            {"user1042", "user{id}"},
            {"memtier-1234", "memtier-{id}"},
            {"order:ORD-2024-000123", "order:ORD-{id}-{id}"},
            {"photo_20241206_1530.jpg", "photo_{id}_{id}.jpg"},
            {"rate:192.168.1.10", "rate:{id}.{id}.{id}.{id}"},
            {"board:week-49", "board:week-{id}"},
            // words with a few digits stay
            {"user_preferences_v2", "user_preferences_v2"},
            {"hash:md5", "hash:md5"},
            // other separators
            {"cache:/api/v1/products?page=3", "cache:/api/v1/products?page={id}"},
            {"{user:1042}:cart", "{user:{id}}:cart"},
            {"a::b", "a::b"},
            {"", ""},
    };

    @Test
    void replacesThePartsThatIdentifyOneItem() {
        List<String> wrong = new ArrayList<>();
        for (String[] example : EXAMPLES) {
            String pattern = pattern(example[0]);
            if (!pattern.equals(example[1])) wrong.add(example[0] + " became " + pattern + ", not " + example[1]);
        }
        assertEquals(List.of(), wrong);
    }

    @Test
    void endsAKeyCutShortWithAStarInsteadOfItsIncompletePart() {
        String key = "cache:/api/v1/products?category=electronics&sort=price&page=3&limit=50"; // 70 bytes
        assertEquals("cache:/api/v1/products?category=electronics&sort=price&page={id}&*", pattern(key));
        assertEquals("*", pattern("x".repeat(100)));
    }

    @Test
    void neverWritesPastItsBuffer() {
        assertEquals("{id}:".repeat(31) + "{id}", pattern("1:".repeat(31) + "1")); // 63 bytes in, 159 out
        assertEquals("{id}_".repeat(31) + "{id}", pattern("1_".repeat(31) + "1"));
    }

    private static String pattern(String key) {
        byte[] bytes = key.getBytes(StandardCharsets.UTF_8);
        boolean truncated = bytes.length > RequestRecord.MAX_KEY_BYTES;
        int length = Math.min(bytes.length, RequestRecord.MAX_KEY_BYTES);
        byte[] padded = new byte[RequestRecord.MAX_KEY_BYTES + 8];
        System.arraycopy(bytes, 0, padded, 8, length); // not at offset 0, like a key inside a record
        byte[] out = new byte[KeyPatterns.MAX_PATTERN_BYTES];
        int n = KeyPatterns.normalize(padded, 8, length, truncated, out);
        return new String(out, 0, n, StandardCharsets.UTF_8);
    }
}
