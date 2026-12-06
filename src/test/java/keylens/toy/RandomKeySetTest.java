package keylens.toy;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;
import java.util.SplittableRandom;
import org.junit.jupiter.api.Test;

class RandomKeySetTest {

    @Test
    void removesFromAnySlotAndPicksOnlyMembers() {
        Key a = key("a");
        Key b = key("b");
        Key c = key("c");
        Key d = key("d");
        RandomKeySet set = new RandomKeySet();
        set.add(a);
        set.add(b);
        set.add(c);
        set.add(d);
        set.add(key("a")); // already there
        set.remove(b); // from the middle: d moves into b's slot
        set.remove(d); // works only if d's new slot was recorded
        set.remove(key("x")); // never added
        assertEquals(2, set.size());

        SplittableRandom random = new SplittableRandom(1);
        Set<Key> picked = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            picked.add(set.random(random));
        }
        assertEquals(Set.of(a, c), picked);
    }

    private static Key key(String text) {
        return new Key(text.getBytes(StandardCharsets.US_ASCII));
    }
}
