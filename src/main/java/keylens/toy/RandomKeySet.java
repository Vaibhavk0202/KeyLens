package keylens.toy;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.random.RandomGenerator;

/**
 * A set of keys that can also return a random member in constant time, which HashSet can't.
 *
 * <p>The keys sit in a list, so a random index picks one. A map remembers each key's slot in the
 * list, so removing a key moves the last key into the freed slot instead of shifting the rest.
 */
final class RandomKeySet {

    private final List<Key> keys = new ArrayList<>();
    private final Map<Key, Integer> slots = new HashMap<>();

    void add(Key key) {
        if (slots.putIfAbsent(key, keys.size()) == null) keys.add(key);
    }

    void remove(Key key) {
        Integer slot = slots.remove(key);
        if (slot == null) return;
        Key last = keys.remove(keys.size() - 1);
        if (slot < keys.size()) { // the removed key was not the last one: fill its slot with the last one
            keys.set(slot, last);
            slots.put(last, slot);
        }
    }

    /** Returns a random member. The set must not be empty. */
    Key random(RandomGenerator random) {
        return keys.get(random.nextInt(keys.size()));
    }

    int size() {
        return keys.size();
    }

    boolean isEmpty() {
        return keys.isEmpty();
    }
}
