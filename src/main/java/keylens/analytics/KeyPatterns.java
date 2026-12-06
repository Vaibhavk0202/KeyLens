package keylens.analytics;

/**
 * Turns a key into its pattern by replacing the parts that name one particular item with
 * {@code {id}}: {@code user:1042:cart} becomes {@code user:{id}:cart}. Counting per pattern
 * rather than per key keeps memory bounded, shows how each kind of data behaves, and keeps ids,
 * email addresses and tokens out of the stats.
 *
 * <p>A key is split into parts at {@code : / | # { } , ; = & ?} and spaces. A part becomes
 * {@code {id}} when it
 * <ol>
 *   <li>contains {@code @}, like an email address;</li>
 *   <li>is all digits, like {@code 1042};</li>
 *   <li>is 8 or more hex digits and dashes with at least one digit, like a UUID, a hash or
 *       {@code 2024-12-06};</li>
 *   <li>is 16 or more characters mixing at least 3 digits and 3 letters, like a session token,
 *       unless it is plain words and numbers joined by {@code _ - .}, like
 *       {@code photo_20241206_1530}.</li>
 * </ol>
 * Otherwise the part is split again at {@code _ - .}, and each piece that is all digits, 8 or
 * more hex digits with a digit, or letters followed by 3 or more digits has those replaced:
 * {@code user_1042} becomes {@code user_{id}}, and {@code user1042} becomes {@code user{id}}.
 * Short mixes such as {@code v2} or {@code md5} stay. A key cut short at
 * {@link RequestRecord#MAX_KEY_BYTES} loses its last, incomplete part and ends with {@code *}.
 */
public final class KeyPatterns {

    /** Room enough for any pattern: each byte of a 64-byte key becomes at most 4 bytes, plus the '*'. */
    public static final int MAX_PATTERN_BYTES = 4 * RequestRecord.MAX_KEY_BYTES + 1;

    private KeyPatterns() {
    }

    /**
     * Writes the pattern of the key in {@code key[from .. from + length)} to {@code out}, which
     * must hold {@link #MAX_PATTERN_BYTES}, and returns the pattern's length.
     *
     * @param truncated whether the key was longer than these bytes
     */
    public static int normalize(byte[] key, int from, int length, boolean truncated, byte[] out) {
        int end = from + length;
        if (truncated) {
            while (end > from && !isPartDelimiter(key[end - 1])) end--; // drop the incomplete last part
        }
        int o = 0;
        int start = from;
        for (int i = from; i < end; i++) {
            if (isPartDelimiter(key[i])) {
                o = part(key, start, i, out, o);
                out[o++] = key[i];
                start = i + 1;
            }
        }
        o = part(key, start, end, out, o);
        if (truncated) out[o++] = '*';
        return o;
    }

    private static int part(byte[] key, int start, int end, byte[] out, int o) {
        int n = end - start;
        if (n == 0) return o;
        int digits = 0;
        int letters = 0;
        boolean hexOrDash = true;
        boolean tokenChars = true; // letters, digits and _ - . +
        boolean email = false;
        for (int i = start; i < end; i++) {
            byte b = key[i];
            if (isDigit(b)) {
                digits++;
            } else if (isLetter(b)) {
                letters++;
                if (!isHexLetter(b)) hexOrDash = false;
            } else {
                if (b != '-') hexOrDash = false;
                if (b == '@') email = true;
                if (!isPieceDelimiter(b) && b != '+') tokenChars = false;
            }
        }
        boolean id = email
                || digits == n
                || (n >= 8 && digits > 0 && hexOrDash)
                || (n >= 16 && digits >= 3 && letters >= 3 && tokenChars && !wordsAndNumbers(key, start, end));
        return id ? putId(out, o) : pieces(key, start, end, out, o);
    }

    // Whether every piece between _ - . is all letters or all digits, like photo_20241206_1530.
    private static boolean wordsAndNumbers(byte[] key, int start, int end) {
        boolean letter = false;
        boolean digit = false;
        for (int i = start; i <= end; i++) {
            if (i == end || isPieceDelimiter(key[i])) {
                if (letter && digit) return false;
                letter = false;
                digit = false;
            } else if (isDigit(key[i])) {
                digit = true;
            } else if (isLetter(key[i])) {
                letter = true;
            } else {
                return false;
            }
        }
        return true;
    }

    private static int pieces(byte[] key, int start, int end, byte[] out, int o) {
        int pieceStart = start;
        for (int i = start; i < end; i++) {
            if (isPieceDelimiter(key[i])) {
                o = piece(key, pieceStart, i, out, o);
                out[o++] = key[i];
                pieceStart = i + 1;
            }
        }
        return piece(key, pieceStart, end, out, o);
    }

    private static int piece(byte[] key, int start, int end, byte[] out, int o) {
        int n = end - start;
        if (n == 0) return o;
        int digits = 0;
        int letters = 0;
        int trailingDigits = 0;
        boolean hex = true;
        for (int i = start; i < end; i++) {
            byte b = key[i];
            if (isDigit(b)) {
                digits++;
                trailingDigits++;
            } else {
                trailingDigits = 0;
                if (isLetter(b)) letters++;
                if (!isHexLetter(b)) hex = false;
            }
        }
        if (digits == n || (n >= 8 && digits > 0 && hex)) return putId(out, o);
        int keep = n;
        if (trailingDigits >= 3 && letters == n - trailingDigits) keep = letters; // user1042 -> user{id}
        System.arraycopy(key, start, out, o, keep);
        o += keep;
        return keep < n ? putId(out, o) : o;
    }

    private static int putId(byte[] out, int o) {
        out[o] = '{';
        out[o + 1] = 'i';
        out[o + 2] = 'd';
        out[o + 3] = '}';
        return o + 4;
    }

    private static boolean isPartDelimiter(byte b) {
        return switch (b) {
            case ':', '/', '|', '#', '{', '}', ',', ';', '=', '&', '?', ' ', '\t' -> true;
            default -> false;
        };
    }

    private static boolean isPieceDelimiter(byte b) {
        return b == '_' || b == '-' || b == '.';
    }

    private static boolean isDigit(byte b) {
        return b >= '0' && b <= '9';
    }

    private static boolean isLetter(byte b) {
        return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z');
    }

    private static boolean isHexLetter(byte b) {
        return (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F');
    }
}
