package keylens.testing;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import keylens.resp.ReplyWriter;

/** A fake socket that records what is written and can accept only a few bytes per write, like a full one. */
public final class CapturingChannel implements WritableByteChannel {

    private final int maxBytesPerWrite;
    private final ByteArrayOutputStream received = new ByteArrayOutputStream();

    public CapturingChannel(int maxBytesPerWrite) {
        this.maxBytesPerWrite = maxBytesPerWrite;
    }

    /** Writes everything pending in {@code replies} and returns it as text. */
    public static String drain(ReplyWriter replies) throws IOException {
        CapturingChannel channel = new CapturingChannel(Integer.MAX_VALUE);
        if (!replies.writeTo(channel)) throw new AssertionError("an unlimited channel took only part of the replies");
        return channel.received();
    }

    @Override
    public int write(ByteBuffer source) {
        int n = Math.min(maxBytesPerWrite, source.remaining());
        for (int i = 0; i < n; i++) {
            received.write(source.get());
        }
        return n;
    }

    public String received() {
        return received.toString(StandardCharsets.ISO_8859_1);
    }

    @Override
    public boolean isOpen() {
        return true;
    }

    @Override
    public void close() {
    }
}
