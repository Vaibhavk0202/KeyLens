package keylens.testing;

import java.io.IOException;
import java.io.UncheckedIOException;

/** Runs a server's event loop on its own thread during a test. */
public final class Background {

    /** An event loop that runs until something calls its server's close(). */
    public interface Loop {
        void run() throws IOException;
    }

    private Background() {
    }

    public static Thread start(String name, Loop loop) {
        Thread thread = new Thread(() -> {
            try {
                loop.run();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }, name);
        thread.start();
        return thread;
    }
}
