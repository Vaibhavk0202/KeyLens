package keylens.server;

import keylens.resp.ReplyWriter;

/** Runs one parsed command. Called only from the event-loop thread, so it needs no locking. */
@FunctionalInterface
public interface CommandHandler {

    /**
     * @param args  the command name followed by its arguments, as raw bytes
     * @param reply where to write exactly one reply
     */
    void handle(byte[][] args, ReplyWriter reply);
}
