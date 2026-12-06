package keylens.server;

import java.nio.channels.SocketChannel;
import keylens.resp.ReplyWriter;
import keylens.resp.RespParser;

/** Per-client state: its socket, where its parser stopped, and the replies not yet written. */
final class Connection {

    final SocketChannel channel;
    final RespParser parser = new RespParser();
    final ReplyWriter replies = new ReplyWriter(4 * 1024);
    boolean closeAfterWrite;

    Connection(SocketChannel channel) {
        this.channel = channel;
    }
}
