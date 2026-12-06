package keylens.cli;

import java.io.BufferedReader;
import java.io.Console;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.net.ConnectException;
import java.net.UnknownHostException;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * A small stand-in for redis-cli, for machines that don't have it, such as Windows.
 *
 * <pre>
 * java -jar keylens.jar cli [-h 127.0.0.1] [-p 6380]               interactive prompt
 * java -jar keylens.jar cli [-h host] [-p port] SET greeting hi    run one command
 * </pre>
 */
public final class Cli {

    static final String USAGE = "usage: java -jar keylens.jar cli [-h host] [-p port] [command ...]";

    private static final HexFormat HEX = HexFormat.of();

    private Cli() {
    }

    public static void main(String[] args) {
        int status = run(args, System.in, System.out, System.err);
        if (status != 0) System.exit(status);
    }

    /** Runs the client and returns its exit status: 0 if it worked, 1 if the server can't be reached, 2 for bad arguments. */
    static int run(String[] args, InputStream stdin, PrintStream out, PrintStream err) {
        String host = "127.0.0.1";
        int port = 6380;
        int i = 0;
        for (; i < args.length && (args[i].equals("-h") || args[i].equals("-p")); i += 2) {
            if (i + 1 == args.length) return usage(err);
            if (args[i].equals("-h")) {
                host = args[i + 1];
            } else {
                port = parsePort(args[i + 1]);
                if (port == -1) return usage(err);
            }
        }
        if (i < args.length && args[i].equals("--help")) {
            out.println(USAGE);
            return 0;
        }
        List<String> command = List.of(args).subList(i, args.length);
        String address = host + ":" + port;
        try (RespClient client = new RespClient(host, port)) {
            if (command.isEmpty()) {
                repl(client, new BufferedReader(new InputStreamReader(stdin, inputCharset())), out, address);
            } else {
                out.println(format(client.call(command)));
            }
            return 0;
        } catch (UnknownHostException e) {
            err.println("Unknown host: " + host);
            return 1;
        } catch (ConnectException e) {
            err.println("Could not connect to " + address + ". Is the server running?");
            return 1;
        } catch (IOException e) {
            err.println("Error: " + e.getMessage());
            return 1;
        }
    }

    /** Reads commands line by line and prints each reply, until "quit", "exit" or the end of input. */
    static void repl(RespClient client, BufferedReader in, PrintStream out, String address) throws IOException {
        while (true) {
            out.print(address + "> ");
            out.flush();
            String line = in.readLine();
            if (line == null) return;
            List<String> words;
            try {
                words = split(line);
            } catch (IllegalArgumentException e) {
                out.println("Invalid argument(s)");
                continue;
            }
            if (words.isEmpty()) continue;
            String first = words.get(0);
            if (first.equalsIgnoreCase("quit") || first.equalsIgnoreCase("exit")) return;
            out.println(format(client.call(words)));
        }
    }

    /**
     * Splits a typed line into words the way redis-cli does: spaces separate words, and "double" or
     * 'single' quotes keep spaces inside one. Double quotes understand \" \\ \n \r and \t, single
     * quotes only \'.
     *
     * @throws IllegalArgumentException for an unclosed quote, or a closing quote not followed by a space
     */
    static List<String> split(String line) {
        List<String> words = new ArrayList<>();
        int i = 0;
        int n = line.length();
        while (true) {
            while (i < n && Character.isWhitespace(line.charAt(i))) i++;
            if (i == n) return words;
            StringBuilder word = new StringBuilder();
            char quote = 0;
            while (true) {
                if (quote == 0) {
                    if (i == n || Character.isWhitespace(line.charAt(i))) break;
                    char c = line.charAt(i++);
                    if (c == '"' || c == '\'') {
                        quote = c;
                    } else {
                        word.append(c);
                    }
                    continue;
                }
                if (i == n) throw new IllegalArgumentException("unbalanced quotes");
                char c = line.charAt(i++);
                if (c == quote) {
                    if (i < n && !Character.isWhitespace(line.charAt(i))) {
                        throw new IllegalArgumentException("a closing quote must be followed by a space");
                    }
                    break;
                }
                if (c == '\\' && i < n) {
                    char escaped = line.charAt(i);
                    if (quote == '\'' && escaped == '\'') {
                        word.append('\'');
                        i++;
                        continue;
                    }
                    if (quote == '"') {
                        i++;
                        switch (escaped) {
                            case 'n' -> word.append('\n');
                            case 'r' -> word.append('\r');
                            case 't' -> word.append('\t');
                            default -> word.append(escaped);
                        }
                        continue;
                    }
                }
                word.append(c);
            }
            words.add(word.toString());
        }
    }

    /** Formats a reply the way redis-cli prints it in a terminal. */
    static String format(Object reply) {
        StringBuilder text = new StringBuilder();
        format(reply, "", text);
        return text.toString();
    }

    private static void format(Object reply, String indent, StringBuilder text) {
        if (reply == null) {
            text.append("(nil)");
        } else if (reply instanceof RespClient.SimpleString simple) {
            text.append(simple.text());
        } else if (reply instanceof RespClient.ErrorReply error) {
            text.append("(error) ").append(error.message());
        } else if (reply instanceof Long number) {
            text.append("(integer) ").append(number);
        } else if (reply instanceof byte[] bulk) {
            quote(bulk, text);
        } else if (reply instanceof List<?> items) {
            if (items.isEmpty()) {
                text.append("(empty array)");
                return;
            }
            // Indexes are right-aligned, and nested arrays line up under their parent's first item.
            int width = String.valueOf(items.size()).length();
            String nestedIndent = indent + " ".repeat(width + 2);
            for (int i = 0; i < items.size(); i++) {
                if (i > 0) text.append('\n').append(indent);
                String index = String.valueOf(i + 1);
                text.append(" ".repeat(width - index.length())).append(index).append(") ");
                format(items.get(i), nestedIndent, text);
            }
        } else {
            throw new IllegalArgumentException("not a reply: " + reply);
        }
    }

    // Quotes a bulk string like redis-cli: printable ASCII as is, other bytes as escapes such as \n or \xe2.
    private static void quote(byte[] bytes, StringBuilder text) {
        text.append('"');
        for (byte b : bytes) {
            switch (b) {
                case '\\' -> text.append("\\\\");
                case '"' -> text.append("\\\"");
                case '\n' -> text.append("\\n");
                case '\r' -> text.append("\\r");
                case '\t' -> text.append("\\t");
                case 7 -> text.append("\\a");
                case '\b' -> text.append("\\b");
                default -> {
                    if (b >= 0x20 && b < 0x7f) {
                        text.append((char) b);
                    } else {
                        text.append("\\x").append(HEX.toHexDigits(b));
                    }
                }
            }
        }
        text.append('"');
    }

    // The charset of what the user types. A Windows console usually isn't UTF-8, unlike Java's default.
    private static Charset inputCharset() {
        try {
            String name = System.getProperty("stdin.encoding"); // set by Java 25 and newer
            if (name != null) return Charset.forName(name);
        } catch (IllegalArgumentException e) {
            // an unknown charset name: fall back to the console's
        }
        Console console = System.console();
        return console != null ? console.charset() : Charset.defaultCharset();
    }

    private static int parsePort(String text) {
        try {
            int port = Integer.parseInt(text);
            return port >= 1 && port <= 65535 ? port : -1;
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    private static int usage(PrintStream err) {
        err.println(USAGE);
        return 2;
    }
}
