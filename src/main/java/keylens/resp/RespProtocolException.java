package keylens.resp;

/** Thrown when a client sends bytes that are not valid RESP. The connection should then be closed. */
public final class RespProtocolException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public RespProtocolException(String message) {
        super(message, null, false, false);
    }
}
