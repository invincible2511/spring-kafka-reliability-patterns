package io.github.invincible2511.reliability.ledger;

/** The event can never be processed as it is; retrying would only delay it reaching the dead-letter topic. */
public class InvalidEventException extends RuntimeException {

    public InvalidEventException(String message) {
        super(message);
    }

    public InvalidEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
