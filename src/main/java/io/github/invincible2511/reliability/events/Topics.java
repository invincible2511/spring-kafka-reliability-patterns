package io.github.invincible2511.reliability.events;

public final class Topics {

    /** Keyed by payment id, so all events for one payment land on the same partition in order. */
    public static final String PAYMENT_EVENTS = "payment-events";

    private Topics() {
    }
}
