package io.github.invincible2511.reliability.ledger;

/**
 * Treated as transient: account provisioning arrives through a different flow and may simply not have landed yet,
 * so the event is retried with backoff before it is dead-lettered.
 */
public class AccountNotFoundException extends RuntimeException {

    public AccountNotFoundException(String accountId) {
        super("Ledger account not found: " + accountId);
    }
}
