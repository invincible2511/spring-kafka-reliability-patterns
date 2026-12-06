package io.github.invincible2511.reliability.ledger;

import io.github.invincible2511.reliability.events.PaymentCreated;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class LedgerPostingService {

    static final String CONSUMER = "ledger.payment-postings";

    public enum Outcome { POSTED, DUPLICATE }

    private final ProcessedEventRepository processedEvents;
    private final AccountRepository accounts;
    private final LedgerEntryRepository entries;

    LedgerPostingService(
            ProcessedEventRepository processedEvents, AccountRepository accounts, LedgerEntryRepository entries) {
        this.processedEvents = processedEvents;
        this.accounts = accounts;
        this.entries = entries;
    }

    /**
     * Records the event id and the ledger entries in one transaction. If anything fails both roll back and the
     * event can be retried; once it commits, any later delivery of the same event id is skipped.
     */
    @Transactional
    public Outcome post(PaymentCreated payment) {
        if (!processedEvents.markProcessed(CONSUMER, payment.eventId())) {
            return Outcome.DUPLICATE;
        }
        requireAccount(payment.payerAccount(), payment.currency());
        requireAccount(payment.payeeAccount(), payment.currency());
        entries.saveAll(LedgerEntry.forPayment(payment));
        return Outcome.POSTED;
    }

    private void requireAccount(String accountId, String currency) {
        Account account = accounts.findById(accountId).orElseThrow(() -> new AccountNotFoundException(accountId));
        if (!account.currency().equals(currency)) {
            throw new InvalidEventException(
                    "Account %s holds %s but the payment is in %s".formatted(accountId, account.currency(), currency));
        }
    }
}
