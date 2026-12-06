package io.github.invincible2511.reliability.ledger;

import io.github.invincible2511.reliability.events.PaymentCreated;
import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

@Table(schema = "ledger", name = "ledger_entry")
public record LedgerEntry(
        @Id Long id,
        UUID paymentId,
        String accountId,
        Direction direction,
        BigDecimal amount,
        String currency) {

    public enum Direction { DEBIT, CREDIT }

    /** Double entry: every payment debits the payer and credits the payee by the same amount. */
    static List<LedgerEntry> forPayment(PaymentCreated payment) {
        return List.of(
                new LedgerEntry(null, payment.paymentId(), payment.payerAccount(), Direction.DEBIT,
                        payment.amount(), payment.currency()),
                new LedgerEntry(null, payment.paymentId(), payment.payeeAccount(), Direction.CREDIT,
                        payment.amount(), payment.currency()));
    }
}
