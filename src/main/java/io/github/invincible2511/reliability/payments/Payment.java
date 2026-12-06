package io.github.invincible2511.reliability.payments;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Version;
import org.springframework.data.relational.core.mapping.Table;

@Table(schema = "payments", name = "payment")
public record Payment(
        @Id UUID id,
        String payerAccount,
        String payeeAccount,
        BigDecimal amount,
        String currency,
        Instant createdAt,
        // A null version is how Spring Data JDBC tells a new aggregate from an existing one when the id is
        // assigned by the application; it also gives optimistic locking for later state changes.
        @Version Long version) {

    static Payment accept(String payerAccount, String payeeAccount, BigDecimal amount, String currency,
            Instant now) {
        return new Payment(UUID.randomUUID(), payerAccount, payeeAccount, amount, currency, now, null);
    }
}
