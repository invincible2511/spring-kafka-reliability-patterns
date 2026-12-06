package io.github.invincible2511.reliability.ledger;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import org.springframework.data.jdbc.repository.query.Query;
import org.springframework.data.repository.CrudRepository;

public interface LedgerEntryRepository extends CrudRepository<LedgerEntry, Long> {

    List<LedgerEntry> findByPaymentId(UUID paymentId);

    @Query("""
            SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE -amount END), 0)
            FROM ledger.ledger_entry
            WHERE account_id = :accountId
            """)
    BigDecimal balanceOf(String accountId);
}
