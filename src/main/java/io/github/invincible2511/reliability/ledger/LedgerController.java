package io.github.invincible2511.reliability.ledger;

import java.math.BigDecimal;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/ledger")
class LedgerController {

    private final AccountRepository accounts;
    private final LedgerEntryRepository entries;

    LedgerController(AccountRepository accounts, LedgerEntryRepository entries) {
        this.accounts = accounts;
        this.entries = entries;
    }

    @GetMapping("/accounts/{id}")
    ResponseEntity<AccountBalance> balance(@PathVariable String id) {
        return ResponseEntity.of(accounts.findById(id)
                .map(account -> new AccountBalance(account.id(), account.currency(), entries.balanceOf(id))));
    }

    record AccountBalance(String id, String currency, BigDecimal balance) {
    }
}
