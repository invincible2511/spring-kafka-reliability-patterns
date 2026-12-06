package io.github.invincible2511.reliability.ledger;

import org.springframework.data.annotation.Id;
import org.springframework.data.relational.core.mapping.Table;

@Table(schema = "ledger", name = "account")
public record Account(@Id String id, String currency) {
}
