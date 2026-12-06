package io.github.invincible2511.reliability.payments;

import java.util.UUID;
import org.springframework.data.repository.CrudRepository;

public interface PaymentRepository extends CrudRepository<Payment, UUID> {
}
