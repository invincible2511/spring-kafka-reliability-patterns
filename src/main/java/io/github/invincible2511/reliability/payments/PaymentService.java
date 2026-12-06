package io.github.invincible2511.reliability.payments;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.github.invincible2511.reliability.events.Topics;
import io.github.invincible2511.reliability.outbox.OutboxWriter;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentService {

    private final PaymentRepository payments;
    private final OutboxWriter outbox;

    public PaymentService(PaymentRepository payments, OutboxWriter outbox) {
        this.payments = payments;
        this.outbox = outbox;
    }

    /**
     * Stores the payment and its {@link PaymentCreated} event in one local transaction. Nothing is sent to Kafka
     * here: either both rows commit and the relay publishes the event later, or neither exists.
     */
    @Transactional
    public Payment accept(CreatePaymentRequest request) {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        Payment payment = payments.save(Payment.accept(
                request.payerAccount(), request.payeeAccount(), request.amount(), request.currency(), now));

        PaymentCreated event = new PaymentCreated(
                UUID.randomUUID(),
                payment.id(),
                payment.payerAccount(),
                payment.payeeAccount(),
                payment.amount(),
                payment.currency(),
                now);
        outbox.append(event.eventId(), Topics.PAYMENT_EVENTS, payment.id().toString(), PaymentCreated.TYPE, event);
        return payment;
    }

    @Transactional(readOnly = true)
    public Optional<Payment> find(UUID id) {
        return payments.findById(id);
    }
}
