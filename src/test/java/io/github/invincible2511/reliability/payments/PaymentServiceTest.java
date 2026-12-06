package io.github.invincible2511.reliability.payments;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.github.invincible2511.reliability.events.Topics;
import io.github.invincible2511.reliability.outbox.OutboxWriter;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class PaymentServiceTest {

    private final PaymentRepository payments = mock(PaymentRepository.class);
    private final OutboxWriter outbox = mock(OutboxWriter.class);
    private final PaymentService service = new PaymentService(payments, outbox);

    @Test
    void writesAPaymentCreatedEventKeyedByThePaymentId() {
        when(payments.save(any(Payment.class))).thenAnswer(call -> call.getArgument(0));
        var request = new CreatePaymentRequest("ACC-1001", "ACC-1002", new BigDecimal("42.00"), "USD");

        Payment payment = service.accept(request);

        ArgumentCaptor<UUID> eventId = ArgumentCaptor.forClass(UUID.class);
        ArgumentCaptor<Object> payload = ArgumentCaptor.forClass(Object.class);
        verify(outbox).append(eventId.capture(), eq(Topics.PAYMENT_EVENTS), eq(payment.id().toString()),
                eq(PaymentCreated.TYPE), payload.capture());
        assertThat(payload.getValue()).isInstanceOfSatisfying(PaymentCreated.class, event -> {
            assertThat(event.eventId()).isEqualTo(eventId.getValue());
            assertThat(event.paymentId()).isEqualTo(payment.id());
            assertThat(event.amount()).isEqualByComparingTo("42.00");
            assertThat(event.occurredAt()).isEqualTo(payment.createdAt());
        });
    }
}
