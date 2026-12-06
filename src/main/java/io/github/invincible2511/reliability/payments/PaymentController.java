package io.github.invincible2511.reliability.payments;

import jakarta.validation.Valid;
import java.math.BigDecimal;
import java.net.URI;
import java.time.Instant;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/payments")
class PaymentController {

    private final PaymentService paymentService;

    PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @PostMapping
    ResponseEntity<PaymentResponse> create(@Valid @RequestBody CreatePaymentRequest request) {
        Payment payment = paymentService.accept(request);
        return ResponseEntity.created(URI.create("/payments/" + payment.id())).body(PaymentResponse.of(payment));
    }

    @GetMapping("/{id}")
    ResponseEntity<PaymentResponse> get(@PathVariable UUID id) {
        return ResponseEntity.of(paymentService.find(id).map(PaymentResponse::of));
    }

    record PaymentResponse(
            UUID id, String payerAccount, String payeeAccount, BigDecimal amount, String currency, Instant createdAt) {

        static PaymentResponse of(Payment p) {
            return new PaymentResponse(
                    p.id(), p.payerAccount(), p.payeeAccount(), p.amount(), p.currency(), p.createdAt());
        }
    }
}
