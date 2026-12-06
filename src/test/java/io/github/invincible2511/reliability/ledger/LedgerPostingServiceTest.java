package io.github.invincible2511.reliability.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.invincible2511.reliability.events.PaymentCreated;
import io.github.invincible2511.reliability.ledger.LedgerEntry.Direction;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class LedgerPostingServiceTest {

    private final ProcessedEventRepository processedEvents = mock(ProcessedEventRepository.class);
    private final AccountRepository accounts = mock(AccountRepository.class);
    private final LedgerEntryRepository entries = mock(LedgerEntryRepository.class);
    private final LedgerPostingService service = new LedgerPostingService(processedEvents, accounts, entries);

    private final PaymentCreated payment = new PaymentCreated(UUID.randomUUID(), UUID.randomUUID(),
            "ACC-1", "ACC-2", new BigDecimal("25.00"), "USD", Instant.now());

    @Test
    void postsBalancedDebitAndCreditForANewEvent() {
        when(processedEvents.markProcessed(LedgerPostingService.CONSUMER, payment.eventId())).thenReturn(true);
        when(accounts.findById("ACC-1")).thenReturn(Optional.of(new Account("ACC-1", "USD")));
        when(accounts.findById("ACC-2")).thenReturn(Optional.of(new Account("ACC-2", "USD")));

        assertThat(service.post(payment)).isEqualTo(LedgerPostingService.Outcome.POSTED);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<LedgerEntry>> saved = ArgumentCaptor.forClass(List.class);
        verify(entries).saveAll(saved.capture());
        assertThat(saved.getValue())
                .extracting(LedgerEntry::accountId, LedgerEntry::direction, LedgerEntry::amount)
                .containsExactly(
                        tuple("ACC-1", Direction.DEBIT, new BigDecimal("25.00")),
                        tuple("ACC-2", Direction.CREDIT, new BigDecimal("25.00")));
    }

    @Test
    void skipsTheSideEffectWhenTheEventWasAlreadyProcessed() {
        when(processedEvents.markProcessed(LedgerPostingService.CONSUMER, payment.eventId())).thenReturn(false);

        assertThat(service.post(payment)).isEqualTo(LedgerPostingService.Outcome.DUPLICATE);

        verifyNoInteractions(accounts, entries);
    }

    @Test
    void unknownAccountIsReportedAsRetryable() {
        when(processedEvents.markProcessed(any(), any())).thenReturn(true);
        when(accounts.findById("ACC-1")).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.post(payment)).isInstanceOf(AccountNotFoundException.class);

        verify(entries, never()).saveAll(any());
    }

    @Test
    void currencyMismatchIsReportedAsInvalid() {
        when(processedEvents.markProcessed(any(), any())).thenReturn(true);
        when(accounts.findById("ACC-1")).thenReturn(Optional.of(new Account("ACC-1", "EUR")));

        assertThatThrownBy(() -> service.post(payment)).isInstanceOf(InvalidEventException.class);

        verify(entries, never()).saveAll(any());
    }
}
