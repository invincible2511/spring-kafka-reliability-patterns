package io.github.invincible2511.reliability.outbox;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.context.TestPropertySource;

/** Runs without the scheduled relay so the test alone decides who locks which rows. */
@TestPropertySource(properties = "outbox.relay.enabled=false")
class OutboxConcurrentRelayIT extends AbstractIntegrationTest {

    @Autowired
    OutboxRepository outbox;

    @BeforeEach
    void sixPendingRows() {
        jdbc.sql("DELETE FROM payments.outbox_event").update();
        for (int i = 0; i < 6; i++) {
            String key = "key-" + i;
            transactionTemplate.executeWithoutResult(
                    status -> outbox.insert(UUID.randomUUID(), "test-topic", key, "Test", "{}", null));
        }
    }

    @Test
    void concurrentRelaysLockDisjointBatches() throws Exception {
        CountDownLatch firstHoldsLocks = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Future<List<Long>> first = executor.submit(() -> transactionTemplate.execute(status -> {
                List<Long> ids = ids(outbox.lockNextBatch(4, new String[0]));
                firstHoldsLocks.countDown();
                awaitQuietly(releaseFirst);
                return ids;
            }));
            assertThat(firstHoldsLocks.await(10, TimeUnit.SECONDS)).isTrue();

            List<Long> second = transactionTemplate.execute(status -> ids(outbox.lockNextBatch(10, new String[0])));
            releaseFirst.countDown();

            assertThat(first.get(10, TimeUnit.SECONDS)).hasSize(4);
            assertThat(second).hasSize(2).doesNotContainAnyElementsOf(first.get());
        } finally {
            releaseFirst.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void backlogGaugeReportsRowsWaitingForTheRelay() {
        assertThat(meterRegistry.get("outbox.events.pending").gauge().value()).isEqualTo(6.0);
    }

    private static List<Long> ids(List<OutboxEvent> events) {
        return events.stream().map(OutboxEvent::id).toList();
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
