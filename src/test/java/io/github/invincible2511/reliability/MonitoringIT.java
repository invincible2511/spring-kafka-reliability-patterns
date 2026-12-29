package io.github.invincible2511.reliability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.github.invincible2511.reliability.events.Topics;
import io.github.invincible2511.reliability.support.AbstractIntegrationTest;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.micrometer.metrics.test.autoconfigure.AutoConfigureMetrics;
import org.springframework.boot.micrometer.tracing.test.autoconfigure.AutoConfigureTracing;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.client.RestTestClient;

@AutoConfigureMetrics
@AutoConfigureTracing
@TestPropertySource(properties = "management.opentelemetry.tracing.export.schedule-delay=100ms")
class MonitoringIT extends AbstractIntegrationTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);

    @TestConfiguration
    static class SpanCollector {

        @Bean
        InMemorySpanExporter spans() {
            return InMemorySpanExporter.create();
        }
    }

    @Autowired
    RestTestClient http;

    @Autowired
    InMemorySpanExporter spans;

    @Test
    void oneTraceCoversTheRequestAndTheLedgerPosting() {
        String traceId = "4bf92f3577b34da6a3ce929d0e0e4736";
        Map<?, ?> payment = http.post().uri("/payments")
                .header("traceparent", "00-" + traceId + "-00f067aa0ba902b7-01")
                .body(Map.of("payerAccount", "ACC-1001", "payeeAccount", "ACC-1002", "amount", "3.00",
                        "currency", "USD"))
                .exchange()
                .expectStatus().isCreated()
                .expectBody(Map.class).returnResult().getResponseBody();

        var record = topics.awaitRecord(Topics.PAYMENT_EVENTS, (String) payment.get("id"));
        assertThat(new String(record.headers().lastHeader("traceparent").value())).contains(traceId);
        await().atMost(TIMEOUT).untilAsserted(() -> assertThat(spans.getFinishedSpanItems())
                .filteredOn(span -> span.getTraceId().equals(traceId))
                .extracting(SpanData::getKind)
                .contains(SpanKind.SERVER, SpanKind.CONSUMER));
    }

    @Test
    void everyMetricInTheAlertsAndTheDashboardExists() throws IOException {
        Set<String> used = new TreeSet<>();
        for (String file : List.of("alerts.yml", "grafana/dashboards/reliability-patterns.json")) {
            String queries = Files.readString(Path.of("monitoring", file)).lines()
                    .filter(line -> line.contains("expr"))
                    .collect(Collectors.joining("\n"));
            Matcher metric = Pattern.compile("\\b(outbox|ledger|kafka)_[a-z_]+").matcher(queries);
            while (metric.find()) {
                used.add(metric.group());
            }
        }
        assertThat(used).hasSizeGreaterThan(5);
        await().atMost(TIMEOUT).untilAsserted(() -> {
            String scrape = http.get().uri("/actuator/prometheus").exchange()
                    .expectStatus().isOk()
                    .expectBody(String.class).returnResult().getResponseBody();
            assertThat(used).allSatisfy(name -> assertThat(scrape).containsPattern("(?m)^" + name + "[ {]"));
        });
    }
}
