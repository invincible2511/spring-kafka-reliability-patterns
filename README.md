# Transactional outbox, idempotent consumer and retry/DLQ patterns with Spring Boot and Kafka

Runnable reference implementations of three reliability patterns for event-driven services built with Spring Boot 3, Apache Kafka and PostgreSQL: the **transactional outbox** (polling publisher with `FOR UPDATE SKIP LOCKED`), the **idempotent Kafka consumer** (deduplication in the same database transaction as the side effect), and **non-blocking retries with a dead-letter topic** (`@RetryableTopic`). Each pattern is covered by Testcontainers integration tests that show the behaviour, not just the happy path.

The domain is a small payments flow: a `payments` service accepts a payment and emits `PaymentCreated`; a `ledger` service consumes it and posts a balanced debit and credit.

```mermaid
flowchart LR
    API[POST /payments] --> PS[PaymentService]
    PS -->|one transaction| DB1[(payments.payment<br/>payments.outbox_event)]
    DB1 --> R[OutboxRelay]
    R --> T[[payment-events]]
    T --> L[PaymentEventListener]
    L -->|one transaction| DB2[(ledger.processed_event<br/>ledger.ledger_entry)]
    L -. failure .-> RT[[payment-events-retry-0..2]]
    RT -. still failing .-> DLT[[payment-events-dlt]]
```

Both services live in one Spring Boot application, in separate packages and separate PostgreSQL schemas, so the project runs with a single command. In production they would be separate deployables with separate databases; nothing in the code relies on them sharing one.

Stack: Java 21, Spring Boot 3.5, Spring for Apache Kafka 3.3, Spring Data JDBC, Flyway, PostgreSQL 17, Kafka 3.9 (KRaft), Testcontainers.

## Transactional outbox in Spring Boot

**Problem.** A service that writes to its database and then publishes to Kafka has a dual-write problem. If the commit succeeds and the publish fails (or the process dies in between), downstream services never hear about the change. Publishing first is worse: consumers may act on a change that is then rolled back.

**Solution.** Write the event to an `outbox_event` table in the same local transaction as the business row. A separate relay reads unpublished rows, sends them to Kafka, and marks them published.

```mermaid
sequenceDiagram
    participant C as Client
    participant P as PaymentService
    participant DB as PostgreSQL
    participant R as OutboxRelay
    participant K as Kafka
    C->>P: POST /payments
    P->>DB: BEGIN; INSERT payment; INSERT outbox_event; COMMIT
    P-->>C: 201 Created
    loop every poll-interval
        R->>DB: BEGIN; SELECT ... FOR UPDATE SKIP LOCKED
        R->>K: send batch (acks=all, idempotent producer)
        K-->>R: acks
        R->>DB: UPDATE published_at = now(); COMMIT
    end
```

Code:
- [`PaymentService`](src/main/java/io/github/invincible2511/reliability/payments/PaymentService.java) writes the payment and the event in one `@Transactional` method.
- [`OutboxWriter`](src/main/java/io/github/invincible2511/reliability/outbox/OutboxWriter.java) uses `Propagation.MANDATORY`, so an outbox row cannot be written outside a business transaction.
- [`OutboxRelay`](src/main/java/io/github/invincible2511/reliability/outbox/OutboxRelay.java) is the polling publisher.
- [`OutboxRepository`](src/main/java/io/github/invincible2511/reliability/outbox/OutboxRepository.java) holds the `FOR UPDATE SKIP LOCKED` query.
- [`V1__payments.sql`](src/main/resources/db/migration/V1__payments.sql) defines the table and a partial index on unpublished rows.

**Delivery guarantee: at-least-once.** The relay marks rows published only after Kafka acknowledged the whole batch. If it crashes after the acknowledgement but before its commit, the rows are sent again on the next poll. Duplicates are therefore expected, and every event carries a stable `eventId` (assigned when the outbox row is written) so consumers can discard them.

**Trade-offs.**
- The relay holds row locks while it waits for Kafka acknowledgements. Keep batches small and `send-timeout` bounded.
- `SKIP LOCKED` lets several relay instances drain the table in parallel, but two instances can then publish events for the same key out of order. If strict per-key order matters, run one active relay (set `outbox.relay.enabled=false` on the others) or partition the outbox by key.
- Polling adds latency (up to `poll-interval`) and load on the database. Published rows need a retention job (not included here).
- Change data capture (for example Debezium's outbox event router) avoids polling by reading the write-ahead log, at the cost of running and operating Kafka Connect.

**When not to use it.** If losing an event is acceptable (metrics, cache invalidation hints), or if the service has no database of its own, publishing directly is simpler.

## Idempotent Kafka consumer

**Problem.** Kafka consumers see duplicates: the outbox above is at-least-once, producers retry, and a consumer that crashes after doing its work but before committing offsets gets the same records again after a rebalance. For a ledger, processing a payment twice means moving money twice.

**Solution.** Record the event id in a `processed_event` table **in the same database transaction** as the side effect. The insert uses `ON CONFLICT DO NOTHING`; if no row was inserted, the event was already processed and is skipped.

```mermaid
sequenceDiagram
    participant K as Kafka
    participant L as Ledger consumer
    participant DB as PostgreSQL
    K->>L: PaymentCreated(eventId=E1)
    L->>DB: BEGIN; INSERT processed_event(E1) -> 1 row; INSERT 2 ledger entries; COMMIT
    Note over L,K: crash before the offset commit
    K->>L: PaymentCreated(eventId=E1) again
    L->>DB: BEGIN; INSERT processed_event(E1) -> 0 rows; COMMIT (skip)
```

Code:
- [`LedgerPostingService`](src/main/java/io/github/invincible2511/reliability/ledger/LedgerPostingService.java) marks the event processed and posts the entries in one transaction.
- [`ProcessedEventRepository`](src/main/java/io/github/invincible2511/reliability/ledger/ProcessedEventRepository.java) holds the `INSERT ... ON CONFLICT DO NOTHING`.
- [`V2__ledger.sql`](src/main/resources/db/migration/V2__ledger.sql) defines `processed_event` with primary key `(consumer, event_id)`.

Two deliveries of the same event racing each other (for example during a rebalance) are also safe: the second insert waits on the primary key until the first transaction ends, then inserts nothing.

**Trade-offs.**
- This only works when the side effect is in the same database as the dedupe table. A call to an external API cannot be rolled back with it; you need the downstream system to accept an idempotency key instead.
- The table grows with every event. Delete rows older than the longest possible redelivery window (topic retention plus replay tolerance).
- Dedupe by a producer-assigned event id, not by Kafka offset: a re-published outbox row gets a new offset but keeps its event id.

**When not to use it.** If the operation is naturally idempotent (an upsert of the latest state, a `SET` rather than an increment), a dedupe table adds nothing.

## Kafka retry and dead-letter topic with Spring

**Problem.** Some failures are transient (a dependency is briefly unavailable, reference data has not arrived yet) and some are permanent (malformed payloads, business rule violations). Retrying in place blocks the whole partition; giving up immediately loses recoverable work; retrying forever lets one poison message stall everything behind it.

**Solution.** Spring Kafka's `@RetryableTopic` re-publishes a failed record to a chain of retry topics with increasing delays, so the main partition keeps moving. After the last attempt the record goes to a dead-letter topic (DLT) with the exception details in headers. Exceptions that retrying cannot fix are excluded and go straight to the DLT.

In this project, with the default settings (4 attempts, 1 s initial delay, multiplier 2):

| Attempt | Topic | Delay before attempt |
|---|---|---|
| 1 | `payment-events` | none |
| 2 | `payment-events-retry-0` | 1 s |
| 3 | `payment-events-retry-1` | 2 s |
| 4 | `payment-events-retry-2` | 4 s |
| - | `payment-events-dlt` | handled by `@DltHandler` |

An unknown ledger account (`AccountNotFoundException`) is treated as transient: account provisioning may simply not have arrived yet. Malformed JSON or a currency mismatch (`InvalidEventException`) is a poison message and skips the retries.

Code:
- [`PaymentEventListener`](src/main/java/io/github/invincible2511/reliability/ledger/PaymentEventListener.java): `@RetryableTopic`, the `exclude` list and the `@DltHandler`.
- [`AccountNotFoundException`](src/main/java/io/github/invincible2511/reliability/ledger/AccountNotFoundException.java) (retried) and [`InvalidEventException`](src/main/java/io/github/invincible2511/reliability/ledger/InvalidEventException.java) (not retried).
- Retry settings are under `ledger.retry` in [`application.yml`](src/main/resources/application.yml).

Each attempt runs in its own transaction, so a failed attempt also rolls back its `processed_event` row and the retry is not mistaken for a duplicate.

**Trade-offs.**
- **Ordering.** While a record waits in a retry topic, later records with the same key are processed. That is fine here (each payment produces one independent posting), but wrong for flows where order matters, such as "created" followed by "cancelled" for the same payment. For those, use blocking retries (`DefaultErrorHandler` with a `BackOff`) and accept that the partition stalls, or make the consumer tolerate out-of-order events.
- Each retry topic is another topic to provision, monitor and secure.
- A DLT is only useful if someone looks at it. Alert on its growth and have a replay procedure (re-publish to the main topic after fixing the cause; the idempotent consumer makes replays safe).

**When not to use it.** For low-volume consumers where a short blocking retry is acceptable, the default error handler is simpler and preserves order.

## Running it locally

Prerequisites: JDK 21, Maven 3.9+, Docker.

```bash
docker compose up -d
mvn spring-boot:run
```

Flyway creates the `payments` and `ledger` schemas and three demo ledger accounts: `ACC-1001` and `ACC-1002` (USD), `ACC-2001` (EUR).

Run the tests (unit tests with Surefire, `*IT` integration tests with Failsafe and Testcontainers):

```bash
mvn verify
```

Integration tests are skipped, not failed, when Docker is not available.

## Observing each pattern

Create a payment and check both sides:

```bash
curl -s -X POST localhost:8080/payments -H 'Content-Type: application/json' \
  -d '{"payerAccount":"ACC-1001","payeeAccount":"ACC-1002","amount":"25.00","currency":"USD"}'

curl -s localhost:8080/ledger/accounts/ACC-1002
docker compose exec postgres psql -U reliability -c \
  "select id, event_id, message_key, published_at from payments.outbox_event order by id desc limit 5"
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic payment-events --from-beginning --property print.key=true --property print.headers=true
```

**Simulate a relay crash (duplicate delivery).** Clear `published_at` on a row. The relay publishes the same event id again; the ledger logs `Skipped duplicate event` and the balance does not change.

```bash
docker compose exec postgres psql -U reliability -c \
  "update payments.outbox_event set published_at = null where id = (select max(id) from payments.outbox_event)"
```

**Simulate a transient failure.** Pay into an account that does not exist; watch the attempts in the log and the record arrive on the DLT about 7 seconds later.

```bash
curl -s -X POST localhost:8080/payments -H 'Content-Type: application/json' \
  -d '{"payerAccount":"ACC-1001","payeeAccount":"ACC-9999","amount":"5.00","currency":"USD"}'
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic payment-events-dlt --from-beginning --property print.headers=true
```

**Metrics** (via `/actuator/metrics/{name}`):

| Metric | Meaning |
|---|---|
| `outbox.events.pending` | Unpublished outbox rows. A growing value means the relay or Kafka is down. |
| `outbox.events.published` | Rows the relay has published. |
| `ledger.events` (tag `outcome=posted\|duplicate`) | Consumer outcomes, including skipped duplicates. |
| `ledger.events.dead.lettered` | Records that reached the DLT handler. |
| `kafka.consumer.fetch.manager.records.lag.max` | Consumer lag, from the Kafka client metrics Spring Boot registers. |

## What the tests prove

| Test | Proves |
|---|---|
| [`TransactionalOutboxIT`](src/test/java/io/github/invincible2511/reliability/outbox/TransactionalOutboxIT.java) | A committed payment is published with the event id stored in the outbox and the row is marked published; a rolled-back payment leaves no outbox row and is never published; writing to the outbox outside a transaction fails. |
| [`OutboxConcurrentRelayIT`](src/test/java/io/github/invincible2511/reliability/outbox/OutboxConcurrentRelayIT.java) | Two concurrent relays lock disjoint batches (`SKIP LOCKED`); the backlog gauge counts pending rows. |
| [`IdempotentConsumerIT`](src/test/java/io/github/invincible2511/reliability/ledger/IdempotentConsumerIT.java) | The same event delivered twice is posted once; an outbox re-publish after a simulated relay crash does not double-post; every posting nets to zero. |
| [`RetryAndDeadLetterIT`](src/test/java/io/github/invincible2511/reliability/ledger/RetryAndDeadLetterIT.java) | A transient failure goes through exactly one record on each of the three retry topics, then the DLT, with the cause in headers and nothing posted; a poison message skips the retry topics; an event succeeds on a later attempt once the missing account appears, and never reaches the DLT. |
| [`ActuatorIT`](src/test/java/io/github/invincible2511/reliability/ActuatorIT.java) | Health is up; the backlog and consumer-lag metrics are exposed. |
| `*Test` unit tests | Relay marks rows published only after all acks and rolls back on a failed send; posting logic, duplicate path, retryable versus non-retryable errors; tolerant event parsing. |

## FAQ

**Does the transactional outbox give exactly-once delivery?**
No. It guarantees that an event is published if and only if its transaction committed, and that it is published at least once. Exactly-once *processing* comes from pairing it with an idempotent consumer.

**Why not use Kafka transactions instead?**
Kafka transactions make writes to several Kafka topics atomic. They do not make a PostgreSQL commit and a Kafka write atomic, which is the problem the outbox solves.

**Why `FOR UPDATE SKIP LOCKED`?**
It lets several relay instances poll the same table without blocking each other or publishing the same row concurrently. Rows locked by one instance are invisible to the others until that transaction ends.

**Why deduplicate by event id rather than Kafka offset?**
A re-published outbox row lands at a new offset. The event id is assigned once, when the row is written, so it is the same on every delivery.

**When should a Kafka consumer use blocking retries instead of retry topics?**
When per-key ordering matters more than throughput. Retry topics keep the partition moving but let later records overtake the failed one.

**What should happen to messages on the dead-letter topic?**
Alert on them, fix the cause, and re-publish them to the main topic. Because the consumer is idempotent, replaying a record that was in fact processed is harmless.

## Project layout

```
src/main/java/io/github/invincible2511/reliability/
  events/    PaymentCreated event and topic name shared by both sides
  payments/  REST API and PaymentService (writes payment + outbox row)
  outbox/    OutboxWriter, OutboxRelay, repository, metrics
  ledger/    PaymentEventListener (retries, DLT), LedgerPostingService (idempotent posting)
src/main/resources/db/migration/  Flyway migrations
src/test/java/...                 unit tests (*Test) and Testcontainers integration tests (*IT)
```

## License

[MIT](LICENSE)
