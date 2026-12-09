# Event-Driven Order Pipeline — Saga + Transactional Outbox

Three independently deployable Spring Boot services (order, payment, inventory) coordinating a
distributed transaction over Kafka, using the **transactional outbox** pattern for atomic
state-and-event writes, **idempotent consumers** for effectively-once processing, and a
**saga with compensating transactions** for rollback across service boundaries.

**44 tests, all passing** — including an end-to-end test that boots all three services against a
real Kafka and real Postgres and proves that a declined payment actually releases held stock.

---

## What it is

The backend of an order flow: place an order → reserve stock → capture payment → confirm. Any step
can fail, and when a late step fails, earlier successful steps must be *undone*. There is no
distributed transaction available, so correctness has to be built rather than declared.

## The problems it solves

### 1. The dual-write problem

```java
orderRepository.save(order);              // → Postgres
kafkaTemplate.send("order.events", evt);  // → Kafka
```

There is no transaction spanning both. Crash in between and you get either an order nobody was told
about (silently lost — no stock reserved, no payment taken, customer waiting) or an event announcing
an order that does not exist.

**Solution:** write the event as a *row in the same database*, in the same transaction. A relay
publishes it afterwards. The dual write disappears — there is only one write, to one database.

```
BEGIN;
  INSERT INTO orders (...);   -- business state
  INSERT INTO outbox (...);   -- the event, as data
COMMIT;                       -- atomic: both, or neither
```

`OutboxAtomicityTest` forces a rollback *after* both rows are written and asserts that neither
survives.

### 2. At-least-once delivery means duplicates are guaranteed

The relay can publish and then crash before marking the row sent; on restart it republishes. That is
inherent, so instead of pretending otherwise, **every consumer is idempotent**:

```sql
INSERT INTO processed_message (consumer_group, event_id, processed_at)
VALUES (?, ?, ?) ON CONFLICT DO NOTHING;
```

as the first statement of the same transaction as the business side effect. `IdempotentProcessorTest`
fires **32 threads delivering one event simultaneously** and asserts the side effect runs exactly once.

### 3. Rolling back across services

A payment declines *after* stock was reserved. You cannot `ROLLBACK` — the reservation committed in
another service's database minutes ago. A saga performs a **compensating transaction** instead:

```
PaymentFailed → order enters COMPENSATING
              → ReleaseInventory command
              → inventory releases the hold
              → InventoryReleased event
              → order reaches CANCELLED
```

The order does **not** go straight to `CANCELLED`. It waits for confirmation. Skipping that state is
the classic saga bug: the order looks finished while stock stays reserved forever.

### 4. One bad message must not stop everything

Kafka partitions are strictly ordered, so a record that can never succeed blocks every record behind
it. Retries are bounded (exponential backoff, 60s budget) and then the record goes to a dead letter
topic so the partition keeps moving — with an admin API to inspect and replay it.

---

## Architecture

```
   POST /api/orders
         │
         ▼
   ┌─────────────────────┐  order.events   ┌──────────────────────┐
   │   ORDER SERVICE     │────────────────►│  INVENTORY SERVICE   │
   │  saga orchestrator  │◄────────────────│  reserve / release   │
   │  orders + outbox    │ inventory.events│  stock + outbox      │
   └──────────┬──────────┘                 └──────────────────────┘
              │  payment.events                        ▲
              ▼                                        │
   ┌──────────────────────┐                            │
   │   PAYMENT SERVICE    │────────────────────────────┘
   │  capture / refund    │
   │  payments + outbox   │
   └──────────────────────┘

   Each service: its own database, its own outbox, its own dedup table.
   No service reads another's tables. The only coupling is the event contract.
```

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for sequence diagrams, the full failure model,
and the decision log.

---

## Quick start

```bash
docker compose up --build        # Kafka + 3 Postgres + 3 services

# stock a SKU
curl -X POST localhost:8083/api/stock -H 'Content-Type: application/json' \
  -d '{"sku":"WIDGET","quantity":100}'

# HAPPY PATH
curl -X POST localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"c1","currency":"USD","lines":[{"sku":"WIDGET","quantity":2,"unitPrice":15.00}]}'
# → poll until CONFIRMED
curl localhost:8081/api/orders/<id>

# COMPENSATION — over the 10,000 authorisation limit, so payment declines
curl -X POST localhost:8081/api/orders -H 'Content-Type: application/json' \
  -d '{"customerId":"c1","currency":"USD","lines":[{"sku":"WIDGET","quantity":20,"unitPrice":1000.00}]}'
# → order becomes CANCELLED, and stock returns to 98
curl localhost:8083/api/stock/WIDGET

# Outbox operations
curl localhost:8081/admin/outbox/stats
curl localhost:8081/admin/outbox/failed
curl -X POST localhost:8081/admin/outbox/replay
```

### Tests

```bash
mvn clean verify      # 44 tests; Testcontainers starts real Kafka + Postgres
```

Requires a running Docker daemon.
> On Colima, point Testcontainers at its socket once:
> ```bash
> echo 'docker.host=unix\:///'"$HOME"'/.colima/default/docker.sock' > ~/.testcontainers.properties
> ```

---

## Java & engineering principles demonstrated

### Language features (Java 21)

| Feature | Where | Why it earns its place |
|---|---|---|
| **Sealed interfaces** | `DomainEvent` | The set of events crossing a service boundary is a closed, versioned contract. Combined with pattern-matching `switch`, adding an event becomes a **compile error** in every consumer that must handle it — instead of a message silently ignored in production. |
| **Pattern matching for switch** | every listener's `dispatch` | Exhaustive dispatch with no casting and no visitor boilerplate. |
| **Records** | all 10 events, `ReservationOutcome` | Immutable messages. An event is a statement of fact; it must not be mutable after publication. |
| **Sealed result types** | `ReservationOutcome` | Models "succeeded or was rejected" in the type system rather than as an exception. |
| **Text blocks** | JPQL/SQL queries, test fixtures | Multi-line SQL that is actually readable. |
| **`@ElementCollection` + `@Embeddable`** | `Order.Line`, `Reservation.Line` | Value objects with no independent identity — modelled as such rather than as spurious entities. |

### OOP & domain modelling

- **Rich domain model, not an anaemic one.** `Order` enforces its own state machine — `markCancelled()`
  from `INVENTORY_RESERVED` *throws*, because that transition would abandon reserved stock. The
  invariant lives on the entity, so no service class can violate it.
- **Encapsulation with intent.** `getLines()` returns `List.copyOf(...)`; a caller cannot mutate
  aggregate internals. JPA's required no-arg constructor is `protected`, so application code must go
  through the factory and cannot build an invalid object.
- **Tell, don't ask.** `stockItem.reserve(qty)` rather than reading `available`, subtracting, and
  writing back — the object protects its own invariant.

### SOLID

- **SRP** — `OutboxWriter` writes rows; `OutboxPublisher` publishes them; `OutboxDrainScheduler`
  decides *when*. The last split is not cosmetic: merging the timer into the publisher reintroduces
  the self-invocation bug described below.
- **OCP** — a new saga step is a new event type plus a new `case`. Existing handlers do not change,
  but the compiler still forces every consumer to consider it.
- **DIP** — `PaymentService` depends on the `PaymentGateway` interface, so tests can force a decline
  deterministically. The compensation path is the most important half of a saga; a test that cannot
  trigger a failure cannot exercise it.

### Concurrency & transactions

| Technique | Where | Purpose |
|---|---|---|
| `SELECT ... FOR UPDATE SKIP LOCKED` | outbox relay | Competing consumers scale out instead of queueing behind each other |
| `SELECT ... FOR UPDATE` | stock reservation | Serialises access to a scarce SKU — verified by a test where 20 concurrent orders for 5 units admit *exactly* 5 |
| Deterministic lock ordering | multi-line reservations | Sorting SKUs makes an ABBA deadlock structurally impossible |
| Optimistic locking (`@Version`) | `Order`, `Payment`, `StockItem` | Two saga events for one order can be handled concurrently; without a version the second write silently overwrites the first |
| `Propagation.MANDATORY` | `OutboxWriter` | Refuses to run outside a transaction — the pattern's guarantee is void without one |
| Validate-then-mutate | `InventoryService.reserve` | A rejection never leaves partial state, so no rollback is needed and the caller's transaction stays healthy |

### Two Spring transaction traps — hit, diagnosed, fixed, and regression-tested

Both produce code that *looks* correct and silently does nothing. Being able to explain these is a
genuine seniority signal.

**1. Self-invocation bypasses the proxy.**
```java
@Scheduled(fixedDelay = 200)
public void publishPending() { drainOnce(); }   // calls the RAW method — proxy never involved

@Transactional(REQUIRES_NEW)
public int drainOnce() { ... }                  // annotation has NO effect
```
The drain ran with no transaction, the pessimistic lock threw, and nothing was ever published.
**Fix:** the timer lives in a separate bean, so the call must cross the proxy boundary.
Guarded by `OutboxSchedulerIntegrationTest`.

**2. An inner exception poisons the outer transaction.**
```java
@Transactional void onEvent() {
    try { inventory.reserve(...); }              // joins the SAME transaction
    catch (InsufficientStockException e) { recover(); }   // we "recover"...
}                                                 // commit → UnexpectedRollbackException
```
Spring marks the shared transaction rollback-only the instant a `@Transactional` method exits with a
runtime exception; catching it later does not clear the flag. In this system it also triggered the
retry machinery and **stalled the whole partition for 60 seconds** — the end-to-end suite ran in 83s.
**Fix:** return a `ReservationOutcome` instead of throwing. The suite now runs in **17s**.

**3. `save()` does not always insert.**
`ProcessedMessage` has an assigned composite id, so Spring Data's `isNew()` routes it to
`merge()` — SELECT then UPDATE, which never violates the primary key. Every duplicate was silently
accepted and the deduplication did nothing. **Fix:** an explicit native
`INSERT ... ON CONFLICT DO NOTHING` returning an affected-row count.

### Data & persistence

- **Flyway**, with migrations namespaced per service (`db/migration/common` + `db/migration/order`)
  so shared infrastructure and service-specific schema stay distinct
- **`ddl-auto: validate`** — entity/schema drift is a startup failure, not a 3am runtime error.
  It caught a real `CHAR(3)` vs `VARCHAR(3)` mismatch during development.
- **Partial indexes** — `WHERE status = 'PENDING'` keeps the relay's hot index small and
  cache-resident regardless of how many published rows await cleanup
- **Constraints as the last line of defence** — `UNIQUE (order_id)` on payments means the database
  physically refuses a double charge even if every application guard is bypassed
- **`BigDecimal` for money** — `0.1 + 0.2 != 0.3` in binary floating point, and the error compounds
  across a ledger

### Testing

| Suite | Count | Proves |
|---|---|---|
| `OrderStatusTransitionTest` | 10 | State machine legality — pure unit, no Spring |
| `OutboxAtomicityTest` | 5 | Business row and event commit or roll back **together** |
| `OutboxPublisherTest` | 4 | `SKIP LOCKED` — 8 concurrent pollers, 50 entries, zero double-sends |
| `OutboxSchedulerIntegrationTest` | 1 | The relay timer actually runs (self-invocation regression guard) |
| `IdempotentProcessorTest` | 5 | 32 concurrent deliveries → side effect runs **once** |
| `PaymentServiceTest` | 8 | Never double-charge; declines are announced, not swallowed |
| `InventoryConcurrencyTest` | 7 | 20 concurrent orders for 5 units → **exactly 5** admitted |
| `SagaEndToEndTest` | 4 | All three services, real Kafka, real Postgres, real compensation |

Notable choices:

- **Real Kafka and Postgres, never mocks.** The claims are *"these two rows commit atomically"* and
  *"the database arbitrates this race"*. Both are properties of Postgres. A mock would verify that
  we call a method, not that the property holds.
- **`CountDownLatch` start gates.** Without one, threads trickle in as the executor schedules them
  and no contention is ever created — a common way for a concurrency test to pass while proving nothing.
- **Deterministic failure injection.** The gateway declines above a fixed amount rather than
  randomly, so the compensation path is reproducible instead of flaky.
- **`@DirtiesContext` where it is load-bearing.** Spring caches test contexts across classes; a
  scheduler-enabled context kept polling the shared database during other tests and corrupted their
  assertions. That was a genuine cross-test failure, not hygiene.

---

## Project layout

```
common/                     shared contract + infrastructure
├── events/                 sealed DomainEvent hierarchy (10 events + 1 command)
├── outbox/                 OutboxEntry, OutboxWriter, OutboxPublisher, OutboxDrainScheduler
├── idempotency/            ProcessedMessage, IdempotentProcessor
├── config/                 Kafka producer/consumer + DLT error handler
└── db/migration/common/    outbox + processed_message tables

order-service/              saga orchestrator, REST API, outbox admin
payment-service/            capture / refund, PaymentGateway abstraction
inventory-service/          reserve / release / commit, stock API
e2e-tests/                  all three services in one JVM, one Kafka, three databases
docs/ARCHITECTURE.md        diagrams, failure model, decision log, known limitations
```

---

## Resume bullet

> Built an event-driven order pipeline of three Spring Boot services over Kafka, using the
> transactional outbox pattern to eliminate the dual-write problem between Postgres and Kafka, and
> idempotent consumers keyed on `(consumer_group, event_id)` to turn at-least-once delivery into
> effectively-once processing — verified by tests asserting exactly one side effect from 32
> concurrent deliveries and exactly 5 admitted reservations from 20 concurrent orders for 5 units.
> Implemented an orchestration saga with compensating transactions, proven end-to-end by a
> Testcontainers test that boots all three services against real Kafka and Postgres and asserts a
> declined payment releases held inventory. Diagnosed and fixed a `@Transactional` rollback-only
> propagation bug causing Kafka head-of-line blocking, cutting end-to-end suite time from 83s to 17s.

## Interview questions this project prepares you for

- What is the dual-write problem, and why is 2PC the wrong answer?
- Walk me through the outbox pattern. What guarantee does it give — and what does it *not*?
- Why is `SKIP LOCKED` essential rather than just `FOR UPDATE`?
- How do you make a consumer idempotent? Why is `if (exists) return;` wrong?
- Why key the dedup table on `(consumer_group, event_id)` instead of `event_id`?
- Orchestration vs choreography — when would you pick each?
- Why reserve inventory before capturing payment?
- What is head-of-line blocking in Kafka, and how does a DLT address it?
- Explain `@Transactional` self-invocation. Why did the annotation do nothing?
- Why does catching an exception from an inner `@Transactional` method not save the transaction?
- How is per-order event ordering guaranteed? Why is there no global ordering?
- What does `acks=all` plus `enable.idempotence=true` buy you, and what does it cost?
