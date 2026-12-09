# Architecture — Event-Driven Order Pipeline

## 1. The two problems this system exists to solve

### Problem A — the dual-write problem

An order service must do two things when an order is placed:

```java
orderRepository.save(order);              // → Postgres
kafkaTemplate.send("order.events", evt);  // → Kafka
```

There is **no transaction that spans both systems**. Whatever order you choose, a crash in between
produces a permanently inconsistent state:

| Order of operations | Crash point | Result |
|---|---|---|
| DB first, then Kafka | after commit, before send | Order exists, nobody is told. Inventory never reserved. **Silent lost order.** |
| Kafka first, then DB | after send, before commit | Event announced for an order that does not exist. Downstream reserves stock for a phantom. |

Two-phase commit across Postgres and Kafka is theoretically possible and practically a bad idea:
XA is slow, adds a coordinator as a single point of failure, and Kafka's support for it is
effectively unused in the industry.

**The transactional outbox solves it by removing the second system from the transaction entirely.**
The event is written *as a row in the same database*, in the same local transaction:

```
BEGIN;
  INSERT INTO orders (...);          -- business state
  INSERT INTO outbox (...);          -- the event, as data
COMMIT;                              -- atomic: both, or neither
```

A separate relay then reads outbox rows and publishes them to Kafka. The dual write is gone; there
is only ever one write, to one database.

### Problem B — at-least-once delivery

The relay can publish to Kafka and then crash before marking the row published. On restart it
republishes. This is unavoidable without distributed transactions, so the system **accepts
at-least-once delivery and makes every consumer idempotent** instead of pretending otherwise.

## 2. System overview

```
                    ┌────────────────────────────────────────┐
   POST /api/orders │            ORDER SERVICE               │
   ─────────────────►  ┌──────────────────────────────────┐  │
                    │  │ OrderSagaOrchestrator            │  │
                    │  │  • owns saga state               │  │
                    │  │  • decides compensation          │  │
                    │  └───────────────┬──────────────────┘  │
                    │   ┌──────────────▼───────────────┐     │
                    │   │  ONE LOCAL TRANSACTION       │     │
                    │   │   orders ▐ outbox            │     │
                    │   └──────────────┬───────────────┘     │
                    │        OutboxDrainScheduler            │
                    │           ↓ SKIP LOCKED                │
                    └───────────────┬────────────────────────┘
                                    │ order.events  (key = orderId)
              ┌─────────────────────┴─────────────────────┐
              ▼                                           ▼
  ┌────────────────────────┐                 ┌────────────────────────┐
  │   INVENTORY SERVICE    │                 │    PAYMENT SERVICE     │
  │  idempotent consumer   │                 │  idempotent consumer   │
  │  own DB + own outbox   │                 │  own DB + own outbox   │
  └───────────┬────────────┘                 └───────────┬────────────┘
              │ inventory.events                         │ payment.events
              └─────────────────────┬─────────────────────┘
                                    ▼
                            back to ORDER SERVICE
```

Each service owns its own database. No service reads another's tables — the only coupling is the
event contract in the `common` module.

## 3. The saga

### Happy path

```
Client   Order          Inventory        Payment
  │        │                │               │
  ├─POST──►│                │               │
  │  202   ├─OrderCreated──►│               │
  │        │                ├─reserve stock │
  │        │◄─InventoryReserved──────────────┤
  │        │  state=INVENTORY_RESERVED       │
  │        │                │  (also consumes InventoryReserved)
  │        │                │               ├─charge card
  │        │◄─PaymentCaptured────────────────┤
  │        │  state=CONFIRMED                │
  │        ├─OrderConfirmed─►│               │
  │        │                ├─commit hold    │
```

### Compensation path — the reason this is a saga

```
Client   Order          Inventory        Payment
  ├─POST──►│                │               │
  │        ├─OrderCreated──►│               │
  │        │◄─InventoryReserved──────────────┤   stock is now HELD
  │        │                │               ├─card DECLINED
  │        │◄─PaymentFailed──────────────────┤
  │        │  state=COMPENSATING  ◄── NOT cancelled yet
  │        ├─ReleaseInventory (COMMAND) ────►│
  │        │                ├─release hold   │
  │        │◄─InventoryReleased (EVENT) ─────┤
  │        │  state=CANCELLED  ◄── only now
```

**The order does not go straight to `CANCELLED`.** It sits in `COMPENSATING` until inventory
confirms the release. Skipping that intermediate state is the classic saga bug: the order looks
finished while stock stays reserved forever, and the inventory slowly leaks away.

### Command vs event

`ReleaseInventory` (command) and `InventoryReleased` (event) are **different types on purpose**.
An earlier iteration used one type for both directions, and the ambiguity was real: the orchestrator
could not tell "I have asked for a release" from "the release is done", so it advanced to
`CANCELLED` while stock was still held, and the request/reply could echo each other.

> A **command** is addressed to someone and may be refused.
> An **event** is a statement of fact that already happened.

### Why inventory is reserved *before* payment

| Step | Likelihood of failure | Cost of undoing |
|---|---|---|
| Reserve inventory | High — stock runs out constantly | Trivial: move units back. Invisible to the customer. Cannot fail. |
| Capture payment | Lower | Expensive: a refund is a new forward transaction, takes days to settle, is customer-visible, and can itself fail. |

**Rule: order saga steps so the most-likely-to-fail and cheapest-to-undo step runs first.**
The reverse ordering would refund a card every time a warehouse was short.

## 4. Orchestration vs choreography

| | Choreography | **Orchestration (chosen)** |
|---|---|---|
| Control flow | Emergent — exists only as "who subscribes to what" | Explicit, in one class and one state column |
| Readability | Must trace subscriptions across repos to see the flow | Read `OrderSagaOrchestrator` top to bottom |
| Compensation ordering | Implicit, easy to get wrong | Explicit and testable |
| Coupling | Lower | Orchestrator knows the steps |
| Debugging a stuck saga | "Which service dropped the ball?" | `SELECT status FROM orders WHERE id = ?` |

Choreography is the better default for simple notification fan-outs. **Once a flow has
compensations, orchestration wins**: the ability to answer "where is this order stuck and what does
it still owe?" from a single row is worth the coupling.

## 5. The outbox in detail

### Write side

```java
@Transactional                                    // ONE transaction
public Order startSaga(...) {
    var order = orders.save(Order.create(...));   // business row
    outbox.write(AGGREGATE_TYPE, topic, event);   // event row
    return order;                                 // commit → both or neither
}
```

`OutboxWriter` is annotated `@Transactional(propagation = MANDATORY)`. Calling it without an active
transaction throws immediately rather than writing a row that could commit independently. The
pattern's guarantee is only real if the two writes share a transaction, so the code refuses to be
used incorrectly.

### Relay side

```sql
SELECT * FROM outbox
 WHERE status = 'PENDING'
 ORDER BY created_at
 LIMIT 100
   FOR UPDATE SKIP LOCKED;
```

**`SKIP LOCKED` is what makes the relay horizontally scalable.** Without it a second poller *blocks*
on the rows the first has locked, so adding pollers adds zero throughput — they simply queue behind
each other. With it, the second poller steps over locked rows and immediately picks up different
work. That one clause is the difference between a competing-consumers queue and a serialised one.

The partial index makes the poller's query cheap regardless of table size:

```sql
CREATE INDEX idx_outbox_pending ON outbox (created_at) WHERE status = 'PENDING';
```

It contains only unpublished rows, so it stays small and cache-resident even with millions of
`PUBLISHED` rows awaiting cleanup.

### Polling vs CDC

This uses polling. Debezium-style change data capture reading the Postgres WAL would give lower
latency and no polling load, at the cost of operating Kafka Connect, managing replication slots, and
a much harder failure story. **Polling every 200ms is the right trade at small-to-medium scale**;
CDC becomes worth it when relay latency must be single-digit milliseconds or the outbox write rate
saturates the poller.

## 6. Idempotency

Delivery is at-least-once, so processing must be effectively-once. The mechanism:

```sql
INSERT INTO processed_message (consumer_group, event_id, processed_at)
VALUES (?, ?, ?)
ON CONFLICT (consumer_group, event_id) DO NOTHING;   -- returns rows affected
```

executed as the **first statement** of the same transaction as the business side effect.

Two bugs this design avoids, both of which were caught by tests during development:

1. **Check-then-act race.** `if (exists) return; doWork(); markDone();` — two threads can both pass
   the check before either marks. Under a consumer group rebalance this happens routinely. Here the
   database's primary key arbitrates the race, not application logic.

2. **`save()` does not insert.** `ProcessedMessage` has an assigned composite id, so Spring Data's
   `isNew()` sees a non-null id and routes to `EntityManager.merge()` — a SELECT followed by an
   UPDATE, which never violates the primary key. Every duplicate was silently accepted and the
   deduplication did nothing at all, while the code read as though it worked.

The key is `(consumerGroup, eventId)`, not `eventId` alone: inventory and payment both legitimately
consume the same `OrderCreated`, and keying on the event alone would let whichever consumed first
suppress the other entirely.

### Defence in depth

Application-level dedup can be bypassed by a bug, a manual replay, or a consumer group reset. So the
irreversible operations also carry database constraints:

```sql
CONSTRAINT uq_payment_order   UNIQUE (order_id)   -- cannot charge a customer twice
CONSTRAINT uq_reservation_order UNIQUE (order_id) -- cannot double-hold stock
CONSTRAINT chk_stock_non_negative CHECK (available >= 0 AND reserved >= 0)
```

## 7. Failure handling and the DLQ

```
record → consumer throws
              │
              ▼
   ExponentialBackOff  500ms → 1s → 2s → 4s → 8s → 10s (capped)
   bounded by max-elapsed-time = 60s
              │
    still failing? ──► publish to <topic>.DLT, commit offset, MOVE ON
```

**Why a dead letter topic rather than retrying forever.** Kafka partitions are strictly ordered, so
a record that can never succeed blocks *every subsequent record on that partition*. One malformed
message becomes a full partition outage. This is head-of-line blocking, and it is not theoretical —
during development, an out-of-stock order stalled the entire pipeline for the full 60-second retry
budget, which turned a 17-second test suite into an 83-second one. Parking the record keeps the
partition moving while preserving the message for inspection and replay.

Deserialisation failures are registered as **non-retryable**: they can never succeed on retry, so
retrying only burns the backoff budget before reaching the DLT they were always destined for.

A DLQ nobody can inspect or replay is just a slower way of dropping messages, so
`/admin/outbox/{stats,failed,replay}` exists. Replay is safe to run repeatedly because the event id
is preserved and consumers deduplicate on it.

## 8. Transaction pitfalls this codebase demonstrates

These are the two Spring transaction traps that produce code which *looks* correct and silently is
not. Both were hit and fixed here, and both have regression tests.

### Self-invocation bypasses the proxy

```java
@Scheduled(fixedDelay = 200)
public void publishPending() {
    drainOnce();                    // ← calls the RAW method
}

@Transactional(REQUIRES_NEW)
public int drainOnce() { ... }      // ← annotation has NO effect here
```

`@Transactional` is implemented with a proxy, and a call through `this` never touches it. The drain
ran with no transaction, the pessimistic lock threw `TransactionRequiredException`, the scheduler
logged it, and nothing was ever published. **Fix:** the timer lives in a separate bean
(`OutboxDrainScheduler`) so the call must cross the proxy boundary.

### An inner exception poisons the outer transaction

```java
@Transactional void onEvent() {           // outer transaction
    try {
        inventory.reserve(...);           // @Transactional REQUIRED → joins the SAME transaction
    } catch (InsufficientStockException e) {
        recordFailure(...);               // we "recover"...
    }
}                                          // commit → UnexpectedRollbackException
```

Spring marks the shared transaction **rollback-only** the instant a `@Transactional` method exits
with a runtime exception. Catching it afterwards does not clear the flag. The recovery code cannot
work, and the resulting failure triggers the retry machinery and the head-of-line stall described
above.

**Fix:** out-of-stock is a business outcome, not a fault, so `reserve()` returns a
`ReservationOutcome` instead of throwing — and it validates every line *before* mutating any of
them, so a rejection never leaves partial state that would need a rollback at all.

## 9. Ordering guarantees

| Guarantee | Mechanism |
|---|---|
| Per-order event ordering | `aggregateId` is the Kafka message key → all events for one order hash to one partition, and partitions are strictly ordered |
| Publication order | Relay reads `ORDER BY created_at` |
| No duplicates from producer retries | `enable.idempotence=true` — broker dedups by (producer id, sequence) |
| No loss on leader failover | `acks=all` — every in-sync replica must acknowledge before the row is marked `PUBLISHED` |
| Ordering preserved with retries | `max.in.flight.requests.per.connection=5`, the maximum Kafka guarantees ordering for with idempotence on |

There is **no global ordering across orders**, by design. Global ordering would require a single
partition and cap throughput at one consumer.

## 10. Known limitations

Stated plainly rather than hidden:

- **`PaymentEventListener` caches order context in a `ConcurrentHashMap`.** It survives redelivery
  but not a restart. Production would use a small table or a Kafka Streams state store. The failure
  is loud (an exception, then the DLT) rather than a silently skipped payment.
- **No saga timeout.** If a service is down for longer than the retry budget, an order can sit in
  `INVENTORY_RESERVED` indefinitely. A reconciliation job over `idx_orders_in_flight` (the partial
  index exists for exactly this) would sweep stale sagas into compensation.
- **Polling relay, not CDC.** See §5.
- **No schema registry.** Jackson polymorphic typing with `FAIL_ON_UNKNOWN_PROPERTIES` disabled
  gives forward compatibility for additive changes; Avro/Protobuf with a registry would enforce it.

## 11. Key decisions summary

| Decision | Alternative rejected | Reasoning |
|---|---|---|
| Transactional outbox | 2PC / XA across Postgres+Kafka | No coordinator, no XA latency, no single point of failure |
| Polling relay | Debezium CDC | Vastly simpler ops; 200ms latency is acceptable here |
| `SKIP LOCKED` | plain `FOR UPDATE` | Pollers scale horizontally instead of queueing behind each other |
| Partial index on PENDING | full index | Index size tracks unpublished rows, not table size |
| `INSERT ... ON CONFLICT` | `exists()` check, or catch `DataIntegrityViolationException` | Race-free, and does not mark the transaction rollback-only |
| `(group, eventId)` dedup key | `eventId` alone | Multiple services legitimately consume the same event |
| Orchestration | choreography | Compensation ordering is explicit; a stuck saga is one SQL query away |
| Separate command type | reuse `InventoryReleased` | Request and confirmation must not be conflated |
| Return value for out-of-stock | throw an exception | Avoids poisoning the caller's transaction |
| Sealed `DomainEvent` | open interface / class-name typing | Exhaustive `switch` at every consumer; no class names on the wire |
| Database per service | shared database | Preserves the boundary the architecture depends on |
| `BigDecimal` for money | `double` | Binary floating point cannot represent 0.10 |
