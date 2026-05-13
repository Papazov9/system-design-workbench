# 00 — Foundations

These patterns appear in **every** system in this course. Master them once.

---

## 1. Idempotency

> "If the client retries the same logical request, the server's state and the
> response must be identical to the first call."

### Why it matters in production
- Mobile clients retry on network blips.
- Kafka can re-deliver after a consumer crash before commit.
- PSPs (Stripe, Adyen, Worldpay) retry webhooks aggressively.
- Load balancers can replay requests if a backend times out.

### How to implement (Java/Spring + Postgres)

1. Client sends `Idempotency-Key: <uuid>` header (per logical request).
2. Server table:

```sql
CREATE TABLE idempotency_record (
  key            VARCHAR(64) PRIMARY KEY,
  request_hash   VARCHAR(64) NOT NULL,        -- sha256 of canonicalised body
  response_body  JSONB,
  response_code  INT,
  status         VARCHAR(16) NOT NULL,        -- IN_PROGRESS | COMPLETED
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at   TIMESTAMPTZ
);
CREATE INDEX idx_idem_created ON idempotency_record(created_at);
```

3. Filter / interceptor logic:

```java
@Transactional
public ResponseEntity<?> handle(String key, String bodyHash, Supplier<Result> work) {
    var existing = idemRepo.findById(key).orElse(null);
    if (existing != null) {
        if (!existing.getRequestHash().equals(bodyHash)) {
            // Same key, different body = client bug. 422.
            return ResponseEntity.unprocessableEntity().body("idempotency conflict");
        }
        if (existing.getStatus() == COMPLETED) {
            return ResponseEntity.status(existing.getResponseCode())
                                 .body(existing.getResponseBody());
        }
        // IN_PROGRESS — return 409 so client retries with backoff.
        return ResponseEntity.status(409).body("in_progress");
    }
    idemRepo.insertInProgress(key, bodyHash);   // unique constraint races handled
    Result r = work.get();
    idemRepo.markCompleted(key, r.code(), r.body());
    return ResponseEntity.status(r.code()).body(r.body());
}
```

### Common mistakes
- Storing only the key, not the hash → silent overwrite if client reuses key.
- Holding the row lock across the whole transaction including external HTTP →
  pool exhaustion under retry storms.
- Forgetting to clean up old rows → table grows unbounded. TTL via partition or
  scheduled `DELETE WHERE created_at < now() - interval '7 days'`.

---

## 2. Transactional Outbox

> "Atomically write business state and the event-to-be-published in the same DB
> transaction. A separate publisher reads the outbox and pushes to Kafka."

### Why
The classic bug: you commit a row in Postgres, then your service crashes
**before** the Kafka publish call runs. Downstream never hears about it.
"Just publish first" has the inverse bug.

Outbox makes the write atomic. Publishing is then at-least-once, deduped
downstream by event ID.

### Schema

```sql
CREATE TABLE outbox_event (
  id            BIGSERIAL PRIMARY KEY,
  aggregate_type VARCHAR(64) NOT NULL,
  aggregate_id   VARCHAR(64) NOT NULL,
  event_type     VARCHAR(64) NOT NULL,
  payload        JSONB NOT NULL,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at   TIMESTAMPTZ
);
CREATE INDEX idx_outbox_unpublished ON outbox_event(id) WHERE published_at IS NULL;
```

Partial index on `WHERE published_at IS NULL` keeps the publisher's poll cheap
even when the table has millions of rows.

### Publisher

```java
@Scheduled(fixedDelay = 200)
@Transactional
public void publishBatch() {
    List<OutboxEvent> batch = outboxRepo.lockNextBatch(100);   // SELECT ... FOR UPDATE SKIP LOCKED
    for (OutboxEvent e : batch) {
        kafkaTemplate.send(topicFor(e.getEventType()), e.getAggregateId(), e.getPayload())
                     .get(2, TimeUnit.SECONDS);   // sync ack
        e.setPublishedAt(Instant.now());
    }
}
```

`FOR UPDATE SKIP LOCKED` lets you scale horizontally — multiple publisher
instances won't fight over the same rows.

### Alternative: Debezium CDC
For higher throughput, run Debezium against the WAL and skip the polling
publisher. Mention this in interviews as the "production-grade" version.

---

## 3. Sagas (long-running, multi-service workflows)

> "When you can't hold a single DB transaction across services, model the
> workflow as a sequence of local transactions, each with a compensating action."

### Two flavours

| Flavour | Coordination | Use when |
|---------|--------------|---------|
| **Choreography** | Each service reacts to events, no central brain | ≤ 3 steps, simple flow |
| **Orchestration** | Central state machine drives steps | ≥ 4 steps, complex compensations, need observability |

### Orchestration in Java
- Persist the saga state as a row (`saga_id`, `state`, `last_event_at`).
- A scheduled job advances stuck sagas (timeout compensation).
- Each step is idempotent (see pattern 1).
- Use **Temporal** or **Camunda** if you want this off-the-shelf — name them in
  interviews to show awareness.

---

## 4. Consistency: where strong, where eventual

| State | Required guarantee | Why |
|-------|-------------------|-----|
| Wallet balance | Strong, ACID | Money. Period. |
| Bet acceptance ↔ stake debit | Strong, same DB transaction | Otherwise free bets. |
| Bet placed → analytics | Eventual | OK if dashboard lags 5 s. |
| Settlement → payout credit | Strong inside settlement; eventual to mobile push | Push is fire-and-forget. |
| Inventory reserved → display "in stock" | Eventual (read replica lag tolerated) | Reservation truth lives in primary. |

**Senior-level point to make in interviews:** strong consistency is *expensive*
(it serialises load, hurts availability under partitions per CAP). Use it only
where money or safety demands it.

---

## 5. Avoiding double-processing

Three layers, in order of preference:

1. **Idempotency key on inbound** (pattern 1) — preferred entry point.
2. **Unique constraint on the natural key** in the DB — last line of defence.
   E.g. `UNIQUE(payment_id, capture_seq)`. Insert, catch duplicate-key, return 200.
3. **Consumer-side dedupe table** — for events without natural keys, store the
   event ID as PK in a `processed_events` table.

Never rely on "Kafka exactly-once semantics" as your only defence. EOS is
within Kafka's brokers; your consumer's side effects (DB writes, HTTP calls)
aren't covered.

---

## 6. Retry strategy

### Categorise the failure first
| Failure | Retry? | Strategy |
|---------|-------|----------|
| Network timeout | Yes | Exponential backoff + jitter |
| 5xx from downstream | Yes | Backoff |
| 4xx (validation) | No | Dead-letter, alert |
| Duplicate key | No | Treat as success (idempotent) |
| `OptimisticLockException` | Yes | Immediate retry up to 3x |

### Spring Retry skeleton

```java
@Retryable(
    retryFor = { TransientException.class },
    maxAttempts = 4,
    backoff = @Backoff(delay = 100, multiplier = 2.0, maxDelay = 2000, random = true)
)
public PspResponse charge(ChargeRequest req) { ... }

@Recover
public PspResponse onExhausted(TransientException e, ChargeRequest req) {
    outbox.publish("charge.failed", req.toEvent(e));
    throw new ChargeUnavailableException(e);
}
```

### Kafka retry topology
```
main-topic → consumer (fail) → retry-topic-5s → retry-topic-30s → retry-topic-5m → DLQ
```
Spring Kafka's `RetryTopicConfiguration` does this declaratively. Always cap
retries; DLQ requires a human-monitored runbook.

---

## 7. Race conditions in the DB

Three weapons:

### a) Pessimistic row lock
```sql
SELECT * FROM wallet WHERE user_id = ? FOR UPDATE
```
JPA: `@Lock(LockModeType.PESSIMISTIC_WRITE)`. Holds the row until commit.
Use for hot rows (wallet balance) where conflict is frequent. Watch for deadlocks
— always lock in a deterministic order.

### b) Optimistic locking
```java
@Version private Long version;
```
Throws `OptimisticLockException` on conflict. Cheap, but conflicts cost a retry.
Use where conflict is rare.

### c) Conditional update (compare-and-set)
```sql
UPDATE wallet SET balance = balance - 10, version = version + 1
WHERE user_id = ? AND balance >= 10 AND version = ?
```
Returns 0 rows if the condition fails. Single round-trip, no separate read.
Excellent for "debit if sufficient" patterns.

---

## 8. Cache invalidation

If you remember one thing: **the cache lies**. Plan for it.

| Strategy | When |
|----------|------|
| TTL only | Tolerate staleness, simplest |
| Write-through | Strongly consistent reads, slower writes |
| Write-behind | Fast writes, risk of loss on crash |
| Invalidate on write | Most common: write to DB, evict cache key |
| Versioned key | `wallet:v17:{userId}` — bumping the version invalidates atomically |

Beware **cache stampede**: when a hot key expires, 1000 requests hit the DB.
Mitigations: request coalescing (`Caffeine.refreshAfterWrite`), early refresh,
or distributed lock around the recompute.

---

## 9. Observability — the senior must-haves

- **Structured logs** (JSON) with `traceId`, `userId`, `requestId`, never PII.
- **Metrics**: RED (Rate, Errors, Duration) per endpoint, USE (Utilisation,
  Saturation, Errors) per resource. Use Micrometer → Prometheus.
- **Tracing**: OpenTelemetry with B3/W3C propagation across HTTP and Kafka
  headers. Without distributed tracing you can't debug saga failures.
- **Audit log** ≠ application log. Audit log is *business* events
  (bet placed, payment captured, work order signed off), append-only, retained
  per regulator policy (often 7 years for finance, 10+ for aviation).

---

## 10. Security baseline (assume in every design)

- mTLS between services in the cluster.
- OAuth2 / OIDC at the edge; short-lived JWTs (5–15 min) signed by an IdP.
- Service-to-service tokens minted by the IdP, scoped per service.
- Secrets in Vault / AWS Secrets Manager — never env files in git.
- DB encryption at rest (TDE), TLS in transit.
- PII tokenisation: store a token, not the PAN, NI number, passport.
- Rate limiting at the gateway and per-user.

---

## 11. Interview framework — how to drive a 45-minute system design

| Min  | Phase | What to do |
|------|-------|------------|
| 0–3  | Clarify | Restate the problem. Ask scale, regulation, latency targets. |
| 3–6  | Functional & non-functional reqs | Whiteboard a list. Get nods. |
| 6–10 | API & data model | Start here, not boxes. Tables and endpoints anchor everything. |
| 10–25| Architecture | Draw services, broker, DB, cache. Justify each box. |
| 25–35| Deep dive on the hardest part | Concurrency, consistency, failure modes. |
| 35–42| Failure scenarios | Walk through 3–4 incidents and how the design survives. |
| 42–45| Tradeoffs & extensions | What you'd do at 100x scale, what you sacrificed. |

### Phrases that signal seniority
- "Let me list the failure modes I'm protecting against, then justify each component."
- "Strong consistency only here; everything downstream is eventual."
- "We get effectively-once delivery via idempotency keys; Kafka is at-least-once."
- "I'd run this with Postgres until ~50k TPS, then partition by user_id."
- "I'd add Debezium CDC instead of the polling outbox once we hit ~1k events/s."

### Phrases that lose you the room
- "We'll just use Kubernetes / GraphQL / event sourcing."
- "It's basically the same as <famous system> but smaller."
- "We'll add caching" (without saying *what* you cache and *how* you invalidate).
- "Microservices" without a justified service boundary.
- "Exactly-once" — there's no such thing in distributed systems end-to-end.
