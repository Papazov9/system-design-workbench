# 04 — Paysafe: Payment Authorization + Capture

## 1. Business explanation

Card payments work in **two stages**:
- **Authorize**: ask the card issuer "is this card valid and does it have $50?" — funds are held but not moved.
- **Capture**: "now actually take the $50" — funds settle.

A merchant might authorize at order placement and capture at shipment (1–7 days later). Or authorize and capture immediately (a "sale"). Or partially capture (you ordered 3 items, only 2 ship — capture 2/3).

This is the heart of any card-not-present (CNP) processor. Adyen, Stripe, Worldpay, Paysafe — same mechanics.

### Why it matters
- **Money flows depend on this being right.** Wrong capture = chargeback + fees + reputational hit.
- **Acquirer/issuer SLAs are strict.** Auth must complete within ~3s or the card scheme times out.
- **Idempotency is non-negotiable.** PSPs retry webhooks aggressively; merchants retry on network blips.
- **PCI-DSS scope** drives everything — no card data in non-scope systems, no card data in logs, ever.

### What goes wrong in production
- **Double charges**: merchant retries; system charges twice; customer files dispute.
- **Auth held but never captured/voided**: bank holds funds 7–30 days, customer angry.
- **Capture > auth amount**: regulatory violation.
- **Network timeout to acquirer**: did the auth land or not?
- **Fraud spike**: 10k attempted card-testings in 60 s.
- **3DS challenge interrupts flow**: customer abandons; what state is the auth in?

---

## 2. Functional requirements

**Merchant (API caller) actions**
- Authorize a payment (`POST /payments`).
- Capture (full or partial) (`POST /payments/{id}/captures`).
- Void an authorization (`POST /payments/{id}/void`).
- Refund a captured payment (`POST /payments/{id}/refunds`).
- Query payment state.

**Customer-facing (via merchant)**
- 3DS challenge flow (we host or redirect to issuer ACS).
- Apple Pay / Google Pay tokens.

**Operator actions**
- Manual void / refund.
- Force-fail a stuck payment.
- Set risk rules / merchant limits.

**External integrations**
- Acquirer (e.g. Worldpay, Elavon) over ISO 8583 or REST.
- Card scheme tokenisation (Network Tokens via Visa/MC).
- 3DS server (EMVCo).
- Internal Risk/Fraud service (system 06).
- Internal Wallet (system 05).
- Webhook delivery to merchants.

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Throughput** | 5k auths/sec sustained, 30k/sec peak (Black Friday) |
| **Latency** | p99 auth < 1.5 s end-to-end (incl. acquirer); internal overhead < 100 ms |
| **Availability** | 99.99%; degraded mode if acquirer down |
| **Consistency** | Strong: payment state machine, capture ≤ auth amount |
| **Durability** | Zero loss; reconciliation against acquirer daily |
| **Security** | PCI-DSS Level 1, mTLS, HSM for key material, tokenisation everywhere |
| **Compliance** | PSD2/SCA in EU, AML, sanctions screening, 7+ year audit retention |

---

## 4. High-level architecture

- **API Gateway** (auth, rate limit, mTLS termination, JWT/HMAC merchant auth).
- **Payment Orchestrator** — Spring Boot, drives the state machine.
- **Tokenisation Service** — receives raw PAN over PCI-scoped channel, returns token. Stored in HSM-backed vault.
- **Acquirer Adapter** — protocol translation (REST or ISO 8583), per acquirer.
- **3DS Service** — challenge orchestration.
- **Risk/Fraud Service** — sync pre-auth check (system 06).
- **Postgres** — `payment`, `payment_event`, `capture`, `refund`, `idempotency`, `outbox`, sharded by `merchant_id`.
- **Kafka** — `payments.authorized.v1`, `payments.captured.v1`, `payments.failed.v1`, `payments.refunded.v1`, `webhook.outbound.v1`.
- **Webhook Dispatcher** — durable retries to merchant endpoints.
- **Reconciliation Worker** — daily acquirer settlement file vs internal ledger.
- **Audit & Observability** — Splunk/ELK, Prometheus, OTel, immutable S3 archive for PCI/AML.

---

## 5. ASCII architecture diagram

```
   Merchant ──┐
              │ HTTPS + mTLS
              ▼
       ┌─────────────────────┐
       │   API Gateway       │
       │ (auth, rate-limit)  │
       └─────┬───────────────┘
             ▼
       ┌────────────────────────────┐
       │  Payment Orchestrator      │
       │  state machine, idempotency│
       └─┬────────┬────────┬────────┘
         │        │        │
         │        │        ▼
         │        │   ┌────────────┐
         │        │   │ Risk Svc   │ (sync, low latency)
         │        │   └────────────┘
         │        ▼
         │   ┌────────────┐ ┌────────────┐
         │   │ 3DS Svc    │ │Tokenisation│ ← raw PAN (PCI scope)
         │   └────────────┘ └─────┬──────┘
         │                        ▼
         │                  ┌────────────┐
         │                  │ HSM Vault  │
         │                  └────────────┘
         ▼
   ┌──────────────┐    ┌──────────────────┐
   │ Postgres     │    │ Acquirer Adapter │
   │ payment,     │    │ (per acquirer)   │
   │ capture,     │    └──────┬───────────┘
   │ outbox, idem │           │ ISO8583 / REST
   └──────┬───────┘           ▼
          │              ┌────────────┐
          ▼              │ Acquirer   │
   ┌──────────────┐      │ (Worldpay) │
   │Outbox Pub.   │      └────────────┘
   └──────┬───────┘
          ▼
   ┌──────────────────────────────────────────────┐
   │                   KAFKA                      │
   │ payments.authorized/captured/refunded/failed │
   │ webhook.outbound                             │
   └─────┬───────────────────────┬────────────────┘
         ▼                       ▼
  ┌─────────────────┐    ┌────────────────────┐
  │ Webhook         │    │ Reconciliation     │
  │ Dispatcher      │    │ Worker (daily file │
  │ (retry/backoff) │    │  vs internal data) │
  └─────────────────┘    └────────────────────┘
```

---

## 6. Component-by-component

### API Gateway
mTLS to merchants. HMAC signature on requests (`X-Paysafe-Signature`). Rate
limit per merchant. Drops requests with >2.5 s gateway timeout.

### Payment Orchestrator
Stateless, scaled horizontally. Owns the **state machine**:
`CREATED → AUTH_PENDING → AUTHORIZED → CAPTURE_PENDING → CAPTURED → REFUND_PENDING → REFUNDED`
or any of: `AUTH_FAILED`, `VOIDED`, `EXPIRED`. Transitions are persisted to
`payment_event` (event-sourced log alongside the projection).

### Tokenisation Service
**The only system in PCI scope** for raw PAN. Receives PAN over a separate
channel (often hosted fields or SDK), returns an opaque token. PAN encrypted
at rest in HSM (AWS KMS / Thales). All other services use the token.

### Acquirer Adapter
Protocol-specific. Implements `AcquirerClient` interface — multiple
implementations (Worldpay, Elavon). Connection pooling, circuit breaker,
timeout, retry-with-care (auth retries can double-charge — only retry on
network errors before send confirmation).

### Postgres
Sharded by `merchant_id`. The payment lifecycle stays on one shard.

### Kafka
Per-event-type topics, keyed by `paymentId` for ordering. Webhook outbox is a
separate topic so dispatcher can scale independently.

### Webhook Dispatcher
Consumes `webhook.outbound.v1`, signs with merchant's webhook secret, POSTs
with timeout. Failures → exponential backoff retry table; gives up after
24 h, alerts merchant.

### Reconciliation Worker
Pulls daily settlement file (SFTP) from acquirer. For each line: find
internal payment by `acquirer_ref`. Flag mismatches in amount/state.

### Audit
`audit.payment.v1` topic mirrored to S3 with Object Lock. PCI/PSD2 retention.

---

## 7. Data model

```sql
CREATE TABLE payment (
    id                UUID PRIMARY KEY,
    merchant_id       BIGINT NOT NULL,
    amount_minor      BIGINT NOT NULL,            -- store in minor units (cents) — never floats
    currency          CHAR(3) NOT NULL,
    captured_minor    BIGINT NOT NULL DEFAULT 0,
    refunded_minor    BIGINT NOT NULL DEFAULT 0,
    state             VARCHAR(32) NOT NULL,
    payment_token     VARCHAR(128) NOT NULL,      -- tokenised PAN
    acquirer          VARCHAR(32) NOT NULL,
    acquirer_ref      VARCHAR(64),                -- the acquirer's auth code
    risk_score        INT,
    three_ds_status   VARCHAR(16),
    idempotency_key   VARCHAR(64) NOT NULL,
    version           INT NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (merchant_id, idempotency_key),
    CHECK (captured_minor >= 0 AND captured_minor <= amount_minor),
    CHECK (refunded_minor >= 0 AND refunded_minor <= captured_minor),
    CHECK (amount_minor > 0)
);
CREATE INDEX idx_pay_merchant_state ON payment(merchant_id, state);
CREATE INDEX idx_pay_acquirer_ref   ON payment(acquirer, acquirer_ref);

-- Append-only state-transition log
CREATE TABLE payment_event (
    id          BIGSERIAL PRIMARY KEY,
    payment_id  UUID NOT NULL REFERENCES payment(id),
    seq         INT NOT NULL,                     -- per-payment sequence
    event_type  VARCHAR(32) NOT NULL,
    payload     JSONB NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (payment_id, seq)
);

CREATE TABLE capture (
    id              UUID PRIMARY KEY,
    payment_id      UUID NOT NULL REFERENCES payment(id),
    amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
    state           VARCHAR(32) NOT NULL,
    acquirer_ref    VARCHAR(64),
    idempotency_key VARCHAR(64) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (payment_id, idempotency_key)
);

CREATE TABLE refund (
    id              UUID PRIMARY KEY,
    payment_id      UUID NOT NULL REFERENCES payment(id),
    amount_minor    BIGINT NOT NULL CHECK (amount_minor > 0),
    state           VARCHAR(32) NOT NULL,
    acquirer_ref    VARCHAR(64),
    idempotency_key VARCHAR(64) NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (payment_id, idempotency_key)
);

-- foundations §1 and §2
CREATE TABLE idempotency_record (...);
CREATE TABLE outbox_event (...);

-- Webhook delivery state
CREATE TABLE webhook_delivery (
    id            BIGSERIAL PRIMARY KEY,
    merchant_id   BIGINT NOT NULL,
    event_id      UUID NOT NULL UNIQUE,
    url           VARCHAR(500) NOT NULL,
    payload       JSONB NOT NULL,
    state         VARCHAR(16) NOT NULL,           -- PENDING/DELIVERED/FAILED/GIVEN_UP
    attempts      INT NOT NULL DEFAULT 0,
    next_attempt  TIMESTAMPTZ,
    last_error    TEXT
);
CREATE INDEX idx_webhook_due ON webhook_delivery(next_attempt) WHERE state='PENDING';
```

### Why minor units (BigInt cents)?
Floating-point money is the #1 financial bug source. Always integer minor units.
Display formatting at the edge.

### Transaction boundaries
- **Authorize**: tx contains INSERT `payment` (state AUTH_PENDING), INSERT `payment_event`, INSERT outbox `AUTH_REQUESTED`. Acquirer call is **outside** the tx (it's network I/O — never hold a DB tx open across a remote HTTP). On response, second tx updates `payment.state` and inserts the result event.
- **Capture**: similar two-phase; insert `capture` row, transition state, outbox.
- The state machine refuses transitions that would violate invariants (e.g., capture from `AUTH_FAILED`).

---

## 8. API design

### Authorize

```
POST /v1/payments
Headers:
  Authorization: Basic <merchantId:apiKey>
  Idempotency-Key: ord-2025-05-13-00041
Body:
{
  "amount":   { "value": 5000, "currency": "EUR" },   // 50.00 EUR
  "paymentToken": "tok_abcd...",                      // from tokenisation
  "captureMode": "MANUAL",                            // MANUAL | AUTO
  "threeDS":  { "version": "2.2.0", "browserData": {...} },
  "metadata": { "orderId": "ord-2025-00041" }
}
```

Response (synchronous-ish; 3DS may interrupt):
```
201 Created
{
  "id": "pay_77ab...",
  "state": "AUTHORIZED",
  "amount": { "value": 5000, "currency": "EUR" },
  "captured": 0,
  "acquirerRef": "AUTH_8821",
  "threeDS": { "status": "AUTHENTICATED" }
}
```

Or, if 3DS challenge required:
```
202 Accepted
{
  "id": "pay_77ab...",
  "state": "AUTH_PENDING_3DS",
  "threeDS": { "status": "CHALLENGE_REQUIRED", "redirect": "https://acs.bank.com/..." }
}
```

### Capture (partial)
```
POST /v1/payments/{id}/captures
Headers: Idempotency-Key: cap-1
Body: { "amount": { "value": 2500, "currency": "EUR" } }
```
→ `200 { "id":"cap_x", "state":"CAPTURED" }`

### Void
```
POST /v1/payments/{id}/void
Headers: Idempotency-Key: void-1
```
→ `200 { "state":"VOIDED" }`

### Refund
```
POST /v1/payments/{id}/refunds
Headers: Idempotency-Key: ref-1
Body: { "amount": { "value": 2500, "currency": "EUR" }, "reason": "RETURN" }
```

### Errors

| HTTP | code | when |
|------|------|------|
| 400  | `validation_error` | bad input |
| 401  | `auth_failed` | bad merchant credentials |
| 402  | `card_declined` | issuer declined |
| 403  | `risk_blocked` | fraud rule blocked |
| 409  | `state_conflict` | capture from VOIDED |
| 409  | `amount_exceeds_authorized` |  |
| 422  | `idempotency_conflict` |  |
| 429  | `rate_limited` |  |
| 502  | `acquirer_error` | upstream returned junk |
| 504  | `acquirer_timeout` | unknown if charged → see §11 |

---

## 9. Event design

| Topic | Key | Schema |
|-------|-----|--------|
| `payments.created.v1` | `paymentId` | `{paymentId, merchantId, amount, currency, ts}` |
| `payments.authorized.v1` | `paymentId` | `{paymentId, acquirerRef, riskScore, ts}` |
| `payments.auth_failed.v1` | `paymentId` | `{paymentId, code, reason, ts}` |
| `payments.captured.v1` | `paymentId` | `{paymentId, captureId, amount, ts}` |
| `payments.refunded.v1` | `paymentId` | `{paymentId, refundId, amount, ts}` |
| `payments.voided.v1` | `paymentId` | `{paymentId, ts}` |
| `webhook.outbound.v1` | `merchantId` | `{merchantId, eventType, deliveryId, payload}` |
| `audit.payment.v1` | `paymentId` | full state-transition trail |

### Partitioning
All payment-state topics keyed by `paymentId` for ordering. Webhook outbound
keyed by `merchantId` so we don't hammer one merchant from N partitions
simultaneously (back-pressure friendlier).

### Retry & DLQ
Spring Kafka tiered retry. Webhook delivery is a separate state machine in
`webhook_delivery` table — not a Kafka retry topic — because retries span
hours/days.

---

## 10. Consistency strategy

| Boundary | Guarantee |
|----------|-----------|
| `payment` state transition + `payment_event` + outbox | Strong (one tx) |
| Internal payment state ↔ acquirer state | **Eventual via reconciliation** — daily settlement file is the truth |
| Capture ≤ auth amount | DB-enforced CHECK constraint |
| Multiple captures sum ≤ auth amount | App-enforced + verified at insert (`SELECT FOR UPDATE` on payment row) |
| Webhook delivery | At-least-once, idempotent on merchant side (signed `eventId`) |

### Avoiding double-charge
Three layers, in order:
1. `Idempotency-Key` per request (foundations §1).
2. `UNIQUE(merchant_id, idempotency_key)` on `payment`, `UNIQUE(payment_id, idempotency_key)` on `capture`/`refund`.
3. Acquirer-side idempotency: pass our `paymentId` as the acquirer's reference. If we re-send the same `paymentId` to the acquirer after a network blip, most acquirers dedupe.

### The "did the auth land?" problem
We send to acquirer, get a network timeout. Two paths:
- **Reconciliation-first**: leave payment in `AUTH_PENDING`. Daily reconciliation reveals if it actually authorized; resolve then. Slow customer feedback but safe.
- **Inquiry call**: many acquirers expose a "lookup by reference" call. After a timeout, query the acquirer with our `paymentId` to find out the real state. **Preferred** for production-grade systems. Implement with backoff.

Never blindly retry the auth — risk of double-auth.

---

## 11. Failure scenarios

| Scenario | Design response |
|----------|-----------------|
| Merchant retries with same Idempotency-Key | Idempotency table returns cached response. No duplicate auth. |
| Acquirer timeout (we don't know if auth landed) | Payment stays `AUTH_PENDING`. Async inquiry job calls acquirer with our paymentId to determine real state. If still unknown after N attempts → manual review. |
| Acquirer reports auth, our DB write fails | We retry the DB write; payment ends in `AUTHORIZED`. If we crashed between acquirer call and DB write, an inquiry on restart resolves it (we'll see the acquirer's `acquirer_ref`). |
| Capture amount > auth | DB CHECK rejects; service returns 409. |
| Multiple parallel captures racing for the remaining auth amount | `SELECT … FOR UPDATE` on payment row; second capture sees insufficient and returns 409. |
| Webhook merchant returns 500 for hours | Webhook dispatcher retries with exponential backoff for 24 h, then `GIVEN_UP` and alerts merchant via support channel. |
| 3DS challenge abandoned by user | Payment stays `AUTH_PENDING_3DS` until `expiresAt`; reaper transitions to `EXPIRED`. |
| Risk service down | Circuit breaker opens; degraded mode either blocks all (safe) or allows low-risk merchants only (config-driven). |
| Service crash after acquirer success but before DB commit | Inquiry on next request with same idempotency key reveals state and corrects DB. |
| Daily reconciliation finds 1 payment marked CAPTURED in our DB but not in acquirer file | Critical alert; manual investigation. Likely we mis-recorded a network response. |
| Bad deploy: state machine bug allows VOID after CAPTURE | Canary catches it (post-deploy synthetic test exercises every transition); auto-rollback. |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.paysafe.payments
├── api
│   ├── PaymentController.java
│   ├── CaptureController.java
│   ├── RefundController.java
│   └── dto/...
├── domain
│   ├── Payment.java                    (entity)
│   ├── PaymentEvent.java
│   ├── PaymentState.java               (enum)
│   ├── Capture.java
│   └── Refund.java
├── service
│   ├── PaymentOrchestrator.java        (state machine + saga)
│   ├── AuthorizationService.java
│   ├── CaptureService.java
│   ├── RefundService.java
│   ├── ThreeDsService.java
│   ├── RiskClient.java
│   └── IdempotencyService.java
├── acquirer
│   ├── AcquirerClient.java             (interface)
│   ├── WorldpayAdapter.java
│   ├── ElavonAdapter.java
│   └── AcquirerSelector.java           (routing rules)
├── repository / infra ...
├── webhook
│   ├── WebhookDispatcher.java          (consumer)
│   └── WebhookRetryScheduler.java
├── recon
│   ├── ReconciliationWorker.java
│   └── SettlementFileParser.java
└── PaymentsApplication.java
```

### Tests
- State-machine property test: every state × every transition → assert legal/illegal correctly.
- Concurrent captures totalling >auth → exactly the right ones succeed.
- Network-failure tests with ToxiProxy simulating acquirer timeouts.
- Idempotency tests: 100 parallel duplicate auths → 1 acquirer call.
- Webhook retry tests: receiver returns 500 → backoff schedule respected.

---

## 13. Code skeletons

### Controller

```java
@RestController
@RequestMapping("/v1/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final IdempotencyService idem;
    private final AuthorizationService auth;

    @PostMapping
    public ResponseEntity<PaymentResponse> authorize(
            @RequestHeader("Idempotency-Key") String key,
            @AuthenticationPrincipal Merchant merchant,
            @Valid @RequestBody AuthorizeRequest req) {

        return idem.execute(key, req, merchant.id(), () -> auth.authorize(merchant, req));
    }
}
```

### Authorization service (the saga)

```java
@Service
@RequiredArgsConstructor
public class AuthorizationService {

    private final PaymentRepository payments;
    private final PaymentEventRepository events;
    private final OutboxRepository outbox;
    private final RiskClient risk;
    private final AcquirerSelector acquirers;
    private final ThreeDsService threeDs;
    private final Clock clock;

    public PaymentResponse authorize(Merchant merchant, AuthorizeRequest req) {
        // Phase 1: persist intent
        Payment p = createPending(merchant, req);

        // Phase 2: risk (sync, low-latency)
        RiskDecision rd = risk.evaluate(p, req);
        if (rd == RiskDecision.DENY) return finalizeFailed(p, "RISK_BLOCKED");

        // Phase 3: 3DS gate
        ThreeDsResult ds = threeDs.evaluate(p, req);
        if (ds.requiresChallenge()) return pendingThreeDs(p, ds);

        // Phase 4: acquirer call (NOT inside DB tx)
        AcquirerClient client = acquirers.routeFor(p);
        AcquirerAuthResult ar;
        try {
            ar = client.authorize(p);   // synchronous, with timeout 2.5s
        } catch (AcquirerTimeoutException ex) {
            // Don't blindly fail. Schedule inquiry. Return 202 to caller.
            scheduleInquiry(p);
            return responseAccepted(p);
        }

        // Phase 5: persist result
        return finalizeAuth(p, ar);
    }

    @Transactional
    Payment createPending(Merchant m, AuthorizeRequest req) {
        Payment p = Payment.builder()
                .id(UUID.randomUUID())
                .merchantId(m.id())
                .amountMinor(req.amount().minor())
                .currency(req.amount().currency())
                .state(PaymentState.AUTH_PENDING)
                .paymentToken(req.paymentToken())
                .acquirer(routingHint(req))
                .idempotencyKey(req.idempotencyKey())
                .createdAt(clock.instant())
                .build();
        payments.save(p);
        appendEvent(p, "AUTH_REQUESTED", req);
        outbox.append("PAYMENT", p.getId().toString(), "PAYMENT_CREATED", json(p));
        return p;
    }

    @Transactional
    PaymentResponse finalizeAuth(Payment p, AcquirerAuthResult ar) {
        Payment fresh = payments.findById(p.getId()).orElseThrow();
        if (fresh.getState() != PaymentState.AUTH_PENDING) {
            // Concurrent inquiry already advanced state — just return current
            return PaymentResponse.from(fresh);
        }
        if (ar.approved()) {
            fresh.setState(PaymentState.AUTHORIZED);
            fresh.setAcquirerRef(ar.authCode());
            appendEvent(fresh, "AUTHORIZED", ar);
            outbox.append("PAYMENT", fresh.getId().toString(), "AUTHORIZED", json(fresh));
        } else {
            fresh.setState(PaymentState.AUTH_FAILED);
            appendEvent(fresh, "AUTH_FAILED", ar);
            outbox.append("PAYMENT", fresh.getId().toString(), "AUTH_FAILED", json(fresh));
        }
        return PaymentResponse.from(fresh);
    }
}
```

### Capture service (concurrency-safe)

```java
@Service
@RequiredArgsConstructor
public class CaptureService {

    private final PaymentRepository payments;
    private final CaptureRepository captures;
    private final AcquirerSelector acquirers;
    private final OutboxRepository outbox;

    @Transactional
    public CaptureResponse capture(UUID paymentId, CaptureRequest req) {
        // Lock the parent payment row
        Payment p = payments.lockForUpdate(paymentId)
                .orElseThrow(PaymentNotFoundException::new);

        if (!EnumSet.of(PaymentState.AUTHORIZED, PaymentState.PARTIALLY_CAPTURED)
                    .contains(p.getState()))
            throw new StateConflictException(p.getState());

        long remaining = p.getAmountMinor() - p.getCapturedMinor();
        if (req.amount().minor() > remaining)
            throw new AmountExceedsAuthorizedException(remaining);

        // Idempotency on capture row
        Capture c;
        try {
            c = Capture.builder()
                    .id(UUID.randomUUID()).paymentId(paymentId)
                    .amountMinor(req.amount().minor())
                    .state(CaptureState.PENDING)
                    .idempotencyKey(req.idempotencyKey()).build();
            captures.save(c);
        } catch (DataIntegrityViolationException dup) {
            return CaptureResponse.from(captures.findByIdempotencyKey(paymentId, req.idempotencyKey()).orElseThrow());
        }

        // Acquirer call OUTSIDE this tx — so commit, then call
        // Pattern: persist with PENDING, commit, then drive acquirer in a follow-up.
        // Here we use TransactionalEventListener for that hand-off.
        return CaptureResponse.from(c);
    }
}

// Hand-off to acquirer happens AFTER commit
@Component
@RequiredArgsConstructor
class CapturePostCommitHandler {

    private final AcquirerSelector acquirers;
    private final CaptureRepository captures;
    private final PaymentRepository payments;

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onCaptureCreated(CaptureCreatedEvent e) {
        Capture c = captures.findById(e.captureId()).orElseThrow();
        Payment p = payments.findById(c.getPaymentId()).orElseThrow();
        var result = acquirers.routeFor(p).capture(p, c);
        applyResult(c, p, result);
    }

    @Transactional
    void applyResult(Capture c, Payment p, AcquirerCaptureResult r) {
        if (r.approved()) {
            p.setCapturedMinor(p.getCapturedMinor() + c.getAmountMinor());
            p.setState(p.getCapturedMinor() == p.getAmountMinor()
                    ? PaymentState.CAPTURED : PaymentState.PARTIALLY_CAPTURED);
            c.setState(CaptureState.CAPTURED);
            c.setAcquirerRef(r.acquirerRef());
        } else {
            c.setState(CaptureState.FAILED);
        }
        // outbox event...
    }
}
```

### Acquirer adapter with circuit breaker

```java
public interface AcquirerClient {
    AcquirerAuthResult authorize(Payment p);
    AcquirerCaptureResult capture(Payment p, Capture c);
    AcquirerVoidResult voidAuth(Payment p);
    AcquirerInquiryResult inquire(String acquirerPaymentRef);
}

@Component
@RequiredArgsConstructor
class WorldpayAdapter implements AcquirerClient {

    private final RestClient http;

    @CircuitBreaker(name = "worldpay")
    @TimeLimiter(name = "worldpay")          // ~2.5s
    @Retry(name = "worldpay-network-only")   // retries only on network errors, not on 4xx/5xx body
    public AcquirerAuthResult authorize(Payment p) {
        return http.post()
            .uri("/payments")
            .header("Idempotency-Key", p.getId().toString())   // acquirer-side dedupe
            .body(toWorldpayPayload(p))
            .retrieve()
            .body(AcquirerAuthResult.class);
    }
    // ...
}
```

### Acquirer inquiry job (after timeout)

```java
@Component
@RequiredArgsConstructor
public class AcquirerInquiryJob {

    private final PaymentRepository payments;
    private final AcquirerSelector acquirers;

    @Scheduled(fixedDelay = 5000)
    public void run() {
        var pending = payments.findStuck(Duration.ofSeconds(15), 200);
        for (Payment p : pending) inquireOne(p);
    }

    @Transactional
    void inquireOne(Payment p) {
        var inquiry = acquirers.routeFor(p).inquire(p.getId().toString());
        switch (inquiry.acquirerState()) {
            case AUTHORIZED -> finalizeAuthorized(p, inquiry);
            case DECLINED   -> finalizeFailed(p, inquiry);
            case NOT_FOUND  -> finalizeFailed(p, inquiry); // never landed
            case UNKNOWN    -> { /* leave; alert if too old */ }
        }
    }
}
```

### Webhook dispatcher

```java
@KafkaListener(topics = "webhook.outbound.v1")
public void onWebhook(WebhookOutbound msg, Acknowledgment ack) {
    var d = WebhookDelivery.builder()
            .merchantId(msg.merchantId()).eventId(msg.eventId())
            .url(msg.url()).payload(msg.payload())
            .state(WebhookState.PENDING).attempts(0)
            .nextAttempt(Instant.now()).build();
    try {
        deliveries.save(d);    // UNIQUE on event_id ensures no double row
    } catch (DataIntegrityViolationException dup) {
        // already enqueued
    }
    ack.acknowledge();
}

@Scheduled(fixedDelay = 1000)
public void dispatch() {
    for (WebhookDelivery d : deliveries.lockDue(50)) attempt(d);
}

@Transactional(propagation = Propagation.REQUIRES_NEW)
void attempt(WebhookDelivery d) {
    try {
        http.post().uri(d.getUrl())
            .header("X-Paysafe-Signature", sign(d))
            .body(d.getPayload())
            .retrieve().toBodilessEntity();
        d.setState(WebhookState.DELIVERED);
    } catch (Exception ex) {
        d.setAttempts(d.getAttempts() + 1);
        if (d.getAttempts() >= 12) d.setState(WebhookState.GIVEN_UP);
        else d.setNextAttempt(Instant.now().plusMillis((long) Math.pow(2, d.getAttempts()) * 1000L));
        d.setLastError(ex.getMessage());
    }
}
```

### Integration test (Testcontainers + WireMock acquirer)

```java
@Test
void doubleAuthIsPreventedByIdempotencyKey() {
    wireMock.stubFor(post("/payments").willReturn(okJson(
        "{\"approved\":true,\"authCode\":\"AUTH_8821\"}")));

    var headers = new HttpHeaders();
    headers.set("Idempotency-Key", "ord-1");
    headers.setBasicAuth("merch1", "secret");
    var body = "..."; // valid

    var first  = rest.exchange("/v1/payments", POST, new HttpEntity<>(body, headers), String.class);
    var second = rest.exchange("/v1/payments", POST, new HttpEntity<>(body, headers), String.class);

    assertThat(first.getBody()).isEqualTo(second.getBody());
    wireMock.verify(1, postRequestedFor(urlEqualTo("/payments"))); // called acquirer once
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "It's a card payment processor with the classic auth/capture split. Stateless
> orchestrator, sharded Postgres by merchant, payment as a state machine with
> an append-only event log alongside the projection. Idempotency-Key plus
> `UNIQUE(merchant_id, idempotency_key)` makes auth and capture safe against
> retries. Acquirer is called outside any DB transaction — never hold a row
> lock across remote I/O. On acquirer timeout we don't blindly retry; we
> schedule an inquiry job to ask the acquirer what really happened.
> Webhooks have their own delivery state machine with exponential backoff up
> to 24 hours. Daily reconciliation against the acquirer settlement file is
> the source of truth for money — internal state is just our projection."

### 10-minute deep dive
1. PCI scope split: only tokenisation handles raw PAN; everything else uses tokens.
2. State machine + event log + projection.
3. Auth/capture/refund flows on the board.
4. Why acquirer call is outside the transaction (release row locks, avoid HTTP-blocked DB connections).
5. The "did the auth land?" problem and inquiry job.
6. Idempotency layered: header → DB UNIQUE → acquirer-side dedupe.
7. Webhooks as their own subsystem.
8. Reconciliation as the safety net.

### Tradeoffs
- **Sync auth vs async**: Sync gives the merchant a fast yes/no but couples our latency to acquirer's. We accept it because merchants demand it. Async (202 + callback) is the safer pattern but worse UX.
- **`AUTH_PENDING` linger** vs auto-fail-fast: lingering allows recovery; fail-fast is simpler but causes false failures.
- **Acquirer-side idempotency**: nice when supported, but not all acquirers honour it — we still need our own.
- **Webhook retries 24h vs 7d**: longer is friendlier to merchants but means stale notifications; 24h with a manual replay endpoint is the typical compromise.

### Senior-level details
- "Money in `BIGINT` minor units, never `DECIMAL` arithmetic in Java for the hot path."
- "Acquirer routing — failover to a secondary acquirer for a given merchant if the primary's failure rate spikes (rule-driven, not auto without ops involvement)."
- "PSD2/SCA: the 3DS gate is a first-class branch, not an afterthought; soft declines (e.g. `1A`) auto-retry with frictionless 3DS data."
- "We never log the PAN, the CVV, or the full Track2. Logs scrubbed at SDK level. Audit storage is segregated."

### Mistakes to avoid saying
- "We retry the auth on timeout" — never, without inquiry first.
- "Capture is a simple update on the payment row" — concurrency, partial capture, lock.
- "Webhook is just a Kafka producer" — merchant URLs are unreliable; need durable retry table.
- "We use Decimal for money" — BigInt minor units, every time.
- Saying "PCI compliant" without saying which scope.

---

## 15. 15 hard interviewer questions

### Q1. We send auth to acquirer, get a network timeout. What's the exact algorithm?
**A:** Mark payment `AUTH_PENDING`, return 202 to merchant. Schedule inquiry: every 5 s for the first minute, exponential backoff thereafter, up to 24 h. Inquiry calls acquirer with our `paymentId` (which we passed as their idempotency key). On AUTHORIZED → finalize, emit webhook. On DECLINED → finalize as failed. On NOT_FOUND → confirm it never landed (auth wasn't created), mark FAILED. On UNKNOWN repeated → manual review queue. Never blindly retry the auth.

### Q2. The merchant retries a capture with the same Idempotency-Key but a different amount. What happens?
**A:** The idempotency table sees same key, different request hash → 422 `idempotency_conflict`. The first capture's response is *not* returned because the request differs. The merchant has a bug; we surface it loudly.

### Q3. How does the system enforce capture sum ≤ auth amount under high concurrency?
**A:** `SELECT … FOR UPDATE` on the payment row, then check `captured_minor + new_amount ≤ amount_minor`. DB CHECK constraint as backup. Two parallel captures serialise on the row lock. Each capture also has its own row with `UNIQUE(payment_id, idempotency_key)`.

### Q4. PCI scope: where is the PAN, who can see it, how is the rest of the system isolated?
**A:** PAN enters via hosted fields or SDK directly to the Tokenisation Service. PAN is encrypted with HSM-backed keys; only Tokenisation has decrypt permission. Tokenisation returns an opaque `payment_token` to other services. Acquirer adapters resolve token → PAN via the vault inside a PCI-scoped network segment. Logs across the platform have a PAN-pattern scrubber. Audit storage is segregated. PCI scope minimised to: Tokenisation Service + Acquirer Adapters + Vault.

### Q5. Why split auth and capture in two state-machine transitions instead of one "sale"?
**A:** Many merchants ship after auth (1–7 days later). Holding the auth and capturing at fulfilment is the natural model. Single-shot "sale" is a special case (`captureMode=AUTO` triggers an immediate capture after auth in our service). Splitting state transitions also makes partial captures and partial refunds cleanly modelled.

### Q6. The acquirer rotates an SSL certificate without notice. Half our calls fail. How do you respond at 3 AM?
**A:** Alert fires on acquirer error rate. Open the circuit breaker for that acquirer — failover to secondary if configured. Notify on-call to rotate trust store. If secondary not feasible (currency/scheme limited), degrade to async: return 202, leave payments in `AUTH_PENDING`, drain inquiry queue when acquirer is back. Customer-visible decline rate spikes — incident postmortem covers SLA implications.

### Q7. A merchant complains they got two webhooks for the same `eventId`. Acceptable or bug?
**A:** Acceptable but rare. Webhook dispatcher uses `UNIQUE(event_id)` to prevent enqueuing twice. Within a single delivery, the dispatcher handles its own retries and only emits one event. If our webhook *consumer* (which feeds dispatcher from Kafka) sees the same Kafka message twice, the unique constraint prevents the duplicate enqueue. So duplicates require the merchant's HTTP receiver to have returned 200 *and* the response was lost — extremely rare. Merchants must dedupe by `eventId` regardless; that's documented in our integration guide.

### Q8. PSD2 SCA requires strong customer authentication for most EU online card purchases. How does the design handle exemptions (e.g. low-value, recurring)?
**A:** Exemptions decided at orchestrator before 3DS gate. Examples: amount < €30 (low-value), MIT (merchant-initiated transaction with prior consent token), TRA (transaction risk analysis based on our risk score). If exempt, skip 3DS and proceed straight to acquirer with the appropriate exemption flag. Issuer may still soft-decline — handle with 3DS upgrade + retry. All exemption choices stored in `payment_event` for audit.

### Q9. How do you handle a refund for a payment that was captured 100 days ago and now the acquirer rejects the refund?
**A:** Refund stays in `FAILED` state with reason. Merchant notified via webhook. Resolution depends on issuer policy — at 100 days the original transaction may be unrefundable; merchant must do an arms-length credit (separate payment in the other direction). Our system models that via a generic `payout` flow (separate from refund). Audit shows the failed refund and the compensating credit.

### Q10. Reconciliation finds a payment captured in our DB but missing from acquirer settlement file. What's the runbook?
**A:** Critical alert. Pull the `payment_event` log for the payment; identify which acquirer call recorded the success. Check acquirer dashboard / call inquiry endpoint manually. Three plausible causes: (a) we mis-recorded a network response (our bug — fix code); (b) acquirer's settlement file is missing the row (their bug — open ticket); (c) clock skew on file generation. We *don't* refund or alter the user automatically — finance team confirms the truth, then a human posts a corrective ledger entry.

### Q11. Card scheme tokenisation (Network Tokens): why and how?
**A:** Network Tokens (Visa Token Service, MDES) replace PAN with a scheme-issued token bound to merchant + DPAN. Benefits: (a) auto-update on card reissue, (b) reduced fraud (issuer can revoke independent of PAN), (c) higher auth rates. Implementation: tokenise via scheme API at first use, store token in vault, use it on subsequent auths instead of PAN. Adds latency on first transaction; saves manual recurring-billing breakage on reissue.

### Q12. We receive 30k auths/sec at peak. The bottleneck is...?
**A:** Most likely the acquirer's TPS limit per merchant (often 100–500 TPS, contractual). Mitigations: (a) connection pool sized to acquirer's allowance; (b) per-merchant queue with backpressure when nearing the limit; (c) request multiplexing if acquirer supports HTTP/2. Postgres at 30k/s requires sharding by merchant; outbox publisher needs to batch larger and run more instances.

### Q13. Why is the audit log a separate Kafka topic + S3, not just the `payment_event` table?
**A:** Three reasons: (a) regulatory immutability — Object Lock with retention prevents even ops staff from altering history; (b) durability — DB backups can be lost or restored; S3 is independent; (c) accessibility — auditors can be granted scoped read on S3 without touching production DB. The DB `payment_event` is the operational log; S3 is the legal record.

### Q14. How do you handle currency conversion (multi-currency merchant)?
**A:** Two strategies. (a) DCC (Dynamic Currency Conversion) — issuer charges in customer currency, acquirer settles to merchant currency. Scheme handles FX, we just record the rate quoted to the customer. (b) MCC (Multi-Currency Conversion) — we present a converted price using a rate from an FX provider, lock the rate for ~minutes, charge in our presentation currency, settle in merchant currency. We store the rate snapshot per payment.

### Q15. A new compliance rule: every payment > €10,000 must have a "purpose" code from a controlled vocabulary. How do you roll it out without breaking existing merchants?
**A:** Versioned API. New rule applies to API version `2026-01-01` and later. Merchants on older versions allowed without `purpose`, but our orchestrator auto-tags with `UNSPECIFIED` and we log it for compliance. Migration: notify merchants 90 days in advance, dashboard shows their non-compliant traffic, sunset old versions on a published timeline. The API contract is encoded in versioned DTOs and a routing rule by API-version header.

---

### Quick recall card

```
SCOPE        PCI scope = tokenisation + acquirer adapters; everything else uses tokens
STATE MX     CREATED → AUTH_PENDING → AUTHORIZED → CAPTURED → REFUNDED
MONEY        BigInt minor units, ALWAYS
TX           DB tx + outbox; acquirer call OUTSIDE the tx
TIMEOUT      inquiry job, never blind retry of auth
WEBHOOKS     own state machine, exponential backoff up to 24h
SAFETY       daily acquirer reconciliation = source of truth
```
