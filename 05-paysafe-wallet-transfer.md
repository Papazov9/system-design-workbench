# 05 — Paysafe: Digital Wallet Transfer (P2P)

## 1. Business explanation

A digital wallet (Skrill, Neteller, PayPal-style) lets users hold balances in
multiple currencies and **transfer** to other users instantly. The transfer
is a **two-account atomic operation**: debit sender, credit receiver, in a
single logical transaction.

This is the canonical "double-entry bookkeeping" problem.

### Why it matters
- Money moves between two accounts that can be **on different shards** in a sharded DB.
- Concurrent transfers from one user must serialise correctly.
- Network failures can leave one side debited and the other not credited.
- Fraud risk is highest on transfers (money out fast, hard to recover).
- AML/KYC: every transfer above thresholds triggers reporting.

### What goes wrong in production
- **Half-debit**: sender debited, receiver never credited → money vanished, support ticket.
- **Double-credit**: receiver credited twice from a retried event.
- **Negative balance**: race condition lets two parallel transfers both pass the check.
- **Currency mismatch**: sender and receiver in different currencies, conversion rate disputed.
- **Sanctioned recipient**: transfer goes through, regulator fines €€€.
- **Account takeover transfer**: attacker drains balance to a mule account in 10 seconds.

---

## 2. Functional requirements

**User actions**
- Transfer to another user by user ID / email / phone.
- View transfer history.
- Cancel a pending transfer (within window).
- Currency conversion (multi-currency wallets).

**Operator actions**
- Reverse a transfer (admin-initiated).
- Freeze account.
- Manual ledger adjustment with audit.

**External integrations**
- Sanctions / PEP screening.
- Fraud / risk service (sync, low-latency).
- FX rate provider.
- Notification service (push, email, SMS).
- AML reporting (CTR/SAR filing).

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Throughput** | 2k transfers/sec sustained, 20k/sec peak |
| **Latency** | p99 < 500 ms |
| **Availability** | 99.99% — money infra |
| **Consistency** | Strong: atomic debit+credit; no half-states |
| **Durability** | Zero loss; reconciliable to the cent |
| **Security** | mTLS, per-user PIN/biometric for high-value, device fingerprinting |
| **Compliance** | KYC for both sender and receiver, AML thresholds, sanctions screening |

---

## 4. High-level architecture

- **Transfer Service** — Spring Boot, owns the transfer state machine.
- **Wallet Ledger Service** — sharded by `account_id`, exposes atomic posting API.
- **Postgres** — sharded; each shard owns a subset of accounts.
- **Compliance Service** — sanctions, PEP, AML thresholds (sync).
- **Risk Service** — pre-transfer fraud check.
- **FX Service** — rate quotes for currency conversion.
- **Kafka** — `transfer.requested`, `transfer.completed`, `transfer.failed`, `wallet.posting.*`, audit.
- **Notification Service** — push/email/SMS.
- **Outbox** in Transfer Service.
- **Reconciliation Worker** — daily double-entry reconciliation.
- **Observability** — Prometheus, OTel, Splunk for security audit.

---

## 5. ASCII architecture diagram

```
   App / Web
        │ HTTPS + mTLS + step-up auth (PIN/biometric)
        ▼
   ┌─────────────────────┐
   │  API Gateway        │
   └─────┬───────────────┘
         ▼
   ┌──────────────────────────┐
   │  Transfer Service        │
   │  - state machine         │
   │  - idempotency           │
   │  - saga orchestrator     │
   └──┬─────┬─────┬─────┬────┘
      │     │     │     │
      ▼     ▼     ▼     ▼
   ┌────┐┌────┐┌────┐┌────────────────┐
   │FX  ││Risk││Comp││ Wallet Ledger  │
   │Svc ││Svc ││Svc ││ (sharded API)  │
   └────┘└────┘└────┘└────┬───────────┘
                          │ POST /postings (per shard)
                          ▼
                   ┌──────────────────────────┐
                   │ Postgres shards          │
                   │ accounts, ledger_entry,  │
                   │ posting, idempotency,    │
                   │ outbox                   │
                   └──────────────────────────┘
                          │
                          ▼
   ┌────────────────────────────────────────┐
   │              KAFKA                     │
   │ transfer.* / wallet.posting.* / audit  │
   └─┬──────────────────┬──────────────┬───┘
     ▼                  ▼              ▼
  ┌──────────┐   ┌─────────────┐  ┌──────────┐
  │Notif Svc │   │ Recon (daily│  │ AML      │
  │          │   │  double-    │  │ Reporting│
  │          │   │  entry sum) │  │          │
  └──────────┘   └─────────────┘  └──────────┘
```

---

## 6. Component-by-component

### Transfer Service
Stateless, scaled horizontally. Owns transfer lifecycle but **never directly
debits a wallet**. Calls Wallet Ledger Service per leg.

### Wallet Ledger Service
The double-entry authority. One transfer = two postings (debit one, credit
the other). When sender and receiver are on different shards, postings are
issued **separately** via a saga (see consistency strategy).

### Compliance Service
Synchronous gate. Returns ALLOW / HOLD / DENY. HOLD = transfer parked for
manual review. DENY = transfer refused. Sanctions list refreshed daily.

### Risk Service
Returns risk score. Above threshold → step-up auth (re-PIN, push approval).
Above harder threshold → DENY.

### FX Service
For currency conversion. Returns `{rate, validUntil, quoteId}`. Rate locked
for ~30 s. Transfer must reference `quoteId` to honour the rate.

### Outbox / idempotency / audit
Per foundations §1, §2.

### Reconciliation
Hourly double-entry check: `SUM(ledger_entry.amount) = 0` per currency. If
non-zero — money created or destroyed — critical alert.

---

## 7. Data model

```sql
CREATE TABLE account (
    id              UUID PRIMARY KEY,
    user_id         BIGINT NOT NULL,
    currency        CHAR(3) NOT NULL,
    balance_minor   BIGINT NOT NULL DEFAULT 0,
    reserved_minor  BIGINT NOT NULL DEFAULT 0,
    status          VARCHAR(16) NOT NULL DEFAULT 'ACTIVE',  -- ACTIVE/FROZEN/CLOSED
    version         BIGINT NOT NULL DEFAULT 0,
    UNIQUE (user_id, currency),
    CHECK (balance_minor >= 0),
    CHECK (reserved_minor >= 0),
    CHECK (reserved_minor <= balance_minor)
);
CREATE INDEX idx_account_user ON account(user_id);

-- Append-only double-entry journal
CREATE TABLE ledger_entry (
    id              BIGSERIAL PRIMARY KEY,
    posting_id      UUID NOT NULL,         -- pairs the two halves
    account_id      UUID NOT NULL REFERENCES account(id),
    amount_minor    BIGINT NOT NULL,       -- signed: + credit / - debit
    currency        CHAR(3) NOT NULL,
    transfer_id     UUID,
    leg             VARCHAR(8) NOT NULL,   -- DEBIT / CREDIT
    balance_after   BIGINT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (posting_id, leg),
    UNIQUE (transfer_id, account_id, leg)  -- idempotency: 1 leg per (transfer,account)
);
CREATE INDEX idx_ledger_account_created ON ledger_entry(account_id, created_at);
CREATE INDEX idx_ledger_transfer ON ledger_entry(transfer_id);

-- Top-level transfer record (in Transfer Service DB; could be the same Postgres)
CREATE TABLE transfer (
    id                  UUID PRIMARY KEY,
    sender_user_id      BIGINT NOT NULL,
    receiver_user_id    BIGINT NOT NULL,
    sender_account_id   UUID NOT NULL,
    receiver_account_id UUID NOT NULL,
    amount_minor        BIGINT NOT NULL CHECK (amount_minor > 0),
    currency            CHAR(3) NOT NULL,
    receiver_amount_minor BIGINT NOT NULL,   -- after FX
    receiver_currency   CHAR(3) NOT NULL,
    fx_rate             NUMERIC(18,8),
    fx_quote_id         VARCHAR(64),
    state               VARCHAR(32) NOT NULL,
    risk_score          INT,
    compliance_decision VARCHAR(16),
    idempotency_key     VARCHAR(64) NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at        TIMESTAMPTZ,
    failed_reason       TEXT,
    UNIQUE (sender_user_id, idempotency_key)
);
CREATE INDEX idx_transfer_sender ON transfer(sender_user_id, created_at);
CREATE INDEX idx_transfer_state  ON transfer(state) WHERE state IN ('AUTHORIZING','POSTING','COMPENSATING');
```

### Transaction boundaries
- **Same-shard transfer** (sender + receiver on same Postgres shard): one tx — UPDATE both balances, INSERT 2 ledger entries (DEBIT + CREDIT, same `posting_id`), update transfer state, INSERT outbox.
- **Cross-shard transfer**: saga.
  - Tx A (sender shard): debit sender, INSERT debit ledger entry with `posting_id`.
  - Tx B (receiver shard): credit receiver, INSERT credit ledger entry with same `posting_id`.
  - If B fails, compensate A: INSERT reverse credit on sender (`leg=COMPENSATION`).

### Why `UNIQUE(posting_id, leg)` and `UNIQUE(transfer_id, account_id, leg)`?
Two layers of idempotency. The first prevents the double posting from a
saga retry. The second is the natural-key safety net at the transfer level.

---

## 8. API design

### Initiate transfer
```
POST /v1/transfers
Headers:
  Authorization: Bearer <jwt>
  Idempotency-Key: tr-<client-uuid>
Body:
{
  "receiver":  { "type": "USER_ID", "value": "u-2231" },
  "amount":    { "value": 5000, "currency": "EUR" },
  "fxQuoteId": "fx-q-abcd",      // optional, for cross-currency
  "reference": "Lunch split",
  "stepUp":    { "type": "PIN", "token": "..." }   // SCA
}
```

Response:
```
201 Created
{
  "id":     "tr_77ab",
  "state":  "COMPLETED",
  "amount": { "value": 5000, "currency": "EUR" },
  "receiverAmount": { "value": 5000, "currency": "EUR" },
  "completedAt": "2025-05-13T19:51:00Z"
}
```

Or asynchronously:
```
202 Accepted
{ "id":"tr_77ab", "state":"AUTHORIZING" }
```

### Cancel pending transfer (within window)
```
POST /v1/transfers/{id}/cancel
```
Allowed only when state ∈ {AUTHORIZING, POSTING_FAILED}.

### Errors

| HTTP | code | when |
|------|------|------|
| 400  | `validation_error` |  |
| 402  | `insufficient_funds` |  |
| 403  | `sanctioned_recipient` |  |
| 403  | `kyc_required` |  |
| 403  | `account_frozen` |  |
| 409  | `state_conflict` |  |
| 422  | `idempotency_conflict` |  |
| 422  | `fx_quote_expired` |  |
| 423  | `step_up_required` | needs PIN/biometric |
| 429  | `rate_limited` |  |

---

## 9. Event design

| Topic | Key | Schema |
|-------|-----|--------|
| `transfer.requested.v1` | `senderUserId` | `{transferId, amount, currency, ...}` |
| `transfer.completed.v1` | `senderUserId` | `{transferId, completedAt}` |
| `transfer.failed.v1` | `senderUserId` | `{transferId, reason}` |
| `transfer.compensated.v1` | `senderUserId` | `{transferId, reason}` |
| `wallet.posting.applied.v1` | `accountId` | `{postingId, accountId, amount, leg, balanceAfter}` |
| `notification.send.v1` | `userId` | `{userId, channel, template, data}` |
| `audit.transfer.v1` | `transferId` | full audit |
| `aml.threshold_event.v1` | `userId` | when transfer crosses thresholds |

### Partitioning
- `transfer.*` keyed by `senderUserId` to maintain per-user ordering (so the
  user's UI never sees out-of-order transfer states).
- `wallet.posting.applied.v1` keyed by `accountId` for per-account projection
  ordering.

### Retry & DLQ
Tiered retry topics. Compensation events go to DLQ if they fail repeatedly —
must be human-investigated, never auto-retried indefinitely (compensations
that repeatedly fail likely indicate already-applied compensation, ie no-op).

---

## 10. Consistency strategy

| Boundary | Guarantee |
|----------|-----------|
| Same-shard transfer (debit + credit) | Strong (one Postgres tx) |
| Cross-shard transfer | **Saga** with compensating action |
| Compliance check | Synchronous before any debit |
| FX rate snapshot | Strong: rate locked at quote time, expires |
| Notification | Eventual (fire-and-forget) |
| AML reporting | Eventual via batch |

### Cross-shard saga in detail

State transitions:
```
AUTHORIZING → DEBITING → CREDITING → COMPLETED
                 │            │
                 ▼            ▼
             FAILED       COMPENSATING → COMPENSATED → FAILED
```

1. **AUTHORIZING**: idempotency, KYC, sanctions, FX quote freshness, risk.
2. **DEBITING**: Wallet Ledger debit on sender shard. Idempotency key = `<transferId>-DEBIT`.
3. **CREDITING**: Wallet Ledger credit on receiver shard. Idempotency key = `<transferId>-CREDIT`.
4. On step 3 failure (after retries): **COMPENSATING** — reverse the debit. Idempotency key = `<transferId>-COMPENSATE`.
5. Compensated debit is a *new* ledger entry, not a delete. Sum-of-entries on the account remains correct.

### Avoiding double-processing
- Idempotency-Key on inbound.
- `UNIQUE(sender_user_id, idempotency_key)` on transfer.
- `UNIQUE(transfer_id, account_id, leg)` on ledger.
- Compensations idempotent by `(transfer_id, account_id, leg='COMPENSATION')`.

### Race scenarios
- **User initiates two transfers in parallel for €X each, total > balance**: both debit attempts hit Wallet Ledger. The conditional UPDATE in Wallet (`WHERE balance >= amount`) lets only one through. The other returns `insufficient_funds`. Saga rolls back the loser.
- **User cancels mid-saga**: cancel allowed only in AUTHORIZING; else cancel returns `state_conflict`. Once DEBITING starts, only compensation can refund.

---

## 11. Failure scenarios

| Scenario | Design response |
|----------|-----------------|
| Sender debited, then receiver credit fails repeatedly | After N retries, COMPENSATE: post a CREDIT_REVERSAL on sender with same `posting_id`. Transfer FAILED. User notified. |
| Compensation itself fails | DLQ + critical alert. Money is in limbo (sender debited). Manual ops intervention to re-issue compensation. |
| Wallet Ledger crashes mid-debit (uncertain state) | On retry from saga, ledger UNIQUE constraint detects already-applied posting and returns success. Idempotent. |
| FX quote expired between quote and execute | Reject with `fx_quote_expired`; client must re-quote. Don't silently use a stale rate. |
| Sanctioned recipient discovered post-initiation (list updated) | Pre-debit check fails, transfer DENIED. If discovered post-credit, regulatory hold on receiver account; reverse via admin action with audit trail. |
| Two concurrent transfers from same user race for last €5 | Wallet Ledger conditional UPDATE serialises; second sees `insufficient_funds`. |
| Network partition between transfer service and ledger | Circuit breaker; transfer stays AUTHORIZING; restart inquiry resumes. |
| Account takeover (attacker drains in 10 s via 100 transfers) | Risk Service flags rapid pattern; step-up forced; transfers held for review. Velocity limit per user. |
| Reconciliation finds non-zero double-entry sum | Critical alert; freeze affected accounts; manual investigation; never auto-correct. |
| Bad deploy: state machine bug allows COMPENSATE without prior DEBIT | Canary catches via state-transition synthetic; auto-rollback. |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.paysafe.transfer
├── api / dto
├── domain
│   ├── Transfer.java
│   └── TransferState.java
├── service
│   ├── TransferOrchestrator.java       (state machine)
│   ├── DebitStep.java                  (saga step)
│   ├── CreditStep.java
│   ├── CompensationStep.java
│   ├── ComplianceClient.java
│   ├── RiskClient.java
│   ├── FxClient.java
│   └── IdempotencyService.java
├── ledger
│   ├── WalletLedgerClient.java         (HTTP to ledger svc)
│   └── ShardRouter.java
├── infra
│   ├── kafka/OutboxPublisher.java
│   └── scheduler/SagaResumer.java
└── TransferApplication.java

com.paysafe.ledger
├── api/PostingController.java
├── service/PostingService.java         (the conditional UPDATE + ledger insert)
├── domain/Account.java, LedgerEntry.java
└── repository/...
```

### Tests
- Concurrent transfers from one user → wallet stays consistent.
- Cross-shard saga with credit failure → compensation runs.
- Compensation failure → state COMPENSATING and alert.
- FX quote expiry → rejected.
- Sanctioned recipient → DENY before any posting.
- Reconciliation sum = 0 across all accounts.

---

## 13. Code skeletons

### Transfer orchestrator

```java
@Service
@RequiredArgsConstructor
public class TransferOrchestrator {

    private final TransferRepository transfers;
    private final ComplianceClient compliance;
    private final RiskClient risk;
    private final FxClient fx;
    private final WalletLedgerClient ledger;
    private final OutboxRepository outbox;
    private final Clock clock;

    public TransferResponse initiate(JwtUser sender, TransferRequest req) {
        // Phase A: Persist intent (one tx)
        Transfer t = createIntent(sender, req);

        // Phase B: Pre-debit checks (sync)
        ComplianceDecision cd = compliance.check(t);
        if (cd == DENY) return finalize(t, TransferState.FAILED, "COMPLIANCE_DENY");
        RiskDecision rd = risk.evaluate(t);
        if (rd == DENY) return finalize(t, TransferState.FAILED, "RISK_DENY");
        if (rd == STEP_UP && !req.stepUp().valid()) throw new StepUpRequiredException();

        // Phase C: Saga
        return runSaga(t);
    }

    @Transactional
    Transfer createIntent(JwtUser sender, TransferRequest req) {
        ShardKey sShard = ShardRouter.forUser(sender.id());
        ShardKey rShard = ShardRouter.forUser(req.receiverId());
        // FX, accounts...
        Transfer t = Transfer.builder()
                .id(UUID.randomUUID())
                .senderUserId(sender.id())
                .receiverUserId(req.receiverId())
                .senderAccountId(accountFor(sender.id(), req.amount().currency()))
                .receiverAccountId(accountFor(req.receiverId(), req.receiverCurrency()))
                .amountMinor(req.amount().minor())
                .currency(req.amount().currency())
                .receiverAmountMinor(req.receiverAmount().minor())
                .receiverCurrency(req.receiverAmount().currency())
                .fxRate(req.fxRate())
                .fxQuoteId(req.fxQuoteId())
                .state(TransferState.AUTHORIZING)
                .idempotencyKey(req.idempotencyKey())
                .createdAt(clock.instant())
                .build();
        transfers.save(t);
        outbox.append("TRANSFER", t.getId().toString(), "TRANSFER_REQUESTED", json(t));
        return t;
    }

    TransferResponse runSaga(Transfer t) {
        try {
            transition(t, TransferState.DEBITING);
            UUID postingId = UUID.randomUUID();
            ledger.debit(t.getSenderAccountId(), t.getAmountMinor(),
                    t.getCurrency(), t.getId(), postingId, t.getId() + "-DEBIT");

            transition(t, TransferState.CREDITING);
            try {
                ledger.credit(t.getReceiverAccountId(), t.getReceiverAmountMinor(),
                        t.getReceiverCurrency(), t.getId(), postingId, t.getId() + "-CREDIT");
            } catch (RuntimeException ex) {
                compensate(t, postingId, ex);
                return TransferResponse.failed(t, "CREDIT_FAILED");
            }

            return finalize(t, TransferState.COMPLETED, null);
        } catch (InsufficientFundsException ex) {
            return finalize(t, TransferState.FAILED, "INSUFFICIENT_FUNDS");
        }
    }

    void compensate(Transfer t, UUID postingId, Exception ex) {
        transition(t, TransferState.COMPENSATING);
        try {
            ledger.credit(t.getSenderAccountId(), t.getAmountMinor(),
                    t.getCurrency(), t.getId(), postingId, t.getId() + "-COMPENSATE");
            finalize(t, TransferState.FAILED, "COMPENSATED:" + ex.getMessage());
        } catch (Exception comp) {
            log.error("compensation FAILED transfer={} — manual intervention", t.getId(), comp);
            t.setState(TransferState.COMPENSATION_FAILED);
            transfers.save(t);
            outbox.append("ALERT", t.getId().toString(), "COMPENSATION_FAILED", json(t, comp));
        }
    }
}
```

### Wallet Ledger posting service (the atomic post)

```java
@Service
@RequiredArgsConstructor
public class PostingService {

    private final AccountRepository accounts;
    private final LedgerEntryRepository ledger;

    @Transactional
    public LedgerEntry debit(PostingRequest req) {
        // Conditional UPDATE — debit only if sufficient funds
        int updated = accounts.tryDebit(req.accountId(), req.amount(), req.currency());
        if (updated == 0) {
            Account a = accounts.findById(req.accountId()).orElseThrow();
            throw a.getStatus() == AccountStatus.FROZEN
                    ? new AccountFrozenException()
                    : new InsufficientFundsException();
        }
        return appendEntry(req, -req.amount(), Leg.DEBIT);
    }

    @Transactional
    public LedgerEntry credit(PostingRequest req) {
        accounts.addBalance(req.accountId(), req.amount(), req.currency());
        return appendEntry(req, +req.amount(), Leg.CREDIT);
    }

    private LedgerEntry appendEntry(PostingRequest req, long signedAmount, Leg leg) {
        try {
            Account a = accounts.findById(req.accountId()).orElseThrow();
            return ledger.save(LedgerEntry.builder()
                    .postingId(req.postingId())
                    .accountId(req.accountId())
                    .amountMinor(signedAmount)
                    .currency(req.currency())
                    .transferId(req.transferId())
                    .leg(leg)
                    .balanceAfter(a.getBalanceMinor())
                    .build());
        } catch (DataIntegrityViolationException dup) {
            // UNIQUE(transfer_id, account_id, leg) → already posted
            return ledger.findExisting(req.transferId(), req.accountId(), leg).orElseThrow();
        }
    }
}
```

### Repository (conditional debit)

```java
public interface AccountRepository extends JpaRepository<Account, UUID> {

    @Modifying
    @Query(value = """
        UPDATE account
           SET balance_minor = balance_minor - :amt,
               version       = version + 1
         WHERE id            = :id
           AND currency      = :ccy
           AND status        = 'ACTIVE'
           AND balance_minor >= :amt
        """, nativeQuery = true)
    int tryDebit(@Param("id") UUID id,
                 @Param("amt") long amount,
                 @Param("ccy") String currency);
}
```

### Saga resumer (recovers crashed sagas)

```java
@Component
@RequiredArgsConstructor
public class SagaResumer {

    private final TransferRepository transfers;
    private final TransferOrchestrator orchestrator;

    @Scheduled(fixedDelay = 5000)
    public void resumeStuck() {
        var stuck = transfers.findStuck(Set.of(
                TransferState.AUTHORIZING, TransferState.DEBITING,
                TransferState.CREDITING,   TransferState.COMPENSATING),
                Duration.ofSeconds(30), 100);
        for (Transfer t : stuck) orchestrator.resume(t);
    }
}
```

### Unit test: cross-shard credit fails → compensation

```java
@Test
void creditFailureTriggersCompensation() {
    // ARRANGE
    var t = transfer(senderId=1, receiverId=2, amount=1000, currency="EUR");
    when(ledger.debit(any(), eq(1000L), eq("EUR"), eq(t.getId()), any(), any()))
            .thenReturn(LedgerEntry.builder().build());
    when(ledger.credit(any(), eq(1000L), eq("EUR"), eq(t.getId()), any(), any()))
            .thenThrow(new RuntimeException("ledger unavailable"));
    when(ledger.credit(eq(senderAccount), eq(1000L), eq("EUR"), eq(t.getId()), any(), any()))
            .thenReturn(LedgerEntry.builder().build());   // compensation succeeds

    // ACT
    orchestrator.runSaga(t);

    // ASSERT
    verify(ledger).debit(eq(senderAccount),  eq(1000L), any(), eq(t.getId()), any(), endsWith("-DEBIT"));
    verify(ledger).credit(eq(receiverAccount), eq(1000L), any(), eq(t.getId()), any(), endsWith("-CREDIT"));
    verify(ledger).credit(eq(senderAccount),  eq(1000L), any(), eq(t.getId()), any(), endsWith("-COMPENSATE"));
    assertThat(t.getState()).isEqualTo(TransferState.FAILED);
}
```

### Integration test: invariant check after randomised load

```java
@Test
void doubleEntryBalancesAfterRandomTransfers() throws Exception {
    seedAccounts(100, BigInteger.valueOf(1_000_000));   // 100 accounts, 10000.00 each
    var pool = Executors.newFixedThreadPool(50);
    for (int i = 0; i < 5000; i++) {
        long from = ThreadLocalRandom.current().nextLong(100);
        long to   = ThreadLocalRandom.current().nextLong(100);
        if (from == to) continue;
        long amt  = ThreadLocalRandom.current().nextLong(1, 50_000);
        pool.submit(() -> {
            try { client.transfer(from, to, amt, "EUR"); } catch (Exception ignored) {}
        });
    }
    pool.shutdown();
    pool.awaitTermination(60, SECONDS);

    BigInteger sum = jdbc.queryForObject(
        "SELECT COALESCE(SUM(amount_minor),0) FROM ledger_entry WHERE currency='EUR'",
        BigInteger.class);
    assertThat(sum).isEqualByComparingTo(BigInteger.ZERO);   // double-entry must net to 0
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "A double-entry P2P transfer system. The Transfer Service owns the saga; the
> Wallet Ledger owns the postings. Same-shard transfers are one Postgres
> transaction; cross-shard transfers are a saga with explicit compensation.
> Every posting is idempotent via `UNIQUE(transfer_id, account_id, leg)` on
> the ledger. Pre-debit checks: compliance (sanctions/PEP/AML), risk score,
> FX quote freshness, step-up auth if risk demands. Hourly reconciliation
> verifies that `SUM(ledger_entry.amount_minor) = 0` per currency — that's
> the double-entry invariant; any non-zero is a P1 incident."

### 10-minute deep dive
1. Double-entry invariant first; everything serves it.
2. Same-shard vs cross-shard split.
3. Saga state machine: AUTHORIZING → DEBITING → CREDITING → COMPLETED, with
   COMPENSATING branch.
4. Idempotency keys per saga step (`-DEBIT`, `-CREDIT`, `-COMPENSATE`).
5. Conditional UPDATE for atomic debit.
6. Compliance and risk as gates, FX quote with TTL.
7. Failure modes — credit fails, compensation fails, network partitions.
8. Reconciliation as truth.

### Tradeoffs
- **Saga vs 2PC**: 2PC has fallen out of fashion; sagas with idempotent compensations are operationally simpler and degrade better under partition.
- **Wallet Ledger as separate service vs in-process**: separate service provides scaling and bounded ownership but adds a network hop. Worth it once accounts > ~100M.
- **Compliance synchronous vs async**: sync slows the path but lets us refuse before debit. Async saves latency but requires post-debit holds.
- **FX quote TTL**: short TTL (10s) prevents stale rates exposure; long TTL (5m) is friendlier UX. Pick per business risk appetite.

### Senior-level details
- "Compensation is a *new* ledger entry, never an UPDATE — preserves audit and the double-entry invariant."
- "Wallet Ledger uses a conditional UPDATE for the debit so we never SELECT-then-UPDATE the balance."
- "We treat the Wallet Ledger and the Transfer Service as different services with different ownership; the saga state lives in Transfer."
- "Reconciliation never auto-corrects money — it freezes accounts and pages a human."
- "Step-up auth (PIN, biometric) is a risk-driven gate, not a fixed amount threshold — risk score decides."

### Mistakes to avoid saying
- "We use 2PC across shards" — XA/2PC on Postgres at scale is a maintenance nightmare; saga is the modern answer.
- "We just delete the debit on rollback" — destroys audit; compensations are new entries.
- "Eventual consistency on transfers is fine because Kafka" — no. Money flows are strong consistency at the posting boundary.
- "Risk runs after the debit" — risk is a *gate*; running it after means you've already moved money.

---

## 15. 15 hard interviewer questions

### Q1. Why a saga, not 2PC?
**A:** 2PC requires a coordinator that survives every shard's downtime, has the prepare/commit window during which all participants hold locks, and Postgres XA support is brittle in production. Saga lets each shard commit locally; compensation handles the failure tail. We trade up-front atomicity for operational simplicity and partition-tolerance, with the safety net of double-entry invariant + reconciliation.

### Q2. Cross-shard transfer: debit succeeds, credit fails repeatedly, compensation also fails. State of the world?
**A:** Sender is debited, receiver isn't credited, no compensation applied. State is `COMPENSATION_FAILED`. P1 alert. Money is "in limbo" but accounted for in the ledger as a single half-posting. Manual ops re-issues compensation through admin API once root cause known. The double-entry invariant is *temporarily* violated and reconciliation flags it — that's intentional, we want loud alarms.

### Q3. How do you prevent the same transfer being initiated twice from a flaky client?
**A:** `Idempotency-Key` header → `idempotency_record` table on the transfer service → on retry returns cached 201 with same transferId. DB-level safety: `UNIQUE(sender_user_id, idempotency_key)` on `transfer`. So even if idempotency table races, the unique violation aborts the second insert.

### Q4. Two concurrent transfers from one user, both pass the balance check. How does this design prevent overdraft?
**A:** It can't pass *both*. The Wallet Ledger uses a single conditional UPDATE: `UPDATE … WHERE balance >= :amt`. Postgres serialises the row update. Whichever transaction commits first wins; the second sees 0 rows updated → `insufficient_funds`. There's no read-then-update window.

### Q5. The user converts EUR to USD and the FX rate moves between quote and execute. What happens?
**A:** FX quote includes `quoteId` and `validUntil` (e.g. 30 s). The transfer must include `quoteId`. At execute time, the FX service is asked: "is `quoteId` still valid for this amount?" — if expired, reject with 422 `fx_quote_expired`. Client must re-quote. We never silently apply a different rate.

### Q6. Sanctions list updates between initiate and credit (e.g. recipient added during a 200ms window). What's the contract?
**A:** Compliance check runs synchronously *before* DEBITING. If the list updates between then and CREDITING (rare but possible), the credit still goes through (we don't re-check). Post-credit, a regulatory hold can be placed on the receiver account, and ops can reverse via admin (compensation entry). This is a known acceptable risk; mitigation is fast list propagation (push-based) and stricter checks for high-value transfers.

### Q7. The transfer service crashes between DEBITING and CREDITING. What recovers it?
**A:** Saga state in `transfer` table is `DEBITING`. On restart, the SagaResumer scheduled job picks up transfers stuck in non-terminal states for >30s and calls `orchestrator.resume(t)`. Resume re-issues the credit step (idempotent — UNIQUE on ledger entry) or moves to compensation if pre-conditions changed. No data loss because the debit is already in the ledger.

### Q8. Risk service is down. What happens to transfers?
**A:** Circuit breaker opens. Two configurable degraded modes: (a) **safe** — DENY all transfers above €10 with `risk_unavailable`; (b) **lenient** — allow only KYC-level-3 users with low historic risk. Choice is product+compliance. Whatever we pick, audit log captures that risk was unavailable. Once risk recovers, queued transfers (if asynchronous) re-run.

### Q9. Account takeover: attacker drains €5000 in 50 small transfers. How does the system detect?
**A:** Risk service has *velocity* features — count(transfers in last 60s by user), recent device change, recent password reset, target account novelty. Threshold trips → step-up auth required → attacker can't satisfy → transfers refused. Plus per-user concurrent transfer limit, per-day amount limit. Post-incident: analyse which signals fired or didn't and tune thresholds.

### Q10. Reconciliation finds `SUM(ledger.amount_minor) = €1.50` non-zero in EUR. What's the runbook?
**A:** Critical alert. Freeze write traffic to all EUR accounts? No — that's too disruptive. Instead: (a) identify accounts with no matching pair via `SELECT account_id, SUM(amount) FROM ledger_entry GROUP BY account_id HAVING …`; (b) trace `posting_id`s with only one leg; (c) freeze just the affected accounts; (d) replay the saga or post a compensating entry under a controlled `ADJUSTMENT` type. Root-cause first; never auto-fix money.

### Q11. AML: transfer of €15,000 triggers a Currency Transaction Report. Where does that live?
**A:** Compliance Service consumes `transfer.completed.v1`. Filters by amount > threshold (€10k for CTR; aggregated daily for SAR). Persists to `aml_event` table; ops/compliance dashboard. Filing format depends on regulator (FinCEN in US, FIU in EU). Filing job runs daily, batches CTRs, signs and submits via SFTP/API. Audit log of every filing.

### Q12. Step-up auth: user fails PIN 3 times. What happens?
**A:** Step-up service issues a `step_up_required` decision; failed attempts incremented in user-attempts cache. After N failures (e.g. 5/24h) → account locked, requires re-KYC or ops-assisted unlock. The transfer itself is rejected with `423 step_up_required`; user sees "verification needed". Session not killed (could be a typo) but escalating signals raise risk score for next attempts.

### Q13. The receiver's account is closed between initiate and credit. What's the design?
**A:** Pre-credit check on receiver account status. If CLOSED, treat as credit failure → compensation runs. Sender refunded. Notification sent ("recipient unavailable"). This is the same code path as a generic credit failure.

### Q14. We're sharding by `user_id`. How do you handle a user *changing* their primary identifier (email, phone, username)?
**A:** Identifiers are not the shard key — `user_id` (immutable internal UUID) is. Email/phone are alias rows in a lookup table mapping alias → user_id. When the receiver is referenced by email, we resolve email → user_id at request validation, then route by user_id. Renaming alias is metadata-only.

### Q15. What's your read-side strategy for transfer history?
**A:** Three layers. (a) Hot: last 90 days served from primary Postgres with index `(user_id, created_at)`. (b) Warm: 90 days–2 years on read replica. (c) Cold: > 2 years archived to object storage (Parquet on S3) queried via Athena / BigQuery. UI defaults to last 90 days with infinite-scroll fetching older pages. Background job moves data between tiers nightly.

---

### Quick recall card

```
INVARIANT     SUM(ledger_entry.amount_minor) = 0 per currency. Always.
SAGA          AUTHORIZING → DEBITING → CREDITING → COMPLETED (or COMPENSATING)
IDEMPOTENCY   key per saga step: -DEBIT / -CREDIT / -COMPENSATE
LEDGER        append-only; UNIQUE(transfer_id, account_id, leg)
DEBIT         conditional UPDATE; no SELECT-then-UPDATE
COMPENSATE    new entry, never delete; reconciliation freezes on mismatch
GATES         compliance, risk (step-up), FX quote freshness — all pre-debit
```
