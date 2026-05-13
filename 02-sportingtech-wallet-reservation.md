# 02 — Sportingtech: Wallet / Balance Reservation for Betting

## 1. Business explanation

The Wallet Service is the **single source of truth for player money** —
deposits, withdrawals, bonuses, and the balance itself. The Bet Service
*never* owns money; it only asks the Wallet to **reserve** funds for a bet
and later **confirm** (debit) or **release** (refund).

This is a classic **two-phase reservation pattern** for cross-service money
movement.

### Why it matters
- The wallet is regulated. Every cent must be reconcilable with the bank.
- A double-debit means refund + manual ticket + regulatory exposure.
- A missed debit means the operator gave away money — direct GGR loss.
- During a popular match, one user can fire 5 placements in 2 seconds; race
  conditions on the balance row are not theoretical.

### What goes wrong in production
- **Lost reservation**: bet committed but reservation never recorded → user
  bet for free.
- **Orphan reservation**: reservation made but bet never committed → user's
  balance pessimistically locked, can't bet again until cleanup.
- **Negative balance**: two parallel debits both pass an unsynchronised
  "sufficient funds" check.
- **Double-confirm**: settlement runs twice → double-debit.
- **Currency mismatch**: user has multi-currency wallets; system debits the
  wrong one.

---

## 2. Functional requirements

**Player actions (indirect — through Bet/Casino/Cashier services)**
- Reserve N units for a future debit.
- Confirm a reservation (commit the debit).
- Release a reservation (refund).
- Query current balance & available balance.
- Deposit / withdraw (Cashier service interaction).

**Operator actions**
- Adjust balance (admin credit/debit, audit-tracked).
- Freeze account (no debits or withdrawals).
- Bonus credit / bonus wagering rules.

**External integrations**
- PSP / Cashier service for deposits and withdrawals.
- Accounting / reconciliation service (daily ledger close).
- Regulatory reporting (responsible gambling — net deposits, max stake).

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Throughput** | 10k reservations/sec peak |
| **Latency** | p99 < 50 ms reservation; p99 < 100 ms confirm |
| **Availability** | 99.99% — wallet down means betting down |
| **Consistency** | Strong, ACID — money invariants must always hold |
| **Durability** | Zero lost transactions; full ledger reproducibility |
| **Security** | mTLS, scoped service tokens, no PAN ever stored |
| **Compliance** | Daily reconciliation, 7-year ledger retention, AML thresholds |

---

## 4. High-level architecture

- **Wallet Service** (Spring Boot) — exposes REST + Kafka for reserve / confirm / release.
- **Postgres**, sharded by `user_id`. Ledger-style append-only design.
- **Redis** for the *available* balance cache (read-side optimisation only).
- **Kafka** topics: `wallet.reservation.*`, `wallet.transaction.*`, `wallet.adjustment.*`.
- **Outbox publisher** (foundations §2).
- **Reservation reaper** — scheduled job that releases expired reservations.
- **Reconciliation worker** — daily/hourly job comparing ledger sum to balance snapshot.
- **Observability** — Prometheus + Grafana, OTel, Loki.

---

## 5. ASCII architecture diagram

```
   ┌──────────────┐         ┌──────────────┐
   │ Bet Service  │         │ Casino /     │
   │              │         │ Cashier      │
   └──────┬───────┘         └──────┬───────┘
          │ POST /reservations     │ POST /transactions
          ▼                        ▼
       ┌────────────────────────────────┐
       │       Wallet Service           │
       │  reserve / confirm / release   │
       │  deposit / withdraw / adjust   │
       └─────┬────────────────────┬─────┘
             │                    │
   ┌─────────▼─────────┐ ┌────────▼─────────┐
   │ Postgres (sharded)│ │ Redis (avail bal)│
   │ wallet, ledger,   │ │ read-side cache  │
   │ reservation,      │ └──────────────────┘
   │ outbox, idempotency│
   └─────────┬─────────┘
             │
       ┌─────▼─────────────┐
       │ Outbox Publisher  │
       └─────┬─────────────┘
             ▼
       ┌────────────────────────────────────────┐
       │                KAFKA                   │
       │ wallet.reservation.requested/          │
       │   confirmed/released/expired           │
       │ wallet.transaction.posted              │
       └────┬──────────────────┬────────────────┘
            ▼                  ▼
   ┌───────────────┐  ┌──────────────────┐
   │ Reaper job    │  │ Reconciliation   │
   │ (expire stale │  │ worker (ledger   │
   │  reservations)│  │  vs balance)     │
   └───────────────┘  └──────────────────┘
```

---

## 6. Component-by-component

### Wallet Service
Stateless, horizontally scalable. All state in Postgres. Exposes REST and a
Kafka consumer (for async reservation requests if a caller prefers events).

### Postgres
Shard key: `user_id` (Citus or app-level). Tables: `wallet`, `ledger_entry`,
`reservation`, `outbox_event`, `idempotency_record`, `daily_balance_snapshot`.

### Redis (available balance cache)
**Optional, read-only optimisation.** Key `wallet:bal:{userId}` → `{balance, available, ts}`.
TTL 60 s. Wallet display reads from cache; **debits never read from cache**.
The DB is the only authority for write-time decisions.

### Reservation reaper
`@Scheduled` job. `SELECT … FROM reservation WHERE status='PENDING' AND expires_at < now() FOR UPDATE SKIP LOCKED`. Releases each in its own tx, emits `wallet.reservation.expired`.

### Reconciliation worker
Hourly. `SUM(amount)` over `ledger_entry` per user vs `wallet.balance`.
Mismatch → high-severity alert + freezes the wallet pending investigation.

### Outbox publisher / idempotency / audit
Per foundations §1, §2. Audit topic mirrored to S3 with Object Lock.

---

## 7. Data model

```sql
CREATE TABLE wallet (
    user_id          BIGINT PRIMARY KEY,
    currency         CHAR(3) NOT NULL,
    balance          NUMERIC(18,4) NOT NULL DEFAULT 0,    -- cleared funds
    reserved         NUMERIC(18,4) NOT NULL DEFAULT 0,    -- locked for in-flight bets
    -- available = balance - reserved (computed at read time)
    status           VARCHAR(16) NOT NULL DEFAULT 'ACTIVE', -- ACTIVE/FROZEN/CLOSED
    version          BIGINT NOT NULL DEFAULT 0,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (balance >= 0),
    CHECK (reserved >= 0),
    CHECK (reserved <= balance)
);

-- Append-only journal. Never UPDATE, never DELETE.
CREATE TABLE ledger_entry (
    id            BIGSERIAL PRIMARY KEY,
    user_id       BIGINT NOT NULL,
    type          VARCHAR(32) NOT NULL,    -- DEPOSIT/WITHDRAWAL/BET_DEBIT/BET_CREDIT/ADJUSTMENT/BONUS
    amount        NUMERIC(18,4) NOT NULL,  -- signed: +deposit / -debit
    currency      CHAR(3) NOT NULL,
    reference_type VARCHAR(32),            -- BET / RESERVATION / DEPOSIT
    reference_id   VARCHAR(64),
    balance_after NUMERIC(18,4) NOT NULL,  -- snapshot for audit
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE(reference_type, reference_id, type)  -- prevents double-post
);
CREATE INDEX idx_ledger_user_created ON ledger_entry(user_id, created_at);

CREATE TABLE reservation (
    id            UUID PRIMARY KEY,
    user_id       BIGINT NOT NULL,
    amount        NUMERIC(18,4) NOT NULL,
    currency      CHAR(3) NOT NULL,
    status        VARCHAR(16) NOT NULL,   -- PENDING/CONFIRMED/RELEASED/EXPIRED
    reference_type VARCHAR(32) NOT NULL,  -- BET
    reference_id   VARCHAR(64) NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at    TIMESTAMPTZ NOT NULL,   -- typically now() + 30s for live, +5m for pre-match
    completed_at  TIMESTAMPTZ,
    version       INT NOT NULL DEFAULT 0,
    UNIQUE(reference_type, reference_id)  -- one reservation per bet
);
CREATE INDEX idx_res_pending_expiry ON reservation(expires_at) WHERE status='PENDING';
CREATE INDEX idx_res_user ON reservation(user_id, status);
```

### Transaction boundaries
- **Reserve**: one tx — `UPDATE wallet SET reserved = reserved + ? WHERE user_id=? AND balance - reserved >= ?` (CAS), INSERT reservation, INSERT outbox.
- **Confirm**: one tx — UPDATE wallet (move reserved → out, decrease balance), INSERT ledger_entry, UPDATE reservation, INSERT outbox.
- **Release**: one tx — UPDATE wallet (decrease reserved), UPDATE reservation, INSERT outbox. **No ledger entry** because no money moved.
- **Deposit / withdraw**: one tx — UPDATE wallet, INSERT ledger_entry, INSERT outbox.

### Why the CAS?
Conditional UPDATE in one round-trip. No SELECT-then-UPDATE race. No
explicit row lock. If 0 rows updated → insufficient funds.

---

## 8. API design

### Reserve

```
POST /v1/wallets/{userId}/reservations
Headers:
  Authorization: Bearer <serviceJwt>
  Idempotency-Key: <bet public_id>
Body:
{
  "amount": 10.00,
  "currency": "EUR",
  "referenceType": "BET",
  "referenceId": "bet-fa31...e9",
  "ttlSeconds": 30
}
```

Response:
```
201 Created
{
  "reservationId": "r-77ab",
  "status": "PENDING",
  "amount": 10.00,
  "currency": "EUR",
  "expiresAt": "2025-05-13T19:51:30Z"
}
```

### Confirm
```
POST /v1/wallets/{userId}/reservations/{reservationId}/confirm
Headers: Idempotency-Key: <bet-id>-confirm
```
→ `200 { "status":"CONFIRMED", "balanceAfter": 90.00 }`

### Release
```
POST /v1/wallets/{userId}/reservations/{reservationId}/release
Headers: Idempotency-Key: <bet-id>-release
```
→ `200 { "status":"RELEASED" }`

### Error matrix

| HTTP | code | when |
|------|------|------|
| 400  | `validation_error` | bad input |
| 403  | `wallet_frozen` |  |
| 404  | `reservation_not_found` | wrong id |
| 409  | `reservation_already_terminal` | trying to confirm a released res |
| 409  | `currency_mismatch` |  |
| 422  | `insufficient_funds` |  |
| 422  | `idempotency_conflict` |  |

### Idempotency
Keys: `<betId>` for reserve, `<betId>-confirm`, `<betId>-release`. Unique
constraint `UNIQUE(reference_type, reference_id)` on `reservation` is the
DB-level safety net.

---

## 9. Event design

| Topic | Key | Schema |
|-------|-----|--------|
| `wallet.reservation.requested.v1` | `userId` | `{reservationId, userId, amount, currency, refId, expiresAt}` |
| `wallet.reservation.confirmed.v1` | `userId` | `{reservationId, balanceAfter, ts}` |
| `wallet.reservation.released.v1`  | `userId` | `{reservationId, reason, ts}` |
| `wallet.reservation.expired.v1`   | `userId` | `{reservationId, refId, ts}` |
| `wallet.transaction.posted.v1`    | `userId` | `{ledgerEntryId, type, amount, balanceAfter}` |
| `wallet.adjustment.applied.v1`    | `userId` | admin actions |
| `audit.wallet.v1`                 | `userId` | full audit trail, S3 mirrored |

### Partitioning
All wallet events keyed by `userId` — guarantees per-user ordering, which is
critical for downstream balance projections.

### Retry & DLQ
Standard tiered retry topics. Confirm-event consumers must be idempotent on
`reservationId` (the outbox can re-publish on restart).

---

## 10. Consistency strategy

- **Strong** within wallet for all monetary operations (single Postgres tx).
- **Strong** between Bet Service and Wallet via the **2-phase reservation
  saga** (reserve → confirm-or-release).
- **Eventual** for balance display in the user's wallet UI (Redis cache) —
  acceptable, refreshed within seconds.
- **Strong** invariants enforced at DB level: `CHECK(reserved <= balance)`,
  `UNIQUE(reference_type, reference_id, type)` on ledger.

### Race scenarios

**Two parallel debits, last €5 in wallet:**
```sql
UPDATE wallet SET reserved = reserved + 5
 WHERE user_id = 99 AND balance - reserved >= 5;
```
First UPDATE succeeds (1 row), second returns 0 rows → second caller gets
`insufficient_funds`. No need for SELECT FOR UPDATE.

**Confirm racing with release (operator manual void during settlement):**
Both target the same reservation row. Optimistic lock via `version` column
or `WHERE status='PENDING'`. Whoever gets there first wins; the loser sees
`reservation_already_terminal`.

---

## 11. Failure scenarios

| Scenario | Design response |
|----------|-----------------|
| Bet Service crashes after reserve, before confirm | Reaper releases the reservation when `expires_at` passes. `ttl=30s` for live, `ttl=5m` pre-match. |
| Wallet Service crashes mid-confirm | Confirm is idempotent (UNIQUE on ledger reference). Caller retries, second call returns same response. |
| Postgres deadlock between two reservations on same user | Postgres aborts one — caller (Bet Service) retries. Resilience4j retry handles it. |
| Network partition: wallet OK but Kafka unreachable | DB committed, outbox row pending. Bet Service got 201. Downstream notified when broker recovers. |
| Settlement publishes 'win' twice | `INSERT INTO ledger_entry … UNIQUE(reference_type, reference_id, type)` rejects the duplicate. Service treats unique-violation as success. |
| Currency conversion service down (multi-currency wallet) | Reject the reserve with 503 `fx_unavailable`. Don't store an unverified rate. |
| Discrepancy: ledger sum ≠ wallet.balance | Reconciliation worker freezes the wallet, opens an incident. Manual investigation required — never auto-correct money. |
| Hot user with 100 placements/sec | Single-row hotspot on `wallet`. Scale is per-user; partition won't help. Mitigations: per-user concurrency limit, batch-debit (rare in betting), or shard balance row by sub-account. |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.sportingtech.wallet
├── api
│   ├── ReservationController.java
│   ├── BalanceController.java
│   └── dto/...
├── domain
│   ├── Wallet.java
│   ├── Reservation.java
│   ├── LedgerEntry.java
│   └── enums/...
├── service
│   ├── ReservationService.java
│   ├── ConfirmService.java
│   ├── ReleaseService.java
│   ├── BalanceQueryService.java
│   └── IdempotencyService.java
├── repository
│   ├── WalletRepository.java
│   ├── ReservationRepository.java
│   ├── LedgerEntryRepository.java
│   └── OutboxRepository.java
├── infra
│   ├── kafka/OutboxPublisher.java
│   ├── kafka/ReservationListener.java
│   ├── scheduler/ReservationReaper.java
│   ├── scheduler/ReconciliationWorker.java
│   └── redis/AvailableBalanceCache.java
├── config/...
└── WalletApplication.java
```

### Integration tests
- Concurrent reserves from 100 threads on a wallet with €100 → exactly 10×€10
  succeed; 90 fail with `insufficient_funds`. Verify ledger sum still matches.
- Reserve + crash + restart → reaper releases after TTL.
- Confirm twice → second call returns same response, ledger has 1 row.
- Ledger sum matches balance after 10k random ops.

---

## 13. Code skeletons

### Reserve service (the conditional UPDATE)

```java
@Service
@RequiredArgsConstructor
public class ReservationService {

    private final WalletRepository wallets;
    private final ReservationRepository reservations;
    private final OutboxRepository outbox;
    private final Clock clock;

    @Transactional
    public Reservation reserve(long userId, ReserveRequest req) {
        // 1. Conditional debit-of-available
        int updated = wallets.tryReserve(userId, req.amount(), req.currency());
        if (updated == 0) {
            // either insufficient funds or wrong currency or frozen
            Wallet w = wallets.findById(userId)
                .orElseThrow(WalletNotFoundException::new);
            if (w.getStatus() == WalletStatus.FROZEN) throw new WalletFrozenException();
            if (!w.getCurrency().equals(req.currency()))
                throw new CurrencyMismatchException();
            throw new InsufficientFundsException();
        }

        // 2. Insert reservation (UNIQUE on refId catches duplicates)
        Reservation r = Reservation.builder()
                .id(UUID.randomUUID())
                .userId(userId)
                .amount(req.amount())
                .currency(req.currency())
                .status(ReservationStatus.PENDING)
                .referenceType(req.referenceType())
                .referenceId(req.referenceId())
                .createdAt(clock.instant())
                .expiresAt(clock.instant().plusSeconds(req.ttlSeconds()))
                .build();
        try {
            reservations.save(r);
        } catch (DataIntegrityViolationException dup) {
            // Already reserved — idempotent path. Roll back the wallet update too.
            // Since we're in a tx, throwing rolls everything back.
            // Instead, fetch and return the existing one — but we'd need a savepoint.
            // Cleaner: do the reservation insert FIRST, then the wallet update.
            throw dup;   // outer @Transactional rolls back; idempotency wrapper re-handles
        }

        // 3. Outbox event
        outbox.append("WALLET", String.valueOf(userId),
                "RESERVATION_REQUESTED", json(r));

        return r;
    }
}
```

> **Note for the interview:** the cleanest order is *reservation INSERT first
> with UNIQUE on `(refType, refId)`, then wallet UPDATE*, so the duplicate-key
> path doesn't roll back a successful debit. Mention this when discussing
> failure handling.

### Repository (the conditional update)

```java
public interface WalletRepository extends JpaRepository<Wallet, Long> {

    @Modifying
    @Query(value = """
        UPDATE wallet
           SET reserved = reserved + :amt,
               version  = version + 1,
               updated_at = now()
         WHERE user_id  = :userId
           AND currency = :ccy
           AND status   = 'ACTIVE'
           AND balance - reserved >= :amt
        """, nativeQuery = true)
    int tryReserve(@Param("userId") long userId,
                   @Param("amt") BigDecimal amount,
                   @Param("ccy") String currency);
}
```

### Confirm service

```java
@Service
@RequiredArgsConstructor
public class ConfirmService {

    private final ReservationRepository reservations;
    private final WalletRepository wallets;
    private final LedgerEntryRepository ledger;
    private final OutboxRepository outbox;
    private final Clock clock;

    @Transactional
    public ConfirmResult confirm(long userId, UUID reservationId) {
        Reservation r = reservations.lockPending(reservationId)
                .orElseThrow(ReservationNotFoundException::new);

        if (r.getStatus() != ReservationStatus.PENDING)
            throw new ReservationAlreadyTerminalException(r.getStatus());

        // Move reserved → debited
        int upd = wallets.confirmDebit(userId, r.getAmount());
        if (upd == 0) throw new IllegalStateException("invariant violation: confirm failed");

        // Append ledger; UNIQUE on (refType, refId, type) makes this idempotent
        Wallet w = wallets.findById(userId).orElseThrow();
        try {
            ledger.save(LedgerEntry.builder()
                    .userId(userId)
                    .type(LedgerType.BET_DEBIT)
                    .amount(r.getAmount().negate())
                    .currency(r.getCurrency())
                    .referenceType(r.getReferenceType())
                    .referenceId(r.getReferenceId())
                    .balanceAfter(w.getBalance())
                    .createdAt(clock.instant())
                    .build());
        } catch (DataIntegrityViolationException dup) {
            log.info("ledger row exists, treating as idempotent confirm res={}", reservationId);
        }

        r.setStatus(ReservationStatus.CONFIRMED);
        r.setCompletedAt(clock.instant());

        outbox.append("WALLET", String.valueOf(userId),
                "RESERVATION_CONFIRMED", json(r));

        return new ConfirmResult(r.getId(), w.getBalance());
    }
}
```

### Reservation repository

```java
public interface ReservationRepository extends JpaRepository<Reservation, UUID> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT r FROM Reservation r WHERE r.id = :id AND r.status = 'PENDING'")
    Optional<Reservation> lockPending(@Param("id") UUID id);

    @Query(value = """
        SELECT * FROM reservation
         WHERE status = 'PENDING' AND expires_at < now()
         ORDER BY expires_at
         LIMIT :n
         FOR UPDATE SKIP LOCKED
        """, nativeQuery = true)
    List<Reservation> lockExpired(@Param("n") int n);
}
```

### Reaper

```java
@Component
@RequiredArgsConstructor
public class ReservationReaper {

    private final ReservationRepository reservations;
    private final WalletRepository wallets;
    private final OutboxRepository outbox;
    private final Clock clock;

    @Scheduled(fixedDelay = 1000)
    public void sweep() {
        List<Reservation> batch = reservations.lockExpired(500);
        for (Reservation r : batch) expireOne(r);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    void expireOne(Reservation r) {
        wallets.releaseReserved(r.getUserId(), r.getAmount());
        r.setStatus(ReservationStatus.EXPIRED);
        r.setCompletedAt(clock.instant());
        outbox.append("WALLET", String.valueOf(r.getUserId()),
                "RESERVATION_EXPIRED", json(r));
    }
}
```

### Reconciliation worker

```java
@Component
@RequiredArgsConstructor
public class ReconciliationWorker {

    private final JdbcTemplate jdbc;
    private final AlertService alerts;

    @Scheduled(cron = "0 5 * * * *")  // every hour at :05
    public void check() {
        List<UserBalance> mismatches = jdbc.query("""
            SELECT w.user_id, w.balance,
                   COALESCE((SELECT SUM(amount) FROM ledger_entry l
                              WHERE l.user_id = w.user_id), 0) AS ledger_sum
              FROM wallet w
             WHERE w.balance <>
                   COALESCE((SELECT SUM(amount) FROM ledger_entry l
                              WHERE l.user_id = w.user_id), 0)
            """, (rs, i) -> new UserBalance(rs.getLong(1), rs.getBigDecimal(2), rs.getBigDecimal(3)));
        for (var m : mismatches) {
            jdbc.update("UPDATE wallet SET status='FROZEN' WHERE user_id=?", m.userId());
            alerts.criticalLedgerMismatch(m);
        }
    }
}
```

### Integration test (concurrent reserves)

```java
@Test
void onlyOneReservationWinsTheLastEuro() throws Exception {
    seedWallet(userId = 1L, balance = "5.00");
    int threads = 20;
    var pool = Executors.newFixedThreadPool(threads);
    var ok = new AtomicInteger();
    var fail = new AtomicInteger();
    var latch = new CountDownLatch(threads);

    for (int i = 0; i < threads; i++) {
        int idx = i;
        pool.submit(() -> {
            try {
                client.reserve(1L, "5.00", "EUR", "BET", "bet-" + idx, 30);
                ok.incrementAndGet();
            } catch (HttpClientErrorException.UnprocessableEntity e) {
                fail.incrementAndGet();
            } finally { latch.countDown(); }
        });
    }
    latch.await(10, SECONDS);

    assertThat(ok.get()).isEqualTo(1);
    assertThat(fail.get()).isEqualTo(19);
    assertThat(ledgerSum(1L)).isEqualByComparingTo("0.00");  // no confirms yet
    assertThat(walletReserved(1L)).isEqualByComparingTo("5.00");
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "It's the money authority for the platform. Every operation is one Postgres
> transaction with strong consistency. Two-phase reservation: callers
> `reserve` (which CAS-debits available balance), then either `confirm`
> (debit lands in ledger) or `release` (refund). A reaper picks up
> reservations that timed out so we don't leak locked funds. The ledger is
> append-only with a unique constraint per `(reference, type)` — that gives
> idempotent confirms even with retries. An hourly reconciliation job
> compares ledger sum to balance and freezes any wallet that diverges,
> because we never auto-correct money."

### 10-minute deep dive
1. State the invariants: balance ≥ 0, reserved ≤ balance, ledger sum = balance.
2. Show the schema. Highlight the `UNIQUE(reference_type, reference_id, type)`
   on ledger and `UNIQUE(reference_type, reference_id)` on reservation.
3. Walk through the conditional UPDATE — why it beats SELECT FOR UPDATE for
   throughput.
4. Confirm/release saga, with timeout reaper.
5. Reconciliation as the safety net.
6. Hot-row scaling — single user can be a hotspot, partition won't help; only
   per-user concurrency control or sub-accounting will.

### Tradeoffs
- **Pessimistic vs CAS**: chose CAS for throughput; pessimistic FOR UPDATE
  is simpler but serialises and risks deadlock under high concurrency.
- **Append-only ledger vs mutable balance row**: keep both. Mutable balance
  for fast reads, ledger for audit and reconciliation.
- **Outbox vs sync Kafka publish**: outbox always — money + event must be atomic.
- **Per-user shard**: spreads load across users but doesn't help a single
  high-frequency user. Acceptable tradeoff.

### Senior-level details
- "I'd insert the reservation row *before* the wallet UPDATE so a duplicate-key
  path never rolls back a successful debit."
- "Reaper TTL is short for live (30 s) and longer for pre-match (5 min) — pick
  per use case."
- "Reconciliation freezes, never repairs. Money repair is human."
- "Bonus money is a separate ledger column — never lets bonus debit a real
  balance, and bonus has wagering rules."

### Mistakes to avoid saying
- "We'll cache the balance and check it before debit" — no. The DB is the
  authority.
- "We'll use eventual consistency to keep it fast" — not for money.
- "Two-phase commit across services" — say two-phase reservation; XA is dead.
- Saying "we use Redis as the source of truth for balance" loses the room.

---

## 15. 15 hard interviewer questions

### Q1. A single user fires 200 reserves/sec. The wallet row becomes a hotspot. What do you do?
**A:** First confirm with metrics (lock waits, p99 latency on that user). Then: (a) throttle per user at the gateway (rare in betting; sportsbooks usually allow this); (b) split that user into sub-accounts (e.g. per market or per session) and merge daily; (c) move that single user to a dedicated shard. Don't try to make a single row faster — it's bound by Postgres's single-row write throughput (~5–10k/s). If product needs more, the design must change.

### Q2. Why CAS instead of `SELECT FOR UPDATE`?
**A:** One round-trip vs two; no row lock held across application logic; no deadlock risk because no read-then-write window. CAS returns "0 rows updated" which we treat as `insufficient_funds`. The downside is we lose the ability to inspect *why* (frozen vs insufficient) without a follow-up SELECT — small price.

### Q3. The reaper releases a reservation 5 ms before the bet service tries to confirm it. What happens?
**A:** Confirm finds the reservation in `EXPIRED` state, returns 409 `reservation_already_terminal`. Bet Service's saga compensates by voiding the bet (it was never officially placed — the reservation expired). User sees "Bet not accepted, please retry." The TTL must be sized larger than the bet placement P99 with margin. 30 s is typical for live; if your placement P99 is 200 ms, that's plenty.

### Q4. How do you make the confirm idempotent end-to-end?
**A:** Three layers. (1) `Idempotency-Key` from caller, served by the idempotency table. (2) Reservation status check: PENDING → CONFIRMED only once. (3) `UNIQUE(reference_type, reference_id, type)` on `ledger_entry` — a second insert raises duplicate-key, which the service treats as success. Even if all upper layers fail, the DB enforces single-debit.

### Q5. What if the ledger and balance diverge by a few cents?
**A:** Hourly reconciliation flags any divergence. Wallet auto-frozen. Incident opened. **Never** auto-correct — that hides bugs. Fix root cause first, then a human posts a manual `ADJUSTMENT` ledger entry with audit trail.

### Q6. Multi-currency: user has EUR and USD wallets. How do you ensure no cross-currency debit?
**A:** Wallet PK is `(user_id, currency)` — one row per currency. The conditional UPDATE filters on currency. The reservation table has its own currency column matched against the wallet's. FX conversion is a *separate* posted ledger pair: debit USD, credit EUR, with the rate snapshotted at conversion time.

### Q7. A confirm event is consumed twice by the downstream user-balance projection. What happens?
**A:** Projection consumer dedupes by `ledgerEntryId` (or `reservationId` + `type`). Standard `processed_events` table with PK on the event ID, INSERT-then-do-the-write, treat duplicate-key as already-processed.

### Q8. You're sharding by user_id. How do you handle deposits where the PSP webhook doesn't know the shard?
**A:** A thin routing layer ahead of the wallet service: lookup `user_id` from PSP customer ref, route to the right shard. Or use Citus where the router is built in. Either way, the shard key is in every query.

### Q9. The bet service crashed AFTER getting `reservationId` but BEFORE persisting it locally. What now?
**A:** The reservation is `PENDING` with a `referenceId` (= `betId`) but the bet table has no row. When the bet service comes up, the saga recovery scans for `PENDING` reservations whose corresponding bets don't exist and explicitly RELEASEs them (or waits for the reaper). This is exactly why the `referenceId` is the bet's `public_id` and `UNIQUE` — it's the join key for recovery.

### Q10. AML rule: any deposit > €10,000 must be held for review. Where does it live?
**A:** Not in the wallet's hot path. Cashier service evaluates deposit → if > threshold, deposit goes to a `pending_review` status, no ledger entry yet. Compliance officer approves → cashier posts a normal deposit. Wallet service stays simple. This isolation also helps when the rules change (they do, per jurisdiction).

### Q11. You have to process 1 billion ledger rows for end-of-month reporting. How?
**A:** Don't query the live OLTP. Stream `wallet.transaction.posted.v1` to BigQuery / ClickHouse / Snowflake. Daily snapshots of balance into `daily_balance_snapshot`. Reports run off the analytics store. The OLTP only ever serves the last few months' rows; older data is archived to cheaper storage with reduced indexes.

### Q12. Disaster: Postgres data corruption on one shard. Plan?
**A:** Failover to synchronous replica (RPO = 0 if synchronous; near-0 if async). If both lost: restore from latest base backup + WAL replay (PITR). Wallet enters read-only mode (no debits) until reconciliation against ledger backup confirms balances. Communicate to bet service: "wallet read-only, no new bets". This is acceptable degraded mode for ~30 minutes.

### Q13. Why is `ledger_entry` append-only? Couldn't you UPDATE for corrections?
**A:** Audit. Regulators (UKGC, MGA) require immutable transaction history. Corrections are *new* entries (`ADJUSTMENT` type) referencing the original. You can compute "current balance" as the sum, and "as-of any point in time" by filtering by `created_at` — that's huge for disputes.

### Q14. Confirm and release race against each other for the same reservation. Both arrive in the same millisecond. What gives?
**A:** Pessimistic lock on the reservation row (`lockPending` with `FOR UPDATE`). First to acquire moves it from PENDING to its target state. Second sees it's no longer PENDING and returns `reservation_already_terminal`. The caller of the loser must accept that — typically the saga handles "already-confirmed" as success and "already-released" as failure-to-place.

### Q15. How do you scale reads (balance display) without straining the primary?
**A:** Three tiers. (1) Redis cache for the *available* balance, TTL 60 s, invalidated on any wallet event. (2) Read replica for long-tail history queries. (3) BigQuery/ClickHouse for analytics. Critical: writes always hit the primary, balance display tolerates 60 s staleness — explicit product decision.

---

### Quick recall card

```
TX MODEL   one Postgres tx per op, CAS for reserve, UNIQUE-on-ledger for confirm
SAGA       2-phase: reserve → confirm/release; reaper expires PENDING
INVARIANTS balance ≥ 0,  reserved ≤ balance,  sum(ledger) = balance
EVENTS     wallet.reservation.* keyed by userId
SAFETY     hourly reconciliation, freeze on mismatch
HOT ROW    can't shard one user; throttle, sub-account, or accept the limit
```
