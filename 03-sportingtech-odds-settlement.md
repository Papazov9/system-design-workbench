# 03 — Sportingtech: Odds Update + Event Settlement

Two tightly-coupled subsystems treated as one because they share data and lifecycle:
- **Odds Update**: ingest live prices from providers, push to placement-side cache, emit events.
- **Settlement**: when an event finishes, determine the result, settle every affected bet, credit payouts.

## 1. Business explanation

### Odds update
Sportradar / Betgenius / IMG push **thousands of price changes per second** during
big matches. Every change must reach the bet placement path within ~50 ms or
players bet on stale prices and the book is exposed.

### Settlement
When the final whistle blows (or, more precisely, when the official feed sends
`event.settled` with results), the platform must:
- Identify every bet leg involving that event.
- Resolve each leg as WON / LOST / VOID per market rules.
- Compute final bet outcomes (especially for accumulators).
- Credit payouts to wallets atomically.
- Emit downstream events for accounting, customer notifications, BI.

A correct settlement is a **legal obligation**. Wrong settlement = manual
ticket per affected user + reputational damage + regulatory complaint.

### What goes wrong in production
- **Odds spike floods the broker** — provider sends 100k/s during a derby; consumer lag balloons; cache stale.
- **Bad result from provider** — corrected later. Need to re-settle.
- **Void rule** — match abandoned, every bet involving it must be voided & refunded.
- **Race**: settlement runs while user is mid-cashout.
- **Late bet leak**: bet placed at 89:59, event ends at 90:00 — was it accepted?

---

## 2. Functional requirements

**Odds**
- Consume provider feed (Sportradar UOF / Betgenius / IMG) — usually proprietary protocols (AMQP/WebSocket).
- Normalise into internal model.
- Persist per-event/market/selection price history (audit).
- Update Redis cache.
- Emit `odds.changed.v1` events.
- Suspend / resume markets on provider signal.

**Settlement**
- Listen for `event.settled` from feed.
- Pull all bet legs for the event.
- Apply market rules (1X2, handicap, BTTS, accumulator, etc.).
- For accumulators: leg outcomes combine; one LOST → bet LOST; all WON → payout = stake × total_odds; any VOID → recompute total_odds.
- Trigger wallet credit for winners.
- Emit per-bet settlement events.
- Handle re-settlement (provider corrections).

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Odds throughput** | 50k updates/sec sustained, 200k/sec peak |
| **Odds end-to-end latency** | provider→Redis < 50 ms p99 |
| **Settlement throughput** | 100k bets settled in 60 s (e.g. big match end) |
| **Settlement consistency** | Strong: every winning bet credits exactly once |
| **Replayability** | Full odds history retained 1+ years (regulatory, dispute) |
| **Resettlement** | Must support correction without inconsistency |
| **Audit** | Each bet settlement traceable to (event result, market rule version, leg odds version) |

---

## 4. High-level architecture

- **Odds Ingestor** (Spring Boot consumer) — talks provider protocol, normalises.
- **Odds Service** — REST API for current/historical prices.
- **Postgres** for `odds_history`, `event`, `market`, `selection`, `event_result`.
- **Redis** for current-price cache (read-side).
- **Settlement Service** — Spring Boot, consumes `event.settled`.
- **Settlement Worker** — partitioned consumer, per-event work distribution.
- **Kafka** — `odds.changed.v1`, `event.suspended.v1`, `event.settled.v1`, `bets.settled.v1`, `wallet.credit.requested.v1`.
- **Wallet Service** — see system 02.
- **Outbox** in both Odds and Settlement services.

---

## 5. ASCII architecture diagram

```
   ┌────────────┐   provider proto    ┌─────────────────┐
   │ Sportradar │────────────────────▶│ Odds Ingestor   │
   └────────────┘                     │ (Spring)        │
                                      └────┬────────┬───┘
                                           │        │
                              ┌────────────┘        │
                              ▼                     ▼
                       ┌──────────────┐      ┌─────────────┐
                       │ Postgres     │      │ Redis       │
                       │ odds_history │      │ current     │
                       │ event_result │      │ price cache │
                       └──────┬───────┘      └─────────────┘
                              │
                              ▼ (outbox publisher)
                       ┌──────────────┐
                       │   KAFKA      │  odds.changed.v1
                       │              │  event.suspended.v1
                       │              │  event.settled.v1
                       └──┬─────┬─────┘
                          │     │
           ┌──────────────┘     └─────────────────┐
           ▼                                      ▼
   ┌───────────────┐                      ┌──────────────────┐
   │ Bet Service   │                      │ Settlement Svc   │
   │ (cache update)│                      │ (consumes        │
   └───────────────┘                      │  event.settled)  │
                                          └────────┬─────────┘
                                                   │
                                          ┌────────▼─────────┐
                                          │ Settlement       │
                                          │ Worker pool      │
                                          └────┬───────┬─────┘
                                               │       │
                                       ┌───────▼───┐   │
                                       │ Postgres  │   │
                                       │ bet,leg   │   │
                                       │ settlement│   │
                                       └───────────┘   │
                                                       ▼
                                               ┌────────────────┐
                                               │ Wallet Svc     │
                                               │ (credit win)   │
                                               └────────────────┘
```

---

## 6. Component-by-component

### Odds Ingestor
Owns the provider connection (long-lived AMQP/WebSocket). Single primary +
hot standby (provider sessions are sticky). Normalises proprietary payloads
into internal `OddsChange` records. Writes Postgres `odds_history` (insert
only) and emits `odds.changed.v1` via outbox. **Critical**: writes DB *before*
publishing — DB is source of truth, cache is derived.

### Odds Cache (Redis)
Cluster mode, sharded by `eventId`. Key:
`odds:{eventId}:{marketId}:{selectionId}` → `{price, version, suspended, ts}`.
Bet Service reads this on every placement. TTL 60 s safety net.

### Settlement Service
Consumes `event.settled.v1`. For each event, fans out work to settlement workers
keyed by `betId`. Each worker is idempotent (UNIQUE on `bet_settlement` table).

### Wallet credit
Settlement *does not* directly write to wallet. It posts a credit request via
the wallet API (idempotency key = `betId-credit`). Wallet posts the ledger
entry idempotently.

### Audit
Per-bet settlement record stores: event_result, market_rule_version,
odds_versions per leg, computed payout, ledger_entry_id. Mirrored to
`audit.bet.settlement.v1` topic, S3-archived.

---

## 7. Data model

```sql
CREATE TABLE event (
    id            BIGINT PRIMARY KEY,
    sport_id      INT NOT NULL,
    competition_id INT NOT NULL,
    starts_at     TIMESTAMPTZ NOT NULL,
    status        VARCHAR(16) NOT NULL,   -- SCHEDULED/LIVE/FINISHED/SETTLED/VOIDED
    settled_at    TIMESTAMPTZ,
    provider_id   VARCHAR(64) NOT NULL UNIQUE
);
CREATE INDEX idx_event_status_starts ON event(status, starts_at);

CREATE TABLE market (
    id            BIGINT PRIMARY KEY,
    event_id      BIGINT NOT NULL REFERENCES event(id),
    market_type   VARCHAR(64) NOT NULL,   -- 1X2 / OVER_UNDER / BTTS / HANDICAP / ...
    rule_version  INT NOT NULL,           -- which version of settlement rules
    status        VARCHAR(16) NOT NULL    -- OPEN/SUSPENDED/SETTLED/VOIDED
);
CREATE INDEX idx_market_event ON market(event_id);

CREATE TABLE selection (
    id            BIGINT PRIMARY KEY,
    market_id     BIGINT NOT NULL REFERENCES market(id),
    label         VARCHAR(64) NOT NULL    -- HOME/DRAW/AWAY/OVER_2.5/...
);

-- Append-only price history
CREATE TABLE odds_history (
    id            BIGSERIAL PRIMARY KEY,
    event_id      BIGINT NOT NULL,
    market_id     BIGINT NOT NULL,
    selection_id  BIGINT NOT NULL,
    price         NUMERIC(18,6) NOT NULL,
    version       BIGINT NOT NULL,        -- monotonically increasing per selection
    suspended     BOOLEAN NOT NULL DEFAULT false,
    received_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    provider_msg_id VARCHAR(64),
    UNIQUE(selection_id, version)
);
CREATE INDEX idx_odds_event_recv ON odds_history(event_id, received_at);

CREATE TABLE event_result (
    event_id      BIGINT PRIMARY KEY REFERENCES event(id),
    home_score    INT,
    away_score    INT,
    additional    JSONB,                  -- corners, cards, btts, etc.
    settled_at    TIMESTAMPTZ NOT NULL,
    provider_msg_id VARCHAR(64) NOT NULL,
    rule_version  INT NOT NULL
);

-- One row per bet that has been processed for settlement
CREATE TABLE bet_settlement (
    bet_id        BIGINT PRIMARY KEY REFERENCES bet(id),
    outcome       VARCHAR(16) NOT NULL,   -- WON/LOST/VOID/CASHED_OUT
    payout        NUMERIC(18,4) NOT NULL,
    settled_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    settlement_run_id UUID NOT NULL,      -- which run produced this (for resettlement audit)
    rule_version  INT NOT NULL
);
CREATE INDEX idx_bet_settlement_run ON bet_settlement(settlement_run_id);
```

### Constraints
- `UNIQUE(selection_id, version)` — odds versions are gap-free, monotonic.
- `bet_settlement.bet_id` is PK — guarantees one settlement record per bet.
- `event_result.event_id` PK — one canonical result; corrections increment a
  `correction_seq` and create a NEW result row in a `event_result_history`
  table (not shown).

### Transaction boundaries
- **Per-bet settlement**: one tx — INSERT `bet_settlement`, UPDATE `bet.status`, INSERT outbox `BET_SETTLED`.
- Wallet credit is a separate idempotent call; not in the same transaction.

---

## 8. API design

### Internal (admin) — manually settle
```
POST /v1/admin/events/{eventId}/settle
Body: { "homeScore":2, "awayScore":1, "additional":{"btts":true} }
Headers: Idempotency-Key: <uuid>
```

### Internal (admin) — void event (match abandoned)
```
POST /v1/admin/events/{eventId}/void
Body: { "reason":"ABANDONED_AT_HALF_TIME" }
```

### Internal — re-settle (provider correction)
```
POST /v1/admin/events/{eventId}/resettle
Body: { "homeScore":3, "awayScore":1, "reason":"PROVIDER_CORRECTION_TICKET_44291" }
```

### Public — get current odds
```
GET /v1/events/{eventId}/odds
→ { "marketId":1, "selections":[{"id":17,"price":2.10,"version":99812345,"suspended":false}] }
```

### Errors
| HTTP | code | when |
|------|------|------|
| 409  | `event_already_settled` | duplicate settle without resettle flag |
| 409  | `outdated_correction` | correction older than current result |
| 422  | `incomplete_result` | missing required field for market rules |

---

## 9. Event design

| Topic | Key | Schema |
|-------|-----|--------|
| `odds.changed.v1` | `eventId` | `{eventId, marketId, selectionId, price, version, suspended, ts}` |
| `event.suspended.v1` | `eventId` | `{eventId, marketIds[], reason, ts}` |
| `event.resumed.v1` | `eventId` | `{eventId, marketIds[], ts}` |
| `event.settled.v1` | `eventId` | `{eventId, result, ruleVersion, providerMsgId, ts}` |
| `event.voided.v1` | `eventId` | `{eventId, reason, ts}` |
| `bets.settled.v1` | `userId` | `{betId, userId, outcome, payout, runId, settledAt}` |
| `wallet.credit.requested.v1` | `userId` | `{betId, userId, amount, currency}` |
| `audit.bet.settlement.v1` | `betId` | full settlement record |

### Partitioning
- `odds.changed.v1` keyed by `eventId` — preserves per-event order; downstream consumers get linear updates.
- `event.settled.v1` keyed by `eventId` — single consumer per event so settlement runs serially per event.
- `bets.settled.v1` keyed by `userId` — user's UI projection sees ordered settlements.

### Retry
Settlement consumers must be idempotent (PK on `bet_settlement.bet_id`).
Standard tiered retry topics. Failures after retry exhaustion → DLQ + critical
alert (settlement gaps are P1).

---

## 10. Consistency strategy

| Boundary | Guarantee |
|----------|-----------|
| Per-bet settlement (`bet_settlement` insert + outbox) | Strong (one tx) |
| Settlement → wallet credit | Eventual via idempotent API call; UNIQUE on ledger ensures single credit |
| Odds DB write → Redis cache | Eventual (via Kafka), 50 ms p99 |
| Event result → all bets settled | Eventual within 60 s for typical match; SLA per market |
| Resettlement | Strong: must observe latest `event_result` version |

### Resettlement design — the hard part
Provider issues a correction ("home goal at 89' was actually offside, score 1-1
not 2-1"). Process:
1. Insert new `event_result_history` row with `correction_seq+1`.
2. Update `event_result` to point at the latest.
3. Trigger a **resettlement run** with a fresh `runId`.
4. Each bet involving the event is re-evaluated. If outcome changed:
   - WON → LOST: claw back the payout (wallet adjustment, customer notice).
   - LOST → WON: post the payout.
   - WON → bigger WON or smaller WON: post the delta.
5. Each delta is a *new* ledger entry (`type=SETTLEMENT_CORRECTION`, signed).
   Original entries are untouched (append-only ledger, foundations §1).
6. Customer notification mandatory for any clawback.

Idempotency for resettlement: `bet_settlement` row updated with new `runId`;
the *delta* between the previous settlement and the new one is what flows to
the wallet, idempotency-keyed by `runId+betId`.

---

## 11. Failure scenarios

| Scenario | Design response |
|----------|-----------------|
| Provider feed dies | Heartbeat alert; markets auto-suspended after 30 s gap. |
| Two ingestor instances both publish | Use `provider_msg_id` UNIQUE in `odds_history` — duplicate insert ignored. Active/standby with leader election (Zookeeper / etcd / Postgres advisory lock). |
| Settlement crashes mid-event | Worker checkpoints offset only after `bet_settlement` insert. Restart resumes from last checkpoint; PK guard prevents double-settle. |
| Wallet credit times out for one bet | Retry with backoff; idempotency key = `betId-credit`. After max retries → DLQ + alert; bet remains `SETTLED` in our DB but unpaid until manual replay. |
| Provider sends correction after we've already paid out | Resettlement flow above. |
| Massive event end (Champions League final): 200k bets to settle in 30 s | Partition consumers; worker pool sized by `event.settled.v1` partition count; each worker processes thousands of bets/sec via batch inserts. |
| Cache (Redis) drops some keys | TTL safety net + Bet Service falls back to Postgres `odds_history` for the latest version. |
| Odds Ingestor leader fails | Standby acquires advisory lock, opens new provider session (provider supports re-subscription with offset). |
| Bet leg references deleted market (stale data) | Settlement marks leg `VOID`, refunds pro-rata stake. Should be impossible if FKs are intact. |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.sportingtech.odds
├── ingestor
│   ├── ProviderClient.java          (Sportradar UOF wrapper)
│   ├── OddsNormaliser.java
│   ├── OddsIngestService.java
│   └── LeaderElection.java
├── api
│   ├── OddsController.java
│   └── EventResultController.java
├── service
│   ├── OddsService.java
│   └── EventResultService.java
├── repository / domain / infra ...

com.sportingtech.settlement
├── api/AdminSettlementController.java
├── service
│   ├── SettlementOrchestrator.java
│   ├── BetSettlementCalculator.java
│   ├── ResettlementService.java
│   └── PayoutClient.java            (calls wallet)
├── domain/Outcome.java
├── repository/...
├── infra/kafka/EventSettledListener.java
└── infra/kafka/BetSettlementListener.java
```

### Tests
- Property test: 1000 random match outcomes × all market types → settlement is deterministic.
- Resettlement test: WON → LOST clawback produces correct ledger entries.
- Concurrency test: settle 10k bets in parallel, exactly one ledger credit per winner.
- Provider correction with race against active cashout — cashout wins if it landed first.

---

## 13. Code skeletons

### Odds normaliser

```java
@Component
@RequiredArgsConstructor
public class OddsIngestService {

    private final OddsHistoryRepository history;
    private final OutboxRepository outbox;
    private final Clock clock;

    @Transactional
    public void ingest(OddsChange change) {
        try {
            history.save(OddsHistory.builder()
                    .eventId(change.eventId())
                    .marketId(change.marketId())
                    .selectionId(change.selectionId())
                    .price(change.price())
                    .version(change.version())
                    .suspended(change.suspended())
                    .receivedAt(clock.instant())
                    .providerMsgId(change.providerMsgId())
                    .build());
        } catch (DataIntegrityViolationException dup) {
            // (selection_id, version) unique — duplicate, skip
            return;
        }
        outbox.append("ODDS", change.eventId().toString(),
                "ODDS_CHANGED", json(change));
    }
}
```

### Settlement calculator (1X2 example)

```java
@Component
public class BetSettlementCalculator {

    public Outcome resolveLeg(BetLeg leg, EventResult result, Market market) {
        return switch (market.getMarketType()) {
            case "1X2" -> resolve1X2(leg, result);
            case "OVER_UNDER_2_5" -> resolveOverUnder(leg, result, BigDecimal.valueOf(2.5));
            case "BTTS" -> resolveBtts(leg, result);
            default -> throw new UnsupportedMarketException(market.getMarketType());
        };
    }

    private Outcome resolve1X2(BetLeg leg, EventResult r) {
        String winner = r.homeScore() > r.awayScore() ? "HOME"
                      : r.homeScore() < r.awayScore() ? "AWAY"
                      : "DRAW";
        Selection s = leg.getSelection();   // already loaded
        return s.getLabel().equals(winner) ? Outcome.WON : Outcome.LOST;
    }

    public BetOutcome resolveBet(Bet bet, Map<Long, EventResult> resultByEventId,
                                  Map<Long, Market> marketById) {
        boolean anyVoid = false;
        BigDecimal effectiveOdds = BigDecimal.ONE;
        for (BetLeg leg : bet.getLegs()) {
            EventResult r = resultByEventId.get(leg.getEventId());
            Market m = marketById.get(leg.getMarketId());
            Outcome legOutcome = resolveLeg(leg, r, m);
            if (legOutcome == Outcome.LOST) {
                return new BetOutcome(Outcome.LOST, BigDecimal.ZERO);
            }
            if (legOutcome == Outcome.VOID) {
                anyVoid = true;
                continue;   // void leg counts as 1.0 — odds removed
            }
            effectiveOdds = effectiveOdds.multiply(leg.getOddsPrice());
        }
        BigDecimal payout = bet.getStakeAmount().multiply(effectiveOdds);
        return new BetOutcome(Outcome.WON, payout);
    }
}
```

### Settlement orchestrator (consumes event.settled)

```java
@Component
@RequiredArgsConstructor
public class EventSettledListener {

    private final SettlementOrchestrator orchestrator;

    @KafkaListener(topics = "event.settled.v1",
                   concurrency = "8",
                   containerFactory = "settlementContainerFactory")
    public void onEventSettled(ConsumerRecord<String, EventSettled> rec, Acknowledgment ack) {
        orchestrator.settleEvent(rec.value(), UUID.randomUUID());
        ack.acknowledge();
    }
}

@Service
@RequiredArgsConstructor
public class SettlementOrchestrator {

    private final BetRepository bets;
    private final BetSettlementRepository settlements;
    private final BetSettlementCalculator calc;
    private final PayoutClient payouts;
    private final OutboxRepository outbox;

    public void settleEvent(EventSettled e, UUID runId) {
        // page through bets to avoid huge tx
        long lastId = 0;
        while (true) {
            List<Bet> page = bets.pageOpenBetsForEvent(e.eventId(), lastId, 500);
            if (page.isEmpty()) break;
            for (Bet bet : page) settleOne(bet, e, runId);
            lastId = page.get(page.size() - 1).getId();
        }
    }

    @Transactional
    void settleOne(Bet bet, EventSettled e, UUID runId) {
        if (settlements.existsById(bet.getId())) return;   // idempotent

        var resultMap = Map.of(e.eventId(), e.result());
        var marketMap = bet.getLegs().stream()
                .collect(Collectors.toMap(BetLeg::getMarketId, l -> l.getMarket()));

        BetOutcome outcome = calc.resolveBet(bet, resultMap, marketMap);

        settlements.save(BetSettlement.builder()
                .betId(bet.getId())
                .outcome(outcome.outcome())
                .payout(outcome.payout())
                .settlementRunId(runId)
                .ruleVersion(e.ruleVersion())
                .build());

        bet.setStatus(BetStatus.SETTLED);

        outbox.append("BET", bet.getPublicId().toString(),
                "BET_SETTLED", json(bet, outcome, runId));

        if (outcome.outcome() == Outcome.WON) {
            outbox.append("WALLET", String.valueOf(bet.getUserId()),
                    "CREDIT_REQUESTED",
                    json(new CreditRequest(bet.getUserId(), bet.getId(), outcome.payout())));
        }
    }
}
```

### Wallet credit consumer (in wallet service)

```java
@KafkaListener(topics = "wallet.credit.requested.v1", concurrency = "16")
public void onCredit(CreditRequest req, Acknowledgment ack) {
    walletCreditService.credit(req.userId(), req.betId(), req.amount());
    ack.acknowledge();
}

@Transactional
public void credit(long userId, long betId, BigDecimal amount) {
    try {
        ledger.save(LedgerEntry.builder()
            .userId(userId).type(LedgerType.BET_CREDIT)
            .amount(amount).referenceType("BET").referenceId(String.valueOf(betId))
            .build());
        wallets.addBalance(userId, amount);
    } catch (DataIntegrityViolationException dup) {
        // already credited (UNIQUE on ledger reference) — idempotent
    }
}
```

### Resettlement service

```java
@Service
@RequiredArgsConstructor
public class ResettlementService {

    private final BetRepository bets;
    private final BetSettlementRepository settlements;
    private final BetSettlementCalculator calc;
    private final OutboxRepository outbox;

    public void resettle(long eventId, EventResult newResult, UUID runId) {
        long lastId = 0;
        while (true) {
            List<Bet> page = bets.pageBetsForEvent(eventId, lastId, 500);
            if (page.isEmpty()) break;
            for (Bet bet : page) resettleOne(bet, newResult, runId);
            lastId = page.get(page.size() - 1).getId();
        }
    }

    @Transactional
    void resettleOne(Bet bet, EventResult r, UUID runId) {
        BetSettlement existing = settlements.findById(bet.getId()).orElse(null);
        if (existing != null && existing.getSettlementRunId().equals(runId)) return; // already done

        BetOutcome before = existing == null
                ? new BetOutcome(Outcome.LOST, BigDecimal.ZERO)
                : new BetOutcome(existing.getOutcome(), existing.getPayout());
        BetOutcome after  = calc.resolveBet(bet, Map.of(r.eventId(), r), marketMap(bet));

        BigDecimal delta = after.payout().subtract(before.payout());
        if (delta.signum() == 0 && before.outcome() == after.outcome()) {
            // no change; just stamp the runId
            if (existing != null) existing.setSettlementRunId(runId);
            return;
        }

        // Replace the settlement row
        settlements.save(BetSettlement.builder()
                .betId(bet.getId()).outcome(after.outcome()).payout(after.payout())
                .settlementRunId(runId).ruleVersion(r.ruleVersion()).build());

        // Post delta to wallet (idempotency key = runId-betId)
        if (delta.signum() != 0) {
            outbox.append("WALLET", String.valueOf(bet.getUserId()),
                    delta.signum() > 0 ? "CREDIT_REQUESTED" : "DEBIT_REQUESTED",
                    json(new AdjustmentRequest(bet.getUserId(), bet.getId(), delta.abs(), runId)));
        }

        outbox.append("BET", bet.getPublicId().toString(),
                "BET_RESETTLED", json(bet, before, after, runId));
    }
}
```

### Integration test (settlement determinism)

```java
@Test
void settlesAccumulatorsCorrectly() {
    // ARRANGE
    var event1 = createSettledEvent(1L, home=2, away=1);
    var event2 = createSettledEvent(2L, home=0, away=0);
    var bet = placeAcca(userId=1L, stake=BigDecimal.TEN, legs=List.of(
        leg(event1.id, market="1X2", selection="HOME", odds=BigDecimal.valueOf(1.8)),
        leg(event2.id, market="BTTS", selection="NO",  odds=BigDecimal.valueOf(1.5))
    ));

    // ACT
    orchestrator.settleEvent(event1.toSettled(), UUID.randomUUID());
    orchestrator.settleEvent(event2.toSettled(), UUID.randomUUID());

    // ASSERT
    var settlement = settlements.findById(bet.id).orElseThrow();
    assertThat(settlement.getOutcome()).isEqualTo(Outcome.WON);
    assertThat(settlement.getPayout())
        .isEqualByComparingTo("27.00");   // 10 × 1.8 × 1.5
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "Two coupled subsystems. Odds: a leader-elected ingestor consumes the
> provider feed, writes append-only history to Postgres, publishes to a
> Kafka topic keyed by `eventId` so per-event order is preserved, and a
> consumer warms a Redis cache keyed the same way. End-to-end latency under
> 50 ms. Settlement: triggered by `event.settled.v1`, fans out per-bet work
> through a worker pool. Each bet settlement is a single Postgres tx with
> the bet ID as PK on `bet_settlement` — that's the idempotency anchor.
> Payouts go to wallet via idempotent credit calls. Resettlement (provider
> corrections) computes deltas, never mutates ledger, and produces a new
> settlement run row for audit."

### 10-minute deep dive
1. The two-subsystem framing.
2. Odds path: provider → ingestor → DB → outbox → Kafka → cache.
3. Why `eventId` as the partition key both ways.
4. Settlement: bet-level idempotency via PK; wallet-credit idempotency via
   UNIQUE on ledger reference.
5. Resettlement as the hardest case — show the delta-posting model and append-only ledger.
6. Failure modes — provider silence, partial settlement, late corrections.

### Tradeoffs
- **Active/passive ingestor vs active/active**: passive is simpler and avoids dedup complexity. Acceptable if failover < 5 s.
- **Per-bet tx vs batch tx**: per-bet keeps locks short; batch is faster but multiplies failure blast radius. Per-bet wins for settlement.
- **Cache as derivative**: never the source of truth. Slower reads if cache fails, but never wrong.
- **Resettlement deltas vs full reposts**: deltas are smaller and reversible; full reposts double-count.

### Senior-level details
- "Odds versions are gap-free — that lets bet placement assert the *exact*
  price by version, and lets us replay the full history."
- "Settlement worker count is a function of `event.settled.v1` partition count
  — if I want more parallelism for big events, I bump partitions before the season."
- "Resettlement is the failure case the system is most often built wrong for.
  The discipline is: append, don't update; deltas, not reposts."
- "Bet placement validates against a versioned price; settlement uses the rule
  version live at settle time. That tuple — odds version + rule version — is
  what reproducibility requires."

### Mistakes to avoid saying
- "We just settle by running an UPDATE on bets." → ignores idempotency.
- "Resettle by deleting old payouts and reposting." → destroys audit.
- "The cache is the source of truth." → catastrophic.
- "We use exactly-once Kafka so duplicates can't happen." → lazy and wrong.

---

## 15. 15 hard interviewer questions

### Q1. The provider sends 200k odds updates/sec. Where's the bottleneck?
**A:** Three places. (a) The single ingestor connection — the protocol is sticky, so we shard by *competition* across multiple provider sessions if the contract permits. (b) Postgres write throughput on `odds_history` — partition the table by `event_id % N` and write batched inserts. (c) Kafka — partition `odds.changed.v1` widely (e.g. 64 partitions) keyed by eventId.

### Q2. Two ingestor instances accidentally run active. What protects us?
**A:** Postgres advisory lock acts as the leader gate (`pg_try_advisory_lock(<ingestor-id>)`). Even if both started consuming, the `UNIQUE(provider_msg_id)` and `UNIQUE(selection_id, version)` constraints prevent duplicate inserts. The Kafka publish is via outbox — duplicate outbox rows are prevented because the upstream INSERT failed.

### Q3. A provider sends a correction 6 hours after settlement. We've already paid out €50,000 in wins. Walk me through the resettlement.
**A:** Trigger `resettle(eventId, newResult, runId)`. For every bet involving the event, recompute outcome with the new result. Post the *delta* to wallet — winners whose payout shrinks get a debit (clawback), losers who became winners get a credit. Customers must be notified of any clawback — typically email + UI banner. Audit trail: new `bet_settlement` row with same `betId` PK (overwritten? no — the PK forces it; we'd model `bet_settlement_history` instead and let `bet_settlement` track the latest). The append-only ledger means original entries stay; only new SETTLEMENT_CORRECTION entries are added.

### Q4. The cache and the DB disagree on the current price. Which wins?
**A:** DB always wins for write-time decisions (settlement, bet acceptance). Cache is read-side only. Bet placement reads cache for speed but writes use the request's `oddsVersion` and verify against authoritative `odds_history`. If the cache is wrong (lag), the version mismatch fails the placement — safe.

### Q5. How do you settle an accumulator where one leg's event is voided?
**A:** Void leg's odds become 1.0 — effectively removed from the multiplier. Recompute total odds with the remaining legs. If all other legs WON, payout = stake × reduced_odds. If any other leg LOST, the bet is still LOST. Critical: the rule must be the same as what the customer agreed to at placement time — so `rule_version` is stamped at placement and reused at settlement.

### Q6. We rolled out a new market type and a code bug mis-settled 1000 bets WON instead of LOST. How do you recover?
**A:** Pull the affected bets by `(market_type='X', settlement_run_id=...)`. Cut a new resettlement run with the corrected logic (rule_version+1). The delta posting subtracts the wrongly-credited payouts; clawback. Customers notified. Open incident, add a regression test pinning the corrected outcome, deploy the fix.

### Q7. The wallet credit consumer falls behind during a Champions League final. 50k payouts queued. What's the user experience?
**A:** Bet status is `SETTLED` immediately in the bet projection (UI says "WON €X"). The actual balance update lags by Kafka consumer lag — could be 30–60 s under peak. Mitigation: scale the credit consumer (more consumers, more partitions). Long-term: pre-warm the wallet service before scheduled big events.

### Q8. A bet was placed at 89:59 with 10s lag in the odds feed; the goal happened at 89:55 but only landed in the cache at 90:02. Did we accept a "free" bet?
**A:** Possibly. Defences: (a) provider's `event.suspended` arrives the moment of the goal — if our suspension is faster than the placement window, we suspend. (b) Bet placement validates `oddsVersion` — but if the cache hadn't updated, we don't notice. (c) Last line: **bet acceptance window cutoff** — for the last 60 s of stoppage time, the bet service can require a fresh re-fetch of odds from DB (tighter loop, slower), or refuse altogether on configured "high-risk" markets.

### Q9. Why is `event_result` PK on `event_id` but corrections need history?
**A:** `event_result` holds the *current* canonical result for fast joins. `event_result_history` stores every version with `correction_seq`. Settlements reference both — the `bet_settlement.rule_version` plus pulling the right `event_result_history` row for that run reproduces the exact decision.

### Q10. Two settlement workers process the same bet (consumer rebalance). What protects?
**A:** `bet_settlement.bet_id` is PK. Second insert raises `DataIntegrityViolationException`. Service swallows it — already settled. The wallet credit outbox row was either inserted in run #1 (so it'll publish) or rolls back if run #2 was the first to commit.

### Q11. How do you size Kafka partitions for `event.settled.v1`?
**A:** Driven by parallelism we want during a big match-end window. If 200k bets must settle in 60 s and one consumer thread settles ~500 bets/sec, we need 200 settler threads. With Spring Kafka concurrency 8 per consumer and 25 consumer instances → 25 partitions. Round up to 32 for headroom. Note: partition count is hard to change — overprovision once.

### Q12. The Settlement Service has a memory leak and OOMs every 4 hours during high traffic. How would you debug?
**A:** Heap dump with `-XX:HeapDumpOnOutOfMemoryError`, analyse with Eclipse MAT. Likely culprits in this design: per-event in-memory state (e.g. resolved markets cached without bound), Kafka batch iterator retention, JPA L1 cache holding entities across worker iterations (clear `entityManager.clear()` between batches). Mitigation: paged queries (already in the design), explicit `@Modifying @Query` to avoid hydrating entities, JVM `-XX:MaxRAMPercentage=75` and a short OOMKill+restart loop with k8s liveness.

### Q13. A regulator audits one specific bet from 2 years ago and demands proof of price + result + payout. What artefacts do you produce?
**A:** (a) `bet_leg.odds_version` → `odds_history` row with the exact price at placement time. (b) `event_result_history` rows showing what result was used at each settlement run. (c) `bet_settlement` + `bet_settlement_history` showing each decision and ruleVersion. (d) `ledger_entry` rows for original credit and any corrections. (e) S3-archived `audit.bet.*` topics for the original immutable trail. End-to-end reconstructible.

### Q14. Why does the settlement service post a wallet credit *via outbox event* instead of calling the wallet API directly?
**A:** Atomicity. The bet settlement and the credit instruction are committed in the same DB tx via the outbox. If we called the wallet API mid-tx, a failure could leave a settlement marked DONE without a payout, or a payout posted but settlement uncommitted. Outbox-then-publish-then-consume gives us at-least-once delivery, and the wallet's UNIQUE on ledger reference makes consumption idempotent.

### Q15. A new sport (Esports) has a totally different result schema. How does the system absorb it?
**A:** Three changes. (a) New `market_type` constants and matching `BetSettlementCalculator` strategies (Strategy pattern keyed by market type). (b) `event_result.additional` JSONB already accommodates arbitrary fields — no schema migration. (c) `rule_version` increments. Existing bets unaffected because they reference their original rule_version. Backwards compatibility guaranteed.

---

### Quick recall card

```
ODDS PATH      provider → ingestor → odds_history (DB) → outbox → Kafka → Redis cache
SETTLE PATH    event.settled → orchestrator → page bets → per-bet tx (PK = idem)
PAYOUT         outbox → kafka → wallet credit (UNIQUE on ledger ref)
RESETTLE       new run, post deltas, append-only ledger, customer notice
PARTITIONS     odds.* by eventId, bets.settled by userId
SAFETY         odds_version + rule_version → full reproducibility
```
