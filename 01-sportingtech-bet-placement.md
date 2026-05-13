# 01 — Sportingtech: Real-Time Bet Placement

## 1. Business explanation

A bet placement system is the **front door of a sportsbook**. A user taps
"Place bet €10 on Arsenal to win @ 2.10". The system must:

- Validate the user can bet (KYC, self-exclusion, jurisdiction).
- Validate the **odds are still 2.10** (they change in milliseconds).
- Validate the event is still open (not started / suspended).
- Reserve €10 from the wallet.
- Persist the bet with a unique ID.
- Confirm to the user, ideally in under 200 ms.

### Why it matters
Bet placement is *the* revenue path. A 1-second slowdown is measurable lost
GGR (Gross Gaming Revenue), especially on in-play markets. Every football
goal triggers thousands of bets within the same 5-second window.

### What goes wrong in production
- **Late odds** — user gets a price that's already changed. Bookmaker exposed.
- **Double bets** — mobile app retried; user got two €100 bets, only wanted one.
- **Negative balance** — race between two devices both placing bets.
- **Settled-event bets** — race between match ending and user submitting.
- **Provider outage** — odds feed dies, you have to suspend markets cleanly.
- **Hot favourite goals** — 50× spike in placement traffic in one second.

---

## 2. Functional requirements

**User actions**
- Browse markets, see live odds.
- Place single bet, accumulator (multi-leg bet), system bet.
- Cash out (sell back) an open bet.
- See bet history and current position.

**Operator actions**
- Suspend market / event (instant).
- Adjust max stake limits per user / market.
- Void bets (after error or rule infraction).
- Force-settle.

**External integrations**
- Odds feed provider (Sportradar, Betgenius) — push.
- Wallet service — sync.
- Risk / fraud — sync (low-latency check).
- Regulator reporting (e.g. UKGC GAMSTOP self-exclusion) — sync at registration, batch reporting.
- Kafka downstream → settlement, analytics, BI, marketing.

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Throughput** | 5k bets/sec sustained, 50k/sec peak (goal in big match) |
| **Latency** | p99 < 200 ms placement; p99 < 50 ms odds read |
| **Availability** | 99.95% on bet placement; markets degrade independently |
| **Consistency** | Strong on (odds × stake × wallet) at the moment of placement |
| **Durability** | Zero accepted bets lost, ever. Audit log immutable. |
| **Security** | OAuth2/OIDC, mTLS, rate limit per user, anti-arb detection |
| **Compliance** | UKGC / MGA / Spelinspektionen — all bets traceable, reproducible from logs, retained 5+ years |

---

## 4. High-level architecture

- **API Gateway** (Kong / AWS API GW) — auth, rate limit, JWT validation.
- **Bet Service** (Spring Boot) — core placement logic.
- **Odds Cache** (Redis cluster) — current price per (event_id, market_id, selection_id).
- **Odds Ingestor** (Kafka Streams or plain consumer) — consumes provider feed, writes Redis + Kafka topic.
- **Wallet Service** — debit/reserve. Owns balance.
- **Risk Service** — pre-trade check (low-latency). Returns ALLOW / LIMIT / DENY.
- **Postgres (sharded by user_id)** — bets table, idempotency table, outbox table.
- **Kafka** — `bets.placed`, `bets.rejected`, `wallet.reservation.*`, `odds.changed`.
- **Settlement Service** (separate file 03) — consumes `bets.placed`, settles after `event.settled`.
- **Observability** — Prometheus + Grafana, OpenTelemetry traces, Loki logs.

---

## 5. ASCII architecture diagram

```
                    ┌──────────────┐
   Mobile / Web ───▶│ API Gateway  │── JWT, rate-limit, mTLS
                    └──────┬───────┘
                           │
                           ▼
                    ┌──────────────┐    ┌────────────────┐
                    │ Bet Service  │───▶│ Risk Service   │
                    │ (Spring Boot)│    └────────────────┘
                    └──┬───┬───┬───┘
        Redis GET odds │   │   │ sync HTTP
              ┌────────┘   │   └─────────────┐
              ▼            ▼                 ▼
       ┌────────────┐ ┌─────────────┐ ┌───────────────┐
       │ Redis      │ │ Postgres    │ │ Wallet Svc    │
       │ (odds)     │ │ bets+idem+  │ │ (reserve fn)  │
       │            │ │ outbox      │ │               │
       └─────▲──────┘ └──────┬──────┘ └───────────────┘
             │               │
             │               ▼
       ┌─────┴──────┐ ┌─────────────┐
       │ Odds       │ │ Outbox      │
       │ Ingestor   │ │ Publisher   │
       │ consumer   │ │ (scheduler) │
       └─────▲──────┘ └──────┬──────┘
             │               │
       ┌─────┴──────────────┴────────────────────────┐
       │                  KAFKA                       │
       │  odds.changed  bets.placed  bets.rejected    │
       │  wallet.reservation.requested/confirmed      │
       └─────────────┬──────────────────────────┬─────┘
                     │                          │
                     ▼                          ▼
              ┌─────────────┐          ┌──────────────┐
              │ Settlement  │          │ Analytics /  │
              │ Service     │          │ BI / Audit   │
              └─────────────┘          └──────────────┘
```

---

## 6. Component-by-component

### API Gateway
JWT validation (signed by IdP), per-user rate limit (e.g. 20 placements / 10 s),
TLS termination. Adds `traceId` header. Drops requests >250ms upstream.

### Auth
External IdP (Keycloak / Auth0). JWT contains `userId`, `kycLevel`, `country`,
`selfExcluded` claim. Bet Service trusts the JWT.

### Bet Service (core)
Stateless. Three colocated Postgres reads (event status, user limits, idempotency),
one Redis read (odds), one HTTP to Risk, one DB transaction (insert bet,
insert outbox row, call Wallet stored proc). All in <100 ms.

### Postgres
Sharded by `user_id` (Citus or app-level). Tables: `bet`, `bet_leg`,
`idempotency_record`, `outbox_event`, `user_betting_limits`. Synchronous
replication to a hot standby for HA.

### Redis (odds cache)
Cluster mode. Key: `odds:{eventId}:{marketId}:{selectionId}` → JSON
`{price, version, suspended}`. TTL 60 s as safety net. Updated by Odds Ingestor.

### Kafka
Topics: see §9. Partitioned by `userId` (placement) and `eventId` (settlement)
to keep per-entity ordering.

### Outbox publisher
Spring `@Scheduled` polling every 100ms with `SELECT ... FOR UPDATE SKIP LOCKED`
batches of 200. Sync ack to Kafka before marking published.

### Idempotency store
`idempotency_record` table — see foundations §1.

### Audit log
Append-only Kafka topic `audit.bet.placement.v1` mirrored into immutable
storage (S3 with Object Lock for WORM compliance).

### Monitoring
- Per-endpoint p50/p95/p99/p999 latency (Prometheus histograms).
- Bet acceptance rate, rejection rate by reason.
- Outbox lag (oldest unpublished `created_at` age).
- Kafka consumer lag.
- Wallet reservation failure rate.

---

## 7. Data model

```sql
-- The user's bet (one row per slip; legs in bet_leg)
CREATE TABLE bet (
    id                BIGSERIAL PRIMARY KEY,
    public_id         UUID NOT NULL UNIQUE,            -- shown to user
    user_id           BIGINT NOT NULL,
    bet_type          VARCHAR(16) NOT NULL,            -- SINGLE/ACCA/SYSTEM
    stake_amount      NUMERIC(18,4) NOT NULL,
    stake_currency    CHAR(3) NOT NULL,
    total_odds        NUMERIC(18,6) NOT NULL,
    potential_payout  NUMERIC(18,4) NOT NULL,
    status            VARCHAR(16) NOT NULL,            -- PENDING/ACCEPTED/REJECTED/SETTLED/VOIDED/CASHED_OUT
    placed_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    settled_at        TIMESTAMPTZ,
    idempotency_key   VARCHAR(64) NOT NULL,
    version           INT NOT NULL DEFAULT 0,
    UNIQUE (user_id, idempotency_key)
);
CREATE INDEX idx_bet_user_status ON bet(user_id, status);
CREATE INDEX idx_bet_placed_at  ON bet(placed_at);

CREATE TABLE bet_leg (
    id              BIGSERIAL PRIMARY KEY,
    bet_id          BIGINT NOT NULL REFERENCES bet(id),
    event_id        BIGINT NOT NULL,
    market_id       BIGINT NOT NULL,
    selection_id    BIGINT NOT NULL,
    odds_price      NUMERIC(18,6) NOT NULL,
    odds_version    BIGINT NOT NULL,                   -- proves which price we used
    leg_status      VARCHAR(16) NOT NULL,
    settled_result  VARCHAR(16)                        -- WON/LOST/VOID
);
CREATE INDEX idx_leg_event ON bet_leg(event_id);

-- See foundations §1 and §2
CREATE TABLE idempotency_record (...);
CREATE TABLE outbox_event (...);
```

### Transaction boundaries
The placement transaction is **one** DB tx that:
1. INSERTs `bet` and `bet_leg` rows.
2. Calls wallet via local stored proc that debits balance row (same DB cluster
   in the simplest design — see system 02 for the cross-service version).
3. INSERTs the `outbox_event` for `bet.placed`.

If any of those fail, all roll back. Postgres handles it. Wallet HTTP calls
are kept *outside* this transaction; instead we use the wallet reservation
saga (system 02).

### Constraints worth highlighting in interviews
- `UNIQUE(user_id, idempotency_key)` — no duplicate bets, ever.
- `CHECK(stake_amount > 0)` — DB-level, not just app.
- `bet_leg.odds_version` — proves the **exact** odds row used. Disputed bet?
  Replay the price feed and compare.

---

## 8. API design

### Place a bet

```
POST /v1/bets
Headers:
  Authorization: Bearer <jwt>
  Idempotency-Key: 7f9c8b3a-...-uuid
Body:
{
  "stake": { "amount": 10.00, "currency": "EUR" },
  "legs": [
    {
      "eventId": 882211,
      "marketId": 1,           // match-winner
      "selectionId": 17,       // Arsenal
      "expectedOdds": 2.10,
      "oddsVersion": 99812345  // returned by GET /odds
    }
  ],
  "acceptOddsChange": "NONE"   // NONE | UP | ANY
}
```

### Success

```
201 Created
{
  "betId": "fa31...e9",
  "status": "ACCEPTED",
  "totalOdds": 2.10,
  "potentialPayout": 21.00,
  "placedAt": "2025-05-13T19:51:00Z"
}
```

### Errors

| HTTP | code | when |
|------|------|------|
| 400  | `validation_error` | malformed body |
| 401  | `unauthorized` | missing/expired JWT |
| 403  | `self_excluded` / `kyc_required` | user state |
| 409  | `odds_changed` | live price ≠ `expectedOdds` and `acceptOddsChange=NONE` |
| 409  | `event_suspended` | market suspended between read and write |
| 409  | `idempotency_in_progress` | retry shortly |
| 422  | `idempotency_conflict` | same key, different body |
| 422  | `insufficient_funds` |  |
| 429  | `rate_limited` |  |
| 503  | `risk_unavailable` | risk service down — degraded mode |

Error body:
```json
{ "code": "odds_changed", "message": "Price moved", "currentOdds": 2.05 }
```

### Idempotency key handling
- Header is mandatory. Gateway 400s if missing.
- Server hashes canonicalised body (sorted JSON keys, normalised numbers).
- On retry with same key + same hash → returns the cached 201 response.
- Same key + different hash → 422 with `idempotency_conflict`.

---

## 9. Event design

| Topic | Key | Schema (Avro/JSON) | Retention |
|-------|-----|--------------------|-----------|
| `bets.placed.v1` | `userId` | `{betId, userId, stake, legs[], placedAt, traceId}` | 30 d (replayable) |
| `bets.rejected.v1` | `userId` | `{requestId, reason, attemptedStake, traceId}` | 7 d |
| `bets.cashed_out.v1` | `userId` | `{betId, settledAmount, atOdds}` | 30 d |
| `odds.changed.v1` | `eventId` | `{eventId, marketId, selectionId, oldPrice, newPrice, version, ts}` | 7 d |
| `wallet.reservation.requested.v1` | `userId` | `{reservationId, betId, amount}` | 7 d |
| `wallet.reservation.confirmed.v1` | `userId` | `{reservationId, status}` | 7 d |
| `audit.bet.placement.v1` | `betId` | full request + response + decision trail | infinite (S3 archive) |

### Partitioning
- `bets.placed.v1` keyed by `userId` so all of one user's bets land on the same
  partition → in-order processing per user (e.g. for risk re-scoring).
- `odds.changed.v1` keyed by `eventId` so all updates for one event are ordered.

### Retry strategy
Spring Kafka retry topics:
```
bets.placed.v1 → bets.placed.v1.retry-5s → retry-30s → retry-5m → DLQ
```
DLQ writes to `bets.placed.v1.DLT` and triggers a PagerDuty alert.

### DLQ handling runbook
1. Inspect message + headers (`kafka_dlt-exception-message`).
2. If transient external dependency: replay via small admin endpoint after
   it recovers.
3. If poison pill (deserialisation): patch consumer, do **not** replay blindly.
4. Always document why a DLT message was dropped (not silently deleted).

---

## 10. Consistency strategy

| Boundary | Guarantee | Mechanism |
|----------|-----------|-----------|
| Bet rows + outbox row | Strong (one DB tx) | Postgres transaction |
| Bet ↔ Wallet reservation | Strong via 2-phase reservation saga (system 02) | RESERVE → CONFIRM/RELEASE |
| Bet ↔ Odds at moment of placement | Optimistic (compare `oddsVersion`) | Reject if version mismatch |
| Bet ↔ downstream analytics | Eventual | Kafka consumer lag tolerance |
| Cash-out price | Strong at the instant of acceptance | Same compare-and-set on price |

### Avoiding double processing
- Idempotency-Key on inbound (foundations §1).
- `UNIQUE(user_id, idempotency_key)` on `bet`.
- Consumers downstream dedupe by `betId` if their local side-effect is non-idempotent.

### Handling races
- **Two devices placing the same bet**: same idempotency key → second returns
  cached 201. Different idempotency key but identical legs → both accepted; that
  is by design (user can place two €10 bets if they meant to).
- **Odds change mid-placement**: `oddsVersion` in request must match Redis;
  else 409.
- **Two bets from same user racing for last €5**: see system 02; wallet uses
  pessimistic lock + conditional debit.

---

## 11. Failure scenarios

| Scenario | What the design does |
|----------|---------------------|
| **DB primary fails** | Postgres synchronous replica promoted; in-flight tx fails fast → idempotent retry succeeds. |
| **Kafka unreachable** | Outbox row stays unpublished; publisher retries with backoff. Bet still accepted (DB committed). |
| **Wallet service times out** | Saga marks reservation `PENDING`, scheduler retries; bet shows `PENDING` to user. After timeout (e.g. 10 s) reservation rolled back, bet auto-voided. |
| **Service crashes after DB commit, before Kafka publish** | Outbox guarantees the event is published when service restarts. Eventually. Downstream is idempotent. |
| **Duplicate Kafka delivery** | Consumers dedupe by `betId` (event ID = `betId`). |
| **Redis cluster down** | Odds cache miss → fall back to Postgres odds table (slower). Below SLA but available. Optionally suspend live markets if cache is gone >30 s. |
| **Provider odds feed silent for 30 s** | Odds Ingestor heartbeat alert; markets auto-suspended; bets refused with `event_suspended`. |
| **User retries on slow network** | Idempotency-Key returns first 201. No duplicate bet. |
| **Risk service down** | Configurable: degraded mode accepts low-stake bets, rejects high; or hard-fail with 503. Decision belongs to product/compliance. |
| **Bad deploy** | Canary 1% → monitor `bets.rejected` rate, p99 latency, wallet reservation failure. Auto-rollback on SLO breach. |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.sportingtech.bets
├── api
│   ├── BetController.java
│   ├── dto/PlaceBetRequest.java
│   ├── dto/PlaceBetResponse.java
│   └── ErrorResponseAdvice.java
├── domain
│   ├── Bet.java                  (entity)
│   ├── BetLeg.java
│   ├── BetStatus.java
│   └── BetType.java
├── service
│   ├── BetPlacementService.java
│   ├── OddsValidator.java
│   ├── RiskClient.java
│   ├── WalletReservationClient.java
│   └── IdempotencyService.java
├── repository
│   ├── BetRepository.java
│   ├── IdempotencyRepository.java
│   └── OutboxRepository.java
├── infra
│   ├── kafka/KafkaProducerConfig.java
│   ├── kafka/OutboxPublisher.java
│   ├── kafka/OddsChangeListener.java
│   ├── redis/OddsCache.java
│   └── http/PspRestClient.java
├── config
│   ├── SecurityConfig.java
│   └── ResilienceConfig.java
└── BetsApplication.java
```

### Key classes
- `BetPlacementService` — orchestrates the placement; owns the transaction.
- `IdempotencyService` — wraps the placement logic per foundations §1.
- `OutboxPublisher` — `@Scheduled` job per foundations §2.
- `OddsValidator` — Redis lookup, version check.
- `RiskClient` — Resilience4j circuit breaker + bulkhead.
- `WalletReservationClient` — see system 02.

### Integration tests (Testcontainers)
- Spin Postgres + Redis + Kafka in containers.
- Test: duplicate placement returns same 201.
- Test: stale `oddsVersion` returns 409.
- Test: kafka down → bet still committed, outbox row created.
- Test: outbox publisher publishes on next tick.
- Test: 50 concurrent placements for one user respect wallet limit.

---

## 13. Code skeletons

### Controller

```java
@RestController
@RequestMapping("/v1/bets")
@RequiredArgsConstructor
public class BetController {

    private final BetPlacementService placement;
    private final IdempotencyService idem;

    @PostMapping
    public ResponseEntity<PlaceBetResponse> place(
            @RequestHeader("Idempotency-Key") String key,
            @AuthenticationPrincipal JwtUser user,
            @Valid @RequestBody PlaceBetRequest req) {

        return idem.execute(
            key,
            req,
            user.getId(),
            () -> placement.place(user, req)
        );
    }
}
```

### Idempotency wrapper

```java
@Service
@RequiredArgsConstructor
public class IdempotencyService {

    private final IdempotencyRepository repo;
    private final ObjectMapper mapper;

    @Transactional
    public <T> ResponseEntity<T> execute(
            String key, Object body, long userId, Supplier<T> work) {

        String hash = sha256(canonicalJson(body));
        var existing = repo.findByKey(key).orElse(null);

        if (existing != null) {
            if (!existing.getRequestHash().equals(hash))
                throw new IdempotencyConflictException();
            if (existing.getStatus() == COMPLETED)
                return ResponseEntity.status(existing.getResponseCode())
                        .body(mapper.readValue(existing.getResponseBody(), (Class<T>) work.get().getClass()));
            throw new InProgressException();      // → 409
        }
        repo.insertInProgress(key, hash, userId);

        T result = work.get();
        repo.markCompleted(key, 201, mapper.writeValueAsString(result));
        return ResponseEntity.status(201).body(result);
    }
}
```

### Service (transactional placement)

```java
@Service
@RequiredArgsConstructor
public class BetPlacementService {

    private final OddsValidator odds;
    private final RiskClient risk;
    private final WalletReservationClient wallet;
    private final BetRepository bets;
    private final OutboxRepository outbox;
    private final Clock clock;

    @Transactional
    public PlaceBetResponse place(JwtUser user, PlaceBetRequest req) {
        // 1. Pre-trade odds check (Redis, no DB lock)
        odds.validate(req.legs());                     // throws OddsChangedException

        // 2. Risk pre-trade (HTTP, with circuit breaker)
        var riskDecision = risk.evaluate(user, req);   // ALLOW/LIMIT/DENY
        if (riskDecision == DENY) throw new RiskRejectedException();

        // 3. Compute totals
        BigDecimal totalOdds = req.legs().stream()
                .map(Leg::expectedOdds)
                .reduce(BigDecimal.ONE, BigDecimal::multiply);

        // 4. Persist bet
        Bet bet = Bet.builder()
                .publicId(UUID.randomUUID())
                .userId(user.getId())
                .stakeAmount(req.stake().amount())
                .stakeCurrency(req.stake().currency())
                .totalOdds(totalOdds)
                .potentialPayout(req.stake().amount().multiply(totalOdds))
                .status(BetStatus.PENDING)
                .placedAt(clock.instant())
                .idempotencyKey(req.idempotencyKey())
                .build();
        bets.save(bet);

        // 5. Reserve wallet (saga step 1)
        var reservationId = wallet.reserve(user.getId(), bet.getPublicId(), bet.getStakeAmount());

        bet.setStatus(BetStatus.ACCEPTED);  // optimistic; saga finalises

        // 6. Outbox event
        outbox.append("BET", bet.getPublicId().toString(), "BET_PLACED",
                Json.of(bet, reservationId));

        return PlaceBetResponse.from(bet);
    }
}
```

### Wallet reservation client (sync with circuit breaker)

```java
@Component
@RequiredArgsConstructor
public class WalletReservationClient {

    private final RestClient http;

    @CircuitBreaker(name = "wallet", fallbackMethod = "fallback")
    @TimeLimiter(name = "wallet")
    @Retry(name = "wallet")
    public ReservationId reserve(long userId, UUID betId, BigDecimal amount) {
        return http.post()
            .uri("/v1/wallets/{u}/reservations", userId)
            .header("Idempotency-Key", betId.toString())
            .body(new ReserveReq(amount))
            .retrieve()
            .body(ReservationId.class);
    }
    private ReservationId fallback(long userId, UUID betId, BigDecimal amount, Throwable t) {
        throw new WalletUnavailableException(t);
    }
}
```

### Outbox publisher

```java
@Component
@RequiredArgsConstructor
public class OutboxPublisher {

    private final OutboxRepository repo;
    private final KafkaTemplate<String, byte[]> kafka;

    @Scheduled(fixedDelay = 100)
    @Transactional
    public void publish() {
        var batch = repo.lockUnpublished(200);
        for (OutboxEvent e : batch) {
            try {
                kafka.send(topic(e.getEventType()), e.getAggregateId(), e.getPayload())
                     .get(2, TimeUnit.SECONDS);
                e.setPublishedAt(Instant.now());
            } catch (Exception ex) {
                log.warn("publish-fail id={}", e.getId(), ex);
                // leave row; retried next tick
            }
        }
    }
}
```

### Odds change listener (consumer)

```java
@Component
@RequiredArgsConstructor
public class OddsChangeListener {

    private final OddsCache cache;

    @KafkaListener(topics = "odds.changed.v1", concurrency = "16")
    public void onOdds(ConsumerRecord<String, OddsChanged> rec, Acknowledgment ack) {
        OddsChanged e = rec.value();
        cache.put(e.eventId(), e.marketId(), e.selectionId(),
                  new Price(e.newPrice(), e.version(), e.suspended()));
        ack.acknowledge();
    }
}
```

### Repository (atomic insert + outbox example)

```java
public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

    @Query(value = """
        SELECT * FROM outbox_event
        WHERE published_at IS NULL
        ORDER BY id
        LIMIT :n
        FOR UPDATE SKIP LOCKED
        """, nativeQuery = true)
    List<OutboxEvent> lockUnpublished(@Param("n") int n);
}
```

### Unit test (service, mocked deps)

```java
@ExtendWith(MockitoExtension.class)
class BetPlacementServiceTest {

    @Mock OddsValidator odds;
    @Mock RiskClient risk;
    @Mock WalletReservationClient wallet;
    @Mock BetRepository bets;
    @Mock OutboxRepository outbox;
    Clock clock = Clock.fixed(Instant.parse("2025-05-13T19:51:00Z"), UTC);
    @InjectMocks BetPlacementService svc;

    @Test
    void rejectsWhenOddsChanged() {
        doThrow(new OddsChangedException(BigDecimal.valueOf(2.05)))
                .when(odds).validate(any());

        assertThatThrownBy(() -> svc.place(user(), validReq()))
                .isInstanceOf(OddsChangedException.class);

        verifyNoInteractions(wallet, bets, outbox);
    }

    @Test
    void placesAndAppendsOutbox() {
        when(risk.evaluate(any(), any())).thenReturn(Decision.ALLOW);
        when(wallet.reserve(anyLong(), any(), any())).thenReturn(new ReservationId("r1"));

        var resp = svc.place(user(), validReq());

        assertThat(resp.status()).isEqualTo("ACCEPTED");
        verify(bets).save(any());
        verify(outbox).append(eq("BET"), any(), eq("BET_PLACED"), any());
    }
}
```

### Integration test (Testcontainers)

```java
@SpringBootTest
@Testcontainers
class BetPlacementIT {

    @Container static PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16");
    @Container static RedisContainer redis = new RedisContainer("redis:7");
    @Container static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.0"));

    @DynamicPropertySource static void props(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", pg::getJdbcUrl);
        r.add("spring.data.redis.url", redis::getRedisURI);
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired TestRestTemplate rest;

    @Test
    void duplicatePlacementReturnsSameResponse() {
        var headers = new HttpHeaders();
        headers.set("Idempotency-Key", "k-123");
        headers.setBearerAuth(jwtFor(99L));
        var body = """
          { "stake":{"amount":10,"currency":"EUR"},
            "legs":[{"eventId":1,"marketId":1,"selectionId":1,
                     "expectedOdds":2.10,"oddsVersion":1}],
            "acceptOddsChange":"NONE" }""";
        var req = new HttpEntity<>(body, headers);

        var first  = rest.exchange("/v1/bets", POST, req, String.class);
        var second = rest.exchange("/v1/bets", POST, req, String.class);

        assertThat(first.getStatusCode()).isEqualTo(CREATED);
        assertThat(second.getBody()).isEqualTo(first.getBody());

        Long count = jdbc.queryForObject(
            "SELECT count(*) FROM bet WHERE idempotency_key='k-123'", Long.class);
        assertThat(count).isEqualTo(1L);
    }
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "It's a placement system that has to accept ~5k bets/sec sustained, p99 under
> 200 ms, with strong consistency between the odds the user saw, the stake
> debited, and the bet stored. Stateless Spring Boot service backed by sharded
> Postgres for bets and an idempotency table; Redis cluster fed by a Kafka
> topic from the odds provider; wallet reservation as a 2-phase saga; outbox
> for downstream events; full audit trail to S3 with object-lock for the
> regulator. The single most important design choice is the idempotency key on
> placement plus a unique constraint in the DB — that's what guarantees no
> double bets even when mobile retries or our service crashes mid-flight."

### 10-minute deep dive — order
1. Problem framing (30 s).
2. Functional + non-functional reqs, especially latency and consistency (1 m).
3. Data model on the board (2 m). Show `bet`, `bet_leg`, `idempotency_record`,
   `outbox_event`. Call out the unique constraint.
4. API: POST endpoint, request, response, errors (1.5 m).
5. Architecture diagram (2 m). Justify each box.
6. The placement transaction itself, line by line (2 m).
7. Failure scenarios — pick 3 (DB crash mid-tx, Kafka down, wallet timeout) (1 m).
8. Tradeoffs (30 s).

### Tradeoffs to mention
- **Sharded Postgres vs single big instance**: shard by user_id for write scale,
  but cross-user analytics needs an OLAP store (BigQuery / ClickHouse).
- **Sync risk vs async risk**: sync is slower but lets us refuse before commit.
  For low-stake auto-accept we could go async.
- **Outbox vs direct Kafka publish**: outbox costs DB writes but solves
  publish-after-commit atomicity. At >1 k events/s I'd switch to Debezium CDC.
- **Redis odds cache**: faster reads but needs cache-down fallback. Suspend
  markets if cache is unavailable — we'd rather refuse than mis-price.

### Senior-level details to add
- "I'd partition Kafka by `userId` for placement and `eventId` for odds and
  settlement to preserve per-entity ordering."
- "I'd use `SELECT … FOR UPDATE SKIP LOCKED` in the outbox publisher so I can
  scale publishers horizontally."
- "We should keep the JWT short-lived (5 min) but issue a long-lived refresh
  via the IdP, so we can revoke compromised users instantly."
- "Audit topic goes to S3 with Object Lock in compliance mode — required for
  UKGC and we cannot delete it even if subpoenaed by us internally."

### Mistakes to avoid saying
- "Exactly-once Kafka." → Say effectively-once via dedupe.
- "We'll just cache the wallet balance." → No. Money truth lives in the wallet
  service. Don't cache balances on the bet path.
- "We'll handle compensation in the consumer." → Be specific: which event,
  which compensating action, idempotent how.
- "Microservices because scale." → Justify the boundary (different scale,
  different team, different data ownership).

---

## 15. 15 hard interviewer questions

### Q1. A single popular event triggers 50,000 placements in the same second on the same selection. Where does your system bottleneck first?

**Model answer:** Three hot spots. (1) The Kafka partition for `odds.changed.v1`
keyed on `eventId` becomes a single-consumer hotspot — fine for ingest but
downstream consumers of that one event are bottlenecked. (2) The wallet rows
for users — but that's spread across users. (3) The `bet` table partition for
that `eventId` if I ever sharded by event (I sharded by user_id, which
distributes the load — that's deliberate). **Follow-up:** "What if all 50k
users are different users?" Then the Postgres shards spread the load and the
real bottleneck becomes outbound bandwidth on the outbox publisher. I'd batch
larger and publish in parallel.

### Q2. The user's mobile app retries the placement. The first request actually succeeded server-side but the response was lost. Walk me through what happens.

**Model answer:** The retry carries the same `Idempotency-Key`. The
`IdempotencyService` does `SELECT … WHERE key=?`, finds the COMPLETED row,
returns the cached 201 with the original `betId`. No new DB write. The `bet`
table's `UNIQUE(user_id, idempotency_key)` would also catch a hypothetical race
where two parallel requests slip past the idempotency table (e.g. mid-deploy):
the second INSERT fails with a unique-violation we map back to "return the
existing bet".

### Q3. Postgres primary fails mid-transaction. What does the user see?

**Model answer:** The transaction aborts, the connection drops, the service
returns 503. Spring HikariCP detects the dead connection and removes it from
the pool. The replica is promoted (Patroni / RDS multi-AZ). The mobile app
retries with the same `Idempotency-Key`; second attempt commits cleanly. The
user sees a 1–3 second hiccup, no double-bet, no missing bet.

### Q4. The outbox publisher is down for 10 minutes. Bets keep coming in. Then it comes back. What's the failure mode?

**Model answer:** Bets are committed to Postgres normally — placement isn't
blocked. The `outbox_event` table grows. When the publisher restarts it begins
draining `WHERE published_at IS NULL` ordered by `id`. Risks during the
backlog: (a) downstream consumers see a burst of 10 minutes of events at once
— must be horizontally scalable; (b) ordering is per-aggregate which is fine
because we publish in `id` order; (c) if the publisher only had one instance
and that instance was down, we should have alerted on `outbox_event` lag
(oldest unpublished `created_at` age) — that's a critical SLO.

### Q5. We're seeing duplicate `bets.placed.v1` events downstream. The dedupe table is hit. Settlement says it's costing it real money. How do you fix?

**Model answer:** Duplicates downstream are *normal* in at-least-once Kafka.
The fix is in the consumer. Settlement must be idempotent on `betId`. If it
isn't, we add a `processed_event_id` table keyed by `betId` with a unique
constraint, INSERT first, then do the side-effect, all in one local
transaction. If the side-effect is an external HTTP call to a payment
provider, we use the `betId` as the provider's idempotency key too. We don't
chase Kafka exactly-once — that's a multi-week refactor and only solves
broker-side, not end-to-end.

### Q6. A user complains they were charged but the bet doesn't appear in their history. How do you investigate?

**Model answer:** First, the `traceId` from their support ticket. Grep logs
across `api-gateway → bet-service → wallet-service` by traceId. Three likely
states:
1. **Wallet debited, bet not committed**: wallet reservation should have a
   matching `bet` row by `bet_id`. Run the saga timeout scheduler — if the bet
   never CONFIRMED, the reservation should auto-RELEASE and refund.
2. **Bet committed, wallet not yet reconciled**: outbox events show
   `BET_PLACED` but `wallet.reservation.confirmed` not consumed. Likely a
   consumer lag; check the consumer group offset.
3. **Bet committed, response lost to client**: bet exists, wallet debited,
   user just doesn't see it. Pull from `bet` by `(user_id, placed_at)`.

### Q7. Your odds cache is in Redis. Redis is across the network. What's your latency budget?

**Model answer:** Redis lookups in-region: 0.5–1 ms p99. Bet placement
overall: 200 ms p99. The dominant cost is the DB write transaction (~30 ms)
and the wallet HTTP call (~15 ms). Redis is well within budget. To stay there
under load: connection pool sized for 2× expected concurrency, pipelining when
fetching multiple legs in one request, cluster client (Lettuce) configured for
topology refresh on `MOVED` responses.

### Q8. How do you prevent a single misbehaving user from DoS-ing the system with bet attempts?

**Model answer:** Layered. (1) Gateway rate limit per `userId` — say 20
placements per 10 s, return 429. (2) Per-user concurrent in-flight bet limit
(simple in-memory counter or Redis SETNX with TTL). (3) Risk service flags
patterns. (4) Circuit-break on failed-bet ratio per user — if the user has
generated 50 4xx in the last minute, soft-block them for 10 min.

### Q9. How do you handle a bet on an event that ended 200 ms ago — the result is known but odds were still showing.

**Model answer:** Two defences. (a) Odds Ingestor flips the market to
`suspended=true` the instant the provider sends `event.ended`; placements then
get 409 `event_suspended`. (b) Bet Service double-checks `event_status` from
Postgres in the same transaction — that's the source of truth, the cache is
not. If the event was settled in DB, reject with 409. The cache window
between ingest and DB write is the actual risk; we minimise it (write order:
DB first, then publish to Redis cache via Kafka topic).

### Q10. The risk service consistently times out at 100 ms. p99 placement latency goes to 600 ms. What do you do?

**Model answer:** Resilience4j circuit breaker on the risk client — open the
circuit after 50% failure rate over 30 calls, half-open after 10 s. While
open, fall back to a *deterministic* policy: ALLOW for users with KYC level 2+
and stake under €50; otherwise refuse with 503 `risk_unavailable`. This is
explicitly a product decision and must be signed off by compliance — but the
*mechanism* is the engineer's responsibility. Also: bulkhead the risk-client
thread pool (separate from servlet pool) so risk slowness can't starve the
HTTP threadpool.

### Q11. How do you migrate from a single Postgres instance to sharded Postgres without downtime?

**Model answer:** Multi-step. (1) Introduce shard key (`user_id`) in the app
even before sharding — every query already includes it. (2) Set up Citus or
Vitess in shadow mode — dual-write to old and new via a wrapper repository.
(3) Backfill historical data with a controlled batch job. (4) Switch reads
to the new cluster gradually (canary by `user_id` modulo). (5) Switch writes.
(6) Decommission old. Outbox events are user-keyed so naturally partitioned.
The risky moment is dual-write — keep it short, monitor for divergence
(checksum nightly).

### Q12. Cash-out is a feature where the user sells back an open bet at the current price. How is its consistency model different from placement?

**Model answer:** Cash-out is the inverse of placement: stake out, payout back.
The hard part is *the price moves between offer and acceptance*. The pattern:
(1) GET `/cashout/offer` returns `{amount, priceVersion, validUntil}` and
*reserves* the offer in Redis with a 3-second TTL. (2) POST
`/cashout/accept` with `priceVersion` re-validates against the live price.
If still valid → settle in one DB tx (update bet to `CASHED_OUT`, credit
wallet, outbox event). If the user sat too long → 409 `offer_expired`. Same
idempotency-key discipline. The new failure mode: bookmaker offers a price,
event swings against the book in 200 ms, user accepts — that's fine, we
honour what we offered, but the offer TTL must be short (≤5 s).

### Q13. How does this design support regulatory reporting (e.g. UKGC requires every bet to be reproducible from raw inputs)?

**Model answer:** Two artifacts. (1) `audit.bet.placement.v1` Kafka topic
contains the full request, the full odds snapshot used (price + version), the
risk decision, the wallet reservation result, the user's regulatory state at
the moment (`kycLevel`, `selfExcluded`). Mirrored to S3 with Object Lock
(WORM). (2) The `bet_leg.odds_version` plus the `odds_history` table (in
system 03) lets us replay: "what was the price at 19:51:00.123Z?". Put
together, we can reconstruct the placement decision deterministically. Audit
retention: 5 years for UKGC, 10 for some EU jurisdictions.

### Q14. A new regulation requires us to prevent any bet >€100 if the user has been logged in <5 minutes. Where does this rule live?

**Model answer:** *Not* hardcoded in the Bet Service. It belongs in the Risk
Service, which receives user context (login time from session) and bet
attempt context. Rules are externalised — Drools, OpenPolicyAgent, or a
config-driven rules engine — so compliance can change them without a
deployment. Bet Service treats Risk's verdict as authoritative. Important:
audit log captures *which rule version* fired so disputes are reproducible.

### Q15. How would you load-test this before launch?

**Model answer:** Three layers. (1) **Component**: JMH micro-benchmarks for
the placement service hot path. (2) **Integration**: k6 / Gatling against a
staging environment matching prod cardinality. Scenarios: steady-state 5k
TPS, goal-spike (50k placements in 60 s for a single event), red-card spike
(market suspension during placement). (3) **Chaos**: ToxiProxy for network
delay between bet-service and wallet, kill -9 a service instance under load,
fail Kafka. Measure SLO recovery time. Set the SLOs explicitly: p99 < 200ms
under steady, p99 < 500ms during spike, ≤ 1 minute to recover from any single
component failure.

---

### Quick recall card (memorise this)

```
DOMAIN     bet placement, 5k TPS sustained, 50k peak, 200ms p99
CORE TX    insert bet + insert outbox + reserve wallet (saga)
KEYS       Idempotency-Key + UNIQUE(user_id, idempotency_key)
ODDS       Redis cluster, fed by Kafka odds.changed, version per price
SAGA       wallet 2-phase reserve→confirm/release with timeout
EVENTS     bets.placed (key=userId), odds.changed (key=eventId)
AUDIT      kafka topic → S3 Object Lock, 5y retention
FAIL MODES idempotency, outbox, retry topic, circuit breaker, suspend on cache loss
```
