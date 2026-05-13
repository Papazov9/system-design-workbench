# 01 — Sportingtech: Real-Time Bet Placement (runnable reference)

Companion implementation for [`../01-sportingtech-bet-placement.md`](../01-sportingtech-bet-placement.md).
This is a **single-service** Spring Boot 3.3 app that demonstrates the end-to-end
wiring of the patterns described in the md: idempotency table, transactional
outbox, Kafka producer + consumer, Redis cache, Resilience4j circuit-breakers,
Postgres JPA + Flyway, Testcontainers integration tests.

> The wallet (system 02) and risk (a different fronted-by-system-06 service) are
> stubbed via `RestClient` calls with Resilience4j fallbacks, so this service
> runs standalone in dev. When you build project 02 you can point
> `WALLET_URL` at the real wallet service.

## Stack

| Layer | Choice |
|------|--------|
| Language | Java 21 |
| Framework | Spring Boot 3.3 |
| Build | Maven |
| DB | Postgres 16 + Flyway |
| Cache | Redis 7 (Lettuce) |
| Broker | Kafka (KRaft mode, `confluentinc/cp-kafka:7.7.1`) |
| Resilience | Resilience4j (circuit-breaker, retry) |
| Observability | Spring Actuator + Micrometer + Prometheus |
| API docs | springdoc-openapi (Swagger UI) |
| Tests | JUnit 5, AssertJ, Mockito, Spring Kafka Test, Testcontainers |

## Where each pattern lives in the code

| Pattern (foundations §) | File |
|---|---|
| Idempotency wrapper (§1) | [`IdempotencyService.java`](src/main/java/com/sportingtech/bets/service/IdempotencyService.java) |
| Outbox event entity + table (§2) | [`OutboxEvent.java`](src/main/java/com/sportingtech/bets/infra/outbox/OutboxEvent.java) + `V1__init.sql` |
| Outbox publisher (§2) | [`OutboxPublisher.java`](src/main/java/com/sportingtech/bets/infra/kafka/OutboxPublisher.java) |
| `SELECT … FOR UPDATE SKIP LOCKED` | [`OutboxRepository.java`](src/main/java/com/sportingtech/bets/repository/OutboxRepository.java) |
| Cache lookup with DB fallback | [`OddsValidator.java`](src/main/java/com/sportingtech/bets/service/OddsValidator.java) + [`OddsCache.java`](src/main/java/com/sportingtech/bets/infra/redis/OddsCache.java) |
| Circuit-breaker + retry on remote calls | [`WalletReservationClient.java`](src/main/java/com/sportingtech/bets/service/WalletReservationClient.java), [`RiskClient.java`](src/main/java/com/sportingtech/bets/service/RiskClient.java) |
| Compensating action (saga) | `BetPlacementService#voidBet` |
| Kafka consumer (idempotent + manual ack) | [`OddsChangeListener.java`](src/main/java/com/sportingtech/bets/infra/kafka/OddsChangeListener.java) |
| State machine + DB constraints | `bet` table CHECK + `UNIQUE(user_id, idempotency_key)` |
| Metrics | counters + timer in `OutboxPublisher` |

## Running locally

```bash
# 1. Start infra (Postgres + Redis + Kafka + Prometheus)
docker compose up -d

# 2. Run the service (Flyway migrates + seeds on first start)
./mvnw spring-boot:run
```

Service comes up on `http://localhost:8080`.
Swagger UI: `http://localhost:8080/swagger-ui.html`.
Prometheus: `http://localhost:9090`.

### Place a bet

```bash
curl -i -X POST http://localhost:8080/v1/bets \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-1' \
  -H 'X-User-Id: 99' \
  -d '{
    "stake": { "amount": 10.00, "currency": "EUR" },
    "legs": [
      {
        "eventId": 1001,
        "marketId": 1,
        "selectionId": 10011,
        "expectedOdds": 2.10,
        "oddsVersion": 1
      }
    ],
    "acceptOddsChange": "NONE"
  }'
```

Expected: `201 Created` with the bet body.
Re-run with the same `Idempotency-Key` → identical response, no duplicate row.

### Watch the Kafka topic

```bash
docker exec -it bets-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic bets.placed.v1 \
  --from-beginning
```

You should see the `BET_PLACED` payload within ~100 ms of the POST (outbox poll interval).

### Trigger an odds-changed event

Publish from the host:
```bash
docker exec -it bets-kafka kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic odds.changed.v1 \
  --property "key.separator=:" --property "parse.key=true"
```
Then paste:
```
1001:{"eventId":1001,"marketId":1,"selectionId":10011,"price":"2.05","version":2,"suspended":false}
```

The next placement with `oddsVersion: 1` will fail with `409 odds_changed`.

## Tests

```bash
# Unit tests (no containers)
./mvnw test -Dtest='*Test'

# Integration tests (uses Testcontainers — needs Docker)
./mvnw test -Dtest='*IT'

# Everything
./mvnw verify
```

Integration tests spin Postgres + Redis + Kafka in containers, hit the running
Spring app, and assert that:

- A bet is accepted, persisted, and published to Kafka via the outbox.
- Duplicate `Idempotency-Key` returns the cached response (one Kafka event, one DB row).
- Same key with a different body returns 422.

## What this project does **not** do (intentional scope cut)

The md describes settlement, cash-out, accumulator settlement, audit topic to
S3 with Object Lock, sharding by `user_id`, and a separate wallet service.
This single project is the **placement** slice only. The other slices live in:

- Wallet → project [`02-sportingtech-wallet-reservation`](../02-sportingtech-wallet-reservation/)
- Settlement & odds ingestion → project [`03-sportingtech-odds-settlement`](../03-sportingtech-odds-settlement/)

When all three are running you can `docker compose up` each in turn,
point `WALLET_URL` at project 02, and exercise the cross-service saga.
