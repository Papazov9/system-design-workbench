# Backend System Design Prep — Sportingtech / Paysafe / Aerolabs

Onsite-interview preparation course for Java backend systems in three domains:
iGaming, fintech/payments, and aviation MRO.

## How to use this course

1. **Read `00-foundations.md` first.** Every system reuses the same patterns —
   idempotency, outbox, sagas, retries, deduplication, transactional boundaries.
   Internalising them once means you can talk about all 9 systems fluently.
2. **Pick one system per study session.** Don't skim all 9. Read one system
   end-to-end, then close the file and try to redraw the architecture from
   memory on a whiteboard.
3. **Practice the 2-minute pitch out loud** before the 10-minute deep dive.
   Interviewers cut you off — you need a tight elevator version.
4. **Do the 15 hard questions cold.** Cover the model answer with your hand,
   answer first, then compare. Anywhere you stumble is a real gap.
5. **Build at least one of these for real** in code (Spring Boot + Postgres +
   Kafka in Docker). Pattern recognition is worth 10× theory.

## File layout

| File | What it covers |
|------|---------------|
| `00-foundations.md`              | Cross-cutting patterns + interview framework |
| `01-sportingtech-bet-placement.md`     | Real-time bet placement |
| `02-sportingtech-wallet-reservation.md`| Wallet/balance reservation for betting |
| `03-sportingtech-odds-settlement.md`   | Odds updates + event settlement |
| `04-paysafe-payment-auth-capture.md`   | Payment authorization + capture |
| `05-paysafe-wallet-transfer.md`        | Digital wallet transfer (P2P) |
| `06-paysafe-fraud-scoring.md`          | Fraud / risk scoring pipeline |
| `07-aerolabs-work-orders.md`           | Aircraft maintenance work-order system |
| `08-aerolabs-parts-inventory.md`       | Inventory reservation for parts |
| `09-aerolabs-mro-orchestration.md`     | Long-running MRO workflow orchestration |

## The 15-section template every system file follows

1. Business explanation (problem, why it matters, what goes wrong in prod)
2. Functional requirements
3. Non-functional requirements (scale, latency, consistency, security, compliance)
4. High-level architecture
5. ASCII diagram
6. Component-by-component explanation
7. Data model (tables, indexes, constraints, transaction boundaries)
8. API design
9. Event design (topics, schemas, retries, DLQ)
10. Consistency strategy
11. Failure scenarios (and how the design survives each)
12. Java/Spring Boot implementation plan (packages, classes, layers)
13. Code skeletons (controller, service, repo, entity, listener, outbox, idempotency)
14. Interview explanation (2-min, 10-min, tradeoffs, senior-level details, what NOT to say)
15. 15 hard interviewer questions + model answers + follow-ups

## Domain-specific themes to internalise

| Domain        | What interviewers really probe |
|---------------|-------------------------------|
| **Sportingtech** | Latency under load (odds change in ms), atomic bet+balance, exactly-once settlement, cheat/abuse prevention, regulatory audit |
| **Paysafe**     | Strong consistency on money movement, idempotency on retries from PSPs, PCI scope, AML/KYC, dispute & chargeback flows |
| **Aerolabs**    | Long-running workflows (days/weeks), regulatory traceability (EASA/FAA Part 145), part lifecycle and serial-number provenance, deterministic state machines |

## What NOT to do in the interview

- Don't draw 12 boxes before stating the problem in your own words.
- Don't say "we'll use microservices" without justifying the boundary.
- Don't say "Kafka" without explaining the topic key, partitioning, and retention.
- Don't say "we'll add caching" without naming what's cached and the invalidation rule.
- Don't claim "exactly-once" — say "effectively-once via idempotency keys".
- Don't skip the data model. Senior interviewers spend half the time there.
