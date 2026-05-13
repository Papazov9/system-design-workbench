# 06 — Paysafe: Fraud / Risk Scoring Pipeline

## 1. Business explanation

Every payment, transfer, login, and signup must be **scored for fraud risk in
real time** — typically under 100 ms — and a deny/allow/step-up decision
returned to the calling service. The pipeline must also support **batch
training**, **post-event analytics**, and **investigator workflows**.

This is the canonical "real-time + batch ML" hybrid system.

### Why it matters
- **Direct fraud loss**: every undetected stolen-card transaction is a chargeback + fee.
- **Operational cost**: false positives anger customers; reviews cost analyst time.
- **Compliance**: AML + sanctions screening overlap with fraud; some controls are *legal*, not business.
- **Adversarial**: fraudsters mutate within hours; rules must update fast.

### What goes wrong in production
- **Latency budget blown**: scoring adds 300 ms; merchant pulls integration.
- **Model drift**: yesterday's model misses today's fraud pattern.
- **Feature staleness**: velocity feature based on 1-hour-stale data misses bursts.
- **False positives**: legit customer blocked, support flooded.
- **Rule conflict**: rule A says ALLOW, rule B says DENY; ambiguous resolution.
- **Feedback loop poisoning**: confirmed-fraud labels delayed by 30 days, ML training stale.

---

## 2. Functional requirements

**Real-time scoring**
- Synchronous API: `POST /score` returns `{score, decision, reasons[]}` in <100 ms.
- Used by: payment auth, wallet transfer, login, signup.

**Rule management**
- Operators (risk team) author rules in a DSL or low-code UI.
- Rules have versions; rollback supported.
- Rule changes take effect within minutes, not deploys.

**Case management**
- Each declined or step-up event creates a `case`.
- Investigator reviews, marks fraud / not-fraud / inconclusive.
- Decision feeds back into model training.

**Model lifecycle**
- Train batch ML models (gradient boosting / neural) offline.
- Deploy as a feature; A/B test against current.
- Champion/challenger model evaluation.

**External integrations**
- Device fingerprinting vendor (e.g. Sift, ThreatMetrix).
- IP intelligence / geo (MaxMind).
- Sanctions / PEP databases.
- Card issuer 3DS RBA (Risk-Based Authentication) signals.

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Real-time scoring throughput** | 10k req/s sustained, 50k/s peak |
| **Real-time scoring latency** | p99 < 100 ms; p999 < 200 ms |
| **Availability** | 99.99% — every payment depends on it |
| **Consistency** | Eventual on features (seconds); strong on case state |
| **Auditability** | Every decision reproducible from inputs, model version, rule version |
| **Compliance** | Decisions explainable (GDPR Art 22, fair-lending laws) |

---

## 4. High-level architecture

- **Risk Service** (Spring Boot) — REST `POST /score`. Stateless.
- **Feature Store** (online) — Redis or Aerospike for sub-ms lookups.
- **Feature Store (offline)** — BigQuery / Snowflake for training.
- **Rule Engine** — Drools / Easy-Rules / OPA, hot-reloadable.
- **Model Server** — separate service or embedded ONNX runtime in-process.
- **Kafka** — event ingest (`payment.created`, `transfer.requested`, `login.attempt`, `device.event`) → feature pipelines.
- **Stream Processors** (Flink / Kafka Streams) — compute online features (velocity, aggregates).
- **Batch Pipelines** (Spark / dbt) — compute offline features, train models.
- **Case Management Service** — analysts' workflow.
- **Outbox + audit** — every decision persisted.

---

## 5. ASCII architecture diagram

```
   Caller (Payment / Transfer / Login svc)
        │ POST /score (sync, <100ms)
        ▼
   ┌────────────────────────────┐
   │   Risk Service             │
   │   (stateless, scaled)      │
   ├────────────────────────────┤
   │  ┌─────────┐  ┌─────────┐  │
   │  │ Feature │  │ Rule    │  │
   │  │ Fetcher │  │ Engine  │  │
   │  └────┬────┘  └────┬────┘  │
   │       │            │       │
   │       ▼            ▼       │
   │  ┌─────────────────────┐   │
   │  │  Decision Combiner  │   │
   │  │  (rules + ML)       │   │
   │  └─────────┬───────────┘   │
   └────────────┼───────────────┘
                │
                ▼
   ┌─────────────────────────────────────────┐
   │  Online Feature Store (Redis/Aerospike) │
   │  user_velocity_5m, device_seen_count,...│
   └────────────▲────────────────────────────┘
                │
   ┌────────────┴────────────┐
   │ Stream Processor (Flink)│ ← reads from Kafka events
   │ - velocity windows      │
   │ - aggregates            │
   │ - device graph signals  │
   └────────────▲────────────┘
                │
   ┌────────────┴─────────────────────────────────────┐
   │                   KAFKA                           │
   │ payment.created, transfer.requested, login.attempt│
   │ risk.scored, risk.case.created                    │
   └────────────────▲──────────────────────────────────┘
                    │
                    │ (audit + downstream)
                    │
   ┌────────────────┴─────────┐    ┌─────────────────┐
   │ Postgres                 │    │ Case Management │
   │ rule_version, model_ver, │    │ Service         │
   │ decision_audit, case     │    └────────┬────────┘
   └──────────────────────────┘             │
                                            ▼
                                  ┌────────────────────┐
                                  │ Analyst UI (cases) │
                                  └────────────────────┘
                                            │
                                            ▼  feedback labels
                          ┌───────────────────────────────────┐
                          │  Offline (Snowflake/BigQuery)     │
                          │  + Spark training → Model Registry│
                          └────────────┬──────────────────────┘
                                       │
                                       ▼
                                ┌─────────────┐
                                │ Model Server│ (or in-process ONNX)
                                └─────────────┘
```

---

## 6. Component-by-component

### Risk Service
Stateless. Hot-reloads rules and model versions from a config service. Strict
budget per call: ~10 ms feature fetch + ~30 ms model inference + ~10 ms rules
+ ~10 ms decision logic + safety margin.

### Online Feature Store
Sub-ms lookups, keyed by `userId`, `deviceId`, `cardToken`, `ipBlock`. TTL'd.
Updated by stream processor.

### Stream Processor (Flink/Kafka Streams)
Subscribes to event topics. Computes:
- **Velocity**: count(payments in last 5m by userId).
- **Amount aggregates**: sum(transfers in last 1h by userId).
- **Device signals**: count(distinct users on this device).
- **IP signals**: count(distinct cards from this IP).

Writes to online feature store. Idempotent on event ID.

### Rule Engine
Drools or in-house DSL. Rules expressed declaratively:
```
WHEN payment.amount > 10000 AND user.kycLevel < 3 THEN DENY "high_value_low_kyc"
WHEN feature.velocity_5m > 20 THEN STEP_UP "velocity"
```
Rules versioned in `rule_version` table; switch by config flag with seconds-level rollout.

### Model Server
Two options:
- **Embedded** (ONNX Runtime in-process): ultra-low latency, fewer moving parts, model size limit.
- **Separate service** (Triton, TF Serving): independent scaling and deploys, +20–40 ms overhead.

We pick embedded for the hot path; separate service for shadow/challenger models.

### Decision Combiner
Logic: rules can hard-DENY (legal/compliance); model produces risk score; final
decision is `max(rule severity, score-derived severity)`. Always returns
`reasons[]` for explainability.

### Case Management
Postgres-backed CRUD app for analysts. Generates training labels.

### Outbox / audit
Per foundations §1, §2. Decision audit captures input features, model version,
rule version, decision, reasons. Critical for regulatory explainability.

---

## 7. Data model

```sql
-- Decision audit (the most important table for compliance)
CREATE TABLE decision_audit (
    id              BIGSERIAL PRIMARY KEY,
    request_id      UUID NOT NULL UNIQUE,
    subject_type    VARCHAR(32) NOT NULL,      -- PAYMENT/TRANSFER/LOGIN/SIGNUP
    subject_id      VARCHAR(64) NOT NULL,
    user_id         BIGINT,
    decision        VARCHAR(16) NOT NULL,      -- ALLOW/STEP_UP/DENY
    score           NUMERIC(5,4),              -- 0.0000 .. 1.0000
    reasons         JSONB NOT NULL,            -- [{code, weight}]
    rule_version    INT NOT NULL,
    model_version   VARCHAR(64) NOT NULL,
    features_used   JSONB NOT NULL,            -- snapshot for replay
    latency_ms      INT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_decision_subject ON decision_audit(subject_type, subject_id);
CREATE INDEX idx_decision_user_created ON decision_audit(user_id, created_at);

-- Rule definitions, versioned
CREATE TABLE rule_version (
    id              SERIAL PRIMARY KEY,
    name            VARCHAR(128) NOT NULL,
    expression      TEXT NOT NULL,             -- DSL or Drools
    severity        VARCHAR(16) NOT NULL,      -- ALLOW/STEP_UP/DENY
    enabled         BOOLEAN NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by      VARCHAR(64) NOT NULL
);
CREATE INDEX idx_rule_enabled ON rule_version(enabled, name);

-- Model registry
CREATE TABLE model_version (
    version         VARCHAR(64) PRIMARY KEY,
    artifact_uri    VARCHAR(256) NOT NULL,    -- s3://...
    metrics         JSONB NOT NULL,
    deployed_at     TIMESTAMPTZ,
    rolled_back_at  TIMESTAMPTZ,
    is_active       BOOLEAN NOT NULL DEFAULT false
);

-- Cases (analyst workflow)
CREATE TABLE risk_case (
    id              UUID PRIMARY KEY,
    decision_audit_id BIGINT NOT NULL REFERENCES decision_audit(id),
    user_id         BIGINT,
    state           VARCHAR(16) NOT NULL,     -- OPEN/IN_REVIEW/CLOSED
    label           VARCHAR(32),              -- FRAUD/NOT_FRAUD/INCONCLUSIVE
    label_at        TIMESTAMPTZ,
    label_by        VARCHAR(64),
    notes           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX idx_case_open ON risk_case(state) WHERE state IN ('OPEN','IN_REVIEW');
```

### Constraints
- `request_id UNIQUE` on decision_audit — idempotent scoring (same request → same decision lookup possible).
- `features_used` JSONB stores the *snapshot* — feature values at decision time. Critical for replay and auditing why a decision was made.

### Transaction boundaries
- Scoring is **read-mostly**: feature fetch (Redis) + model inference + rule eval. Single DB write to `decision_audit`.
- Case creation is async via Kafka (`risk.case.created.v1` consumed by case service).

---

## 8. API design

### Score
```
POST /v1/score
Headers:
  Authorization: Bearer <serviceJwt>
  Idempotency-Key: <subjectId>-<eventType>
Body:
{
  "subjectType": "PAYMENT",
  "subjectId":   "pay_77ab",
  "userId":      99,
  "context": {
    "amount":      { "value": 5000, "currency": "EUR" },
    "deviceId":    "dev-abc",
    "ip":          "203.0.113.10",
    "merchantId":  442,
    "cardToken":   "tok_xyz",
    "is3DS":       true
  }
}
```

Response:
```
200 OK
{
  "decision": "ALLOW",        // ALLOW | STEP_UP | DENY
  "score":    0.0312,
  "reasons":  [
    { "code": "low_velocity",      "weight": -0.2 },
    { "code": "trusted_device",    "weight": -0.3 }
  ],
  "ruleVersion":  44,
  "modelVersion": "gbdt-v17"
}
```

### Get decision (audit)
```
GET /v1/decisions/{requestId}
→ full decision_audit row
```

### Case management
```
GET  /v1/cases?state=OPEN
PATCH /v1/cases/{id}   { "label": "FRAUD", "notes": "..." }
```

### Errors
| HTTP | code | when |
|------|------|------|
| 400 | `validation_error` |  |
| 503 | `score_unavailable` | model down, no fallback configured |
| 504 | `feature_timeout` | online store slow |

---

## 9. Event design

| Topic | Key | Schema |
|-------|-----|--------|
| `risk.scored.v1` | `subjectId` | full decision audit |
| `risk.case.created.v1` | `userId` | when STEP_UP/DENY warrants a case |
| `risk.label.applied.v1` | `caseId` | when analyst labels |
| `feature.update.v1` | `entityKey` | from stream processor → online store |
| `model.deployed.v1` | `modelVersion` | model rollouts |
| `audit.risk.v1` | `requestId` | full immutable audit, S3 mirrored |

### Partitioning
- `risk.scored.v1` keyed by `subjectId` (payment/transfer ID) for downstream order.
- `feature.update.v1` keyed by `entityKey` (e.g. `user:99`, `device:abc`) so the
  same entity's updates are ordered.

### Retry
Online feature pipeline is at-least-once; downstream features dedupe by event
ID. Decision audit is idempotent on `request_id`.

---

## 10. Consistency strategy

| Boundary | Guarantee |
|----------|-----------|
| Decision per request | Strong: deterministic given (features snapshot, rule_version, model_version) |
| Online features | Eventual (Kafka → Flink → Redis), seconds-level lag acceptable |
| Offline features | Eventual (batch nightly) |
| Rule rollout | Eventual: config service push, ~30s for full fleet |
| Model deployment | Strong-ish: pinned per-instance until pulled; canary first |
| Case state | Strong: Postgres tx |

### Replay & explainability
Every decision stored with the input feature snapshot, rule version, and model
version. Re-running the same combo deterministically produces the same
decision. Critical for:
- Customer disputes ("why was I declined?").
- Regulator inquiries.
- A/B tests (replay traffic against challenger model offline).

### Avoiding bad decisions
- Hard rules (legal/compliance) override the model. Model can never overrule a sanctions hit.
- A new model deploys via canary (1% → 10% → 50% → 100%) with metric guardrails (decline rate, p99 latency, false-positive rate). Auto-rollback on breach.

---

## 11. Failure scenarios

| Scenario | Design response |
|----------|-----------------|
| Online feature store latency spikes | Circuit breaker; default features used (treated as "unknown" — typically DENY for high-risk events, ALLOW for low). Decision audit records `degraded=true`. |
| Model server returns wrong types after deploy | Strict input/output validation in inference wrapper; deploy aborted if validation fails canary. |
| Stream processor falls behind by 30 minutes | Online features stale → false positives or false negatives. Alert on Flink consumer lag; consumers scaled up; if extreme, fall back to in-line synchronous feature compute (slow but accurate). |
| Rule with infinite loop in DSL | DSL has hard execution timeout (e.g. 10 ms per rule). Rule that exceeds is auto-disabled with alert. |
| Two scorers race for same `request_id` | UNIQUE on `request_id` → second insert no-op, returns first's decision (idempotent). |
| Adversary discovers a rule and works around it | Rule auto-disabled too aggressively → loophole. Mitigation: shadow rules (compute decision but don't enforce), monitor lift, then enforce. |
| Customer disputes decision | Pull `decision_audit` by `request_id`, replay locally, explain via reasons. Provide GDPR-compliant explanation. |
| Bad model rollout: false positive rate doubles | Canary catches via guardrail metric; auto-rollback to previous `model_version`. |
| Sanctions list update missed | Daily refresh job alert; pre-update list is stale, but compliance hard-rule still runs against it. Manual refresh on detection. |
| Case backlog explodes (analyst throughput exceeded) | Auto-prioritisation by score + amount + customer value; SLA dashboard. Degrades gracefully — older low-risk cases auto-close after N days with reason "expired". |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.paysafe.risk
├── api
│   ├── ScoreController.java
│   ├── DecisionController.java
│   └── dto/...
├── service
│   ├── ScoringService.java          (the orchestrator)
│   ├── FeatureFetcher.java
│   ├── RuleEngineService.java
│   ├── ModelInferenceService.java
│   ├── DecisionCombiner.java
│   └── DecisionAuditWriter.java
├── domain
│   ├── DecisionAudit.java
│   └── enums...
├── repository / infra
│   ├── kafka/RiskScoredPublisher.java
│   ├── kafka/EventIngestListener.java       (for stream-processor approach)
│   ├── redis/OnlineFeatureStore.java
│   └── http/...
├── rules
│   ├── RuleRepository.java
│   ├── DroolsConfig.java
│   └── HotReloader.java
├── model
│   ├── OnnxRunner.java
│   └── ModelRegistryClient.java
├── case
│   ├── CaseService.java
│   └── ...
└── RiskApplication.java

com.paysafe.risk.streaming    (Flink jobs, separate deployable)
├── PaymentVelocityJob.java
├── DeviceGraphJob.java
└── ...
```

### Tests
- Property test: any input + same versions → same decision.
- Latency test: 95% under 60 ms with mocked deps.
- Rule conflict test: hard DENY overrides ML ALLOW.
- Stream processor: ordered events into Flink → expected feature values.
- Canary test: deploy challenger, verify shadow scoring records both decisions.

---

## 13. Code skeletons

### Score controller

```java
@RestController
@RequestMapping("/v1/score")
@RequiredArgsConstructor
public class ScoreController {

    private final ScoringService scoring;

    @PostMapping
    public ScoreResponse score(@RequestHeader("Idempotency-Key") String key,
                               @Valid @RequestBody ScoreRequest req) {
        return scoring.score(UUID.fromString(key), req);
    }
}
```

### Scoring service (the hot path)

```java
@Service
@RequiredArgsConstructor
public class ScoringService {

    private final FeatureFetcher features;
    private final RuleEngineService rules;
    private final ModelInferenceService model;
    private final DecisionCombiner combiner;
    private final DecisionAuditWriter audit;
    private final MeterRegistry metrics;
    private final Clock clock;

    public ScoreResponse score(UUID requestId, ScoreRequest req) {
        long start = System.nanoTime();

        // 1. Fetch features (parallel where possible)
        FeatureSnapshot fs = features.fetch(req);

        // 2. Run rules — may short-circuit with hard DENY
        RuleResult rr = rules.evaluate(req, fs);
        if (rr.severity() == Severity.HARD_DENY) {
            return finalize(requestId, req, fs, rr, null, start);
        }

        // 3. Model inference
        ModelResult mr = model.infer(req, fs);

        // 4. Combine
        Decision d = combiner.combine(rr, mr);

        return finalize(requestId, req, fs, rr, mr, d, start);
    }

    private ScoreResponse finalize(UUID requestId, ScoreRequest req, FeatureSnapshot fs,
                                   RuleResult rr, ModelResult mr, Decision d, long start) {
        long latencyMs = (System.nanoTime() - start) / 1_000_000;
        metrics.timer("risk.score.latency", "decision", d.decision().name())
               .record(latencyMs, TimeUnit.MILLISECONDS);

        audit.writeAsync(DecisionAudit.builder()
                .requestId(requestId)
                .subjectType(req.subjectType())
                .subjectId(req.subjectId())
                .userId(req.userId())
                .decision(d.decision())
                .score(mr != null ? mr.score() : null)
                .reasons(d.reasons())
                .ruleVersion(rr.version())
                .modelVersion(mr != null ? mr.modelVersion() : "none")
                .featuresUsed(fs.toJson())
                .latencyMs((int) latencyMs)
                .createdAt(clock.instant())
                .build());

        return new ScoreResponse(d.decision(), d.reasons(), rr.version(),
                mr != null ? mr.modelVersion() : "none");
    }
}
```

### Feature fetcher (parallel Redis lookups)

```java
@Component
@RequiredArgsConstructor
public class FeatureFetcher {

    private final OnlineFeatureStore store;
    private final Executor featureExecutor;        // bounded pool

    public FeatureSnapshot fetch(ScoreRequest req) {
        var velocityF  = supplyAsync(() -> store.get("user:" + req.userId() + ":velocity_5m"), featureExecutor);
        var deviceF    = supplyAsync(() -> store.get("device:" + req.context().deviceId()),  featureExecutor);
        var ipF        = supplyAsync(() -> store.get("ip:" + req.context().ip()),            featureExecutor);
        var cardF      = supplyAsync(() -> store.get("card:" + req.context().cardToken()),   featureExecutor);

        try {
            return new FeatureSnapshot(
                velocityF.get(20, TimeUnit.MILLISECONDS),
                deviceF.get(20,   TimeUnit.MILLISECONDS),
                ipF.get(20,       TimeUnit.MILLISECONDS),
                cardF.get(20,     TimeUnit.MILLISECONDS));
        } catch (TimeoutException to) {
            // Use defaults — flagged degraded
            return FeatureSnapshot.degraded();
        } catch (Exception e) {
            throw new FeatureFetchException(e);
        }
    }
}
```

### Rule engine (hot reload)

```java
@Service
public class RuleEngineService {

    private volatile KieContainer kie;
    private volatile int currentVersion;

    @PostConstruct
    void load() { reload(); }

    public RuleResult evaluate(ScoreRequest req, FeatureSnapshot fs) {
        KieSession session = kie.newKieSession();
        try {
            session.insert(req);
            session.insert(fs);
            var verdict = new RuleVerdict();
            session.setGlobal("verdict", verdict);
            session.fireAllRules();
            return new RuleResult(verdict.severity(), verdict.reasons(), currentVersion);
        } finally {
            session.dispose();
        }
    }

    @EventListener
    public void onRuleVersionChange(RuleVersionChangedEvent e) {
        reload();
    }

    synchronized void reload() {
        // load latest rule_version rows, compile via KieServices
        ...
        currentVersion = newVer;
        kie = newContainer;
    }
}
```

### Model inference (ONNX in-process)

```java
@Service
public class ModelInferenceService {

    private volatile OrtSession session;
    private volatile String modelVersion;

    public ModelResult infer(ScoreRequest req, FeatureSnapshot fs) {
        try {
            float[] input = featureVector(req, fs);   // model-specific encoding
            try (var tensor = OnnxTensor.createTensor(env, FloatBuffer.wrap(input), new long[]{1, input.length})) {
                Map<String, OnnxTensor> inputs = Map.of("features", tensor);
                try (var out = session.run(inputs)) {
                    float score = ((float[][]) out.get(0).getValue())[0][0];
                    return new ModelResult(score, modelVersion);
                }
            }
        } catch (Exception e) {
            throw new InferenceFailedException(e);
        }
    }
}
```

### Stream processor (Flink — sketch)

```java
public class PaymentVelocityJob {

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();

        var src = KafkaSource.<PaymentCreated>builder()
                .setBootstrapServers("kafka:9092")
                .setTopics("payment.created.v1")
                .setGroupId("risk-velocity")
                .setValueOnlyDeserializer(new PaymentCreatedDeserializer())
                .build();

        env.fromSource(src, WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5)),
                "payments")
           .keyBy(PaymentCreated::userId)
           .window(SlidingProcessingTimeWindows.of(Time.minutes(5), Time.seconds(10)))
           .aggregate(new CountAggregator())
           .addSink(new RedisSink<>("user:%d:velocity_5m"));

        env.execute("payment-velocity-5m");
    }
}
```

### Decision audit writer (async to keep hot path fast)

```java
@Component
public class DecisionAuditWriter {

    private final BlockingQueue<DecisionAudit> queue = new LinkedBlockingQueue<>(100_000);
    private final ExecutorService writer = Executors.newSingleThreadExecutor();

    @PostConstruct
    void start() {
        writer.submit(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                List<DecisionAudit> batch = new ArrayList<>(500);
                queue.drainTo(batch, 500);
                if (batch.isEmpty()) { Thread.sleep(10); continue; }
                repo.batchInsert(batch);                // also publishes audit kafka topic
            }
        });
    }

    public void writeAsync(DecisionAudit a) {
        if (!queue.offer(a)) {
            // queue full — log + drop is safer than blocking the request thread
            log.warn("decision_audit queue full; dropping (will reconcile from kafka)");
            riskScoredPublisher.publish(a);   // direct publish so we don't lose audit
        }
    }
}
```

> **Important:** the audit writer trades strict per-request consistency for
> latency. The scoring response can return *before* the audit row is committed.
> The audit must still be durable — published to Kafka in the same async path.
> S3 archive is the legal record.

### Integration test (rule + model combined)

```java
@Test
void hardRuleOverridesModelAllow() {
    when(model.infer(any(), any())).thenReturn(new ModelResult(0.01f, "v17"));
    deployRule("WHEN amount > 50000 THEN HARD_DENY \"too_high\"");

    var req = paymentScoreRequest(amount = 60_000);
    var resp = scoring.score(UUID.randomUUID(), req);

    assertThat(resp.decision()).isEqualTo(Decision.DENY);
    assertThat(resp.reasons()).extracting("code").contains("too_high");
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "Real-time scoring under 100 ms backed by a sub-ms online feature store, plus
> a stream-processing pipeline (Flink) that maintains the features. Rules and
> ML models combined: rules can hard-override (legal/compliance), model
> contributes a score, decision combiner merges with reasons. Every decision
> stored with the input snapshot + rule + model versions for replay and
> explainability — that's the GDPR / regulator requirement. Models trained
> offline in Snowflake/BigQuery, deployed via canary with auto-rollback on
> guardrail breach. Cases generated for any non-ALLOW decision worth review;
> analyst labels feed back into training, closing the loop."

### 10-minute deep dive
1. Latency budget breakdown (10/30/10/10/safety = ~70 ms).
2. Online vs offline feature store split — why both.
3. Hot path: feature fetch → rules → model → combine → audit.
4. Rules vs ML — when to use which.
5. Replay and explainability via decision_audit.
6. Model lifecycle: train, register, canary, rollback.
7. Stream processor for online features; idempotency on event ID.
8. Failure modes: feature timeout, model bad deploy, stream lag, sanctions miss.

### Tradeoffs
- **Embedded ONNX vs separate model server**: embedded saves 20–40 ms but
  couples deploys; separate gives independent scaling but adds a hop. Embedded
  for hot path, separate for shadow.
- **Rules vs ML**: rules are explainable and editable in minutes; ML catches
  subtler patterns. Combined system uses rules as guardrails and ML as the
  main signal.
- **Async audit vs sync**: async keeps p99 fast but risks loss on crash —
  mitigated by Kafka publish in the same path.
- **Hot reload vs deploy**: hot reload of rules wins for iteration speed but
  needs careful versioning and shadow testing.

### Senior-level details
- "Hard rules are the only ones that override ML — and only for legal /
  compliance reasons. We never let a soft rule veto the model silently."
- "Decision audit captures the *features used*, not just IDs — that's what
  makes replay possible months later."
- "Canary checks include both production metrics (decline rate, FP rate) and
  shadow comparison against the current model — auto-rollback on either."
- "Stream processor is at-least-once; we accept the rare double-count in
  velocity because the alternative (exactly-once Flink) is operational pain
  for marginal value."
- "Cases are SLA'd; if backlog grows, we auto-close low-priority ones with
  audit, not silently drop."

### Mistakes to avoid saying
- "We use ML for everything" — without rules, you can't reason about
  compliance constraints.
- "We don't need to log features, just the decision" — ruins replay.
- "Models update in real time" — they don't; data comes in real time, models
  retrain in batch.
- "We use exactly-once streaming" — overkill; idempotency on event ID is the
  pragmatic answer.

---

## 15. 15 hard interviewer questions

### Q1. The model says ALLOW (0.05 risk score) but a hard rule says DENY (sanctions hit). What does the system do?
**A:** Hard rules always win. The combiner returns DENY with reasons including the sanctions code. Model score stored in audit but not enforced. This is non-negotiable: legal compliance trumps probabilistic models.

### Q2. The online feature store goes down. What's the behavior?
**A:** Circuit breaker opens after threshold. Feature fetcher returns `degraded` defaults. Decision combiner downgrades model influence (low confidence) and falls back to rule-only. Decision flagged `degraded=true` in audit. Configurable policy: refuse high-risk subjects (DENY), allow low-risk. Alerts page on-call. Caller services see normal API responses (no errors).

### Q3. How do you ensure decisions are reproducible 6 months later for a regulator?
**A:** `decision_audit` row contains: full feature snapshot, rule_version, model_version, decision, reasons, latency. Rule definitions and model artifacts are versioned and retained. Replaying = run scoring with the snapshot + same rule/model versions → identical decision. Models are not deleted; rolled-back models stay accessible.

### Q4. Can the model be deployed without our team knowing? What controls?
**A:** No. Model deployment goes through model registry CI: artifact signed, hash checked, canary with guardrails (FP rate, p99 latency, decline rate). Auto-rollback triggers on any guardrail breach. Manual sign-off required for >5% rollout. All deploys logged with operator identity.

### Q5. Latency budget: 100 ms. Where does the time go?
**A:** Network in (5) + feature fetch parallel (~20) + rule eval (~10) + model inference (~30) + decision logic (5) + audit handoff async (3) + network out (5) = ~78 ms. Headroom for GC pauses and tail amplification. We measure each segment and alert on per-segment p99 regression.

### Q6. The model has a fairness bug — declines a protected class disproportionately. How do we detect and fix?
**A:** Detection: monitoring dashboard for decision rates segmented by demographic proxy (don't store protected attributes; use indirect signals). Statistical tests run in batch nightly. Fix: re-train with fairness constraints (e.g. demographic parity), re-deploy via canary. Existing decisions reviewed manually if regulatory exposure. Process documented for compliance.

### Q7. A rule has a 100ms execution time due to a regex. What happens?
**A:** Per-rule execution timeout (e.g. 10 ms) inside the engine. Rule that exceeds is skipped with `rule_timeout` reason; alert fires. Rule auto-disabled after N timeouts. Rule author notified. Mitigates DoS-via-rule and prevents one bad rule from cascading.

### Q8. How do you do A/B testing of a new model in production?
**A:** Shadow mode first: new model runs alongside current, output recorded but not enforced. Compare decisions and drift over a week. Then canary (1% of real traffic) with guardrails. Promote progressively (10% → 50% → 100%) with manual approvals at each step. Rollback button visible. Metrics dashboard pinned.

### Q9. Feature drift: the model trained on last quarter's data underperforms now. How do you detect?
**A:** Continuous evaluation. Daily batch job scores recent decisions against confirmed labels (when available) — precision/recall by month. Feature drift detection (PSI, KS-test on input distributions). When drift > threshold, alert risk team to retrain. Auto-trigger retraining pipeline; manual review of new model before promotion.

### Q10. The stream processor for `velocity_5m` falls behind by 30 minutes. What do real-time scores look like?
**A:** Online feature is stale — velocity feature undercounts recent events. Could miss bursts. Mitigation: monitor Flink consumer lag; alert at 1 minute lag, page at 5. Fall-back computation in the scoring service: if lag > threshold, compute velocity in-process from a Redis sorted-set of recent event timestamps (slower but accurate). Slow-path triggers only when needed.

### Q11. Adversaries find a loophole — they discover that transactions just below the velocity threshold pass. How do you respond?
**A:** Detection: anomaly in below-threshold transaction rate. Counter-measure: add a continuous score (smooth function) instead of hard threshold. Re-train model with adversarial examples. Deploy via canary. Long-term: shadow rules that detect "right at the edge" patterns; promote when proven.

### Q12. Case load explodes — analysts can't keep up. What's the design response?
**A:** Auto-prioritisation: open cases ordered by score × amount × user_value. Lowest-risk cases auto-close after N days with reason "expired_low_risk". Capacity alerts before backlog exceeds SLA. Long-term: tighten or relax STEP_UP/DENY thresholds based on case volume vs accuracy.

### Q13. We integrate with a 3rd-party device fingerprinting vendor. They go down. What's the impact?
**A:** Device feature missing → defaults applied, decision marked degraded. Configurable per integration: hard fail (DENY) for high-risk subjects, soft fail (proceed without) for low-risk. SLA with vendor + circuit breaker. Long-term: dual-vendor strategy or in-house fallback signals (UA + IP + browser hints).

### Q14. The audit table grows 100 GB/day. What's your retention strategy?
**A:** Hot: 7 days in Postgres for fast lookup by request_id. Warm: 90 days in read replica or partition-by-day. Cold: 7+ years in S3 (Object Lock for compliance) as Parquet, queryable via Athena. The audit Kafka topic is the durable spine — Postgres is just the queryable hot index.

### Q15. A customer disputes a denial: "why was my €100 transfer blocked?" What do you tell them and how?
**A:** Pull `decision_audit` by `request_id`. The reasons array contains explainable codes ("unusual_recipient", "high_velocity_5m"). Translate into customer-facing language via a code dictionary curated by risk + legal. Customer-service tooling exposes redacted explanation. GDPR Article 22 requires we offer a path to human review — that's the case management workflow.

---

### Quick recall card

```
HOT PATH       feature fetch (parallel) → rules → model → combine → async audit
LATENCY        ~70ms p99; budget broken down per segment
RULES vs ML    hard rules override model (legal); ML drives main score
REPLAY         decision_audit holds feature snapshot + rule_v + model_v
FEATURES       online (Redis) updated by Flink at-least-once; offline (Snowflake) for training
LIFECYCLE      model: shadow → canary → promote → guardrail rollback
CASES          generated for STEP_UP/DENY worth review; analyst labels feed back to training
```
