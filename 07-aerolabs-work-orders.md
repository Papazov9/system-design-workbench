# 07 — Aerolabs: Aircraft Maintenance Work-Order System

## 1. Business explanation

An MRO (Maintenance, Repair, Overhaul) provider — Lufthansa Technik,
Aerolabs, ST Engineering — runs hangars where aircraft come for scheduled
checks (A-check, C-check, D-check) and unscheduled repairs. The **work-order
system** is the operational backbone: it represents the *intent* to perform a
maintenance task, the *task cards* that compose it, the *technicians* assigned,
the *parts* used, the *signatures* applied, and the *records* shipped to the
operator (airline) and the regulator (EASA / FAA Part 145).

A work order can run for **hours to weeks**, span dozens of mechanics across
shifts, consume hundreds of parts, and produce a legally binding maintenance
record. Errors here ground aircraft and trigger audits.

### Why it matters
- **Safety-critical**: an unsigned task means a part isn't legally certified for flight.
- **Regulatory**: EASA Part 145 / FAA 14 CFR Part 145 — every action must be traceable to a certified technician, with the rev of the work card used.
- **Operational**: hangar slot is expensive; delays cascade.
- **Financial**: airlines pay per work order; errors mean rework, no charge.

### What goes wrong in production
- **Signature missing on a critical task** → aircraft can't be released.
- **Wrong part installed** → AOG (Aircraft on Ground), grounding the fleet.
- **Concurrent edits** by two mechanics on same task → conflicting signatures.
- **Stale work card revision** used → not legally valid.
- **Lost paper trail** during a shift handover.
- **System outage during release-to-service** → aircraft can't depart, gate fees.

---

## 2. Functional requirements

**Planner / Engineer actions**
- Create work order from maintenance program (e.g. "C-check on D-AIBL").
- Decompose into task cards (each with task description, est. hours, required certs).
- Assign mechanics by qualification.
- Approve modifications, defer items (MEL — Minimum Equipment List).

**Mechanic actions**
- View assigned tasks.
- Start / pause / complete a task.
- Record findings (fault discovered during inspection).
- Request parts (links to inventory system, see system 08).
- Sign off task (digital signature with cert).

**Inspector / quality actions**
- Buy-back inspection on critical tasks (second signature).
- Release-to-service certification (the final signoff).

**External integrations**
- Operator MIS (airline maintenance system) — pulls in AMP (Aircraft Maintenance Program).
- Parts inventory (system 08) — reservation + consumption.
- Workflow orchestrator (system 09) — long-running coordination across functions.
- Regulator export (EASA Form 1, FAA 8130-3).
- Identity / certification authority (mechanic licenses).

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Throughput** | Modest: ~10k tasks/sec is *not* the issue. ~50 concurrent users per hangar; ~50 hangars. Total ~2500 concurrent users. |
| **Latency** | p99 < 500 ms for UI actions. |
| **Availability** | 99.9% during shifts; 99.99% during release-to-service window. |
| **Consistency** | **Strong** on signatures and state transitions. Zero tolerance for ambiguity. |
| **Durability** | **Zero loss**, ever. Records retained per regulator (often life-of-aircraft + 2 years for some, 24 months minimum). |
| **Security** | mTLS, certificate-based mechanic auth, signed actions. |
| **Auditability** | **Total**: every action by who, when, with what cert, on what work-card revision. |

> **Important framing**: this is *not* a high-throughput consumer system. Scale
> is modest. The hard problems are correctness, traceability, long-running
> state, and integration with regulator-mandated artifacts.

---

## 4. High-level architecture

- **Work Order Service** (Spring Boot) — core state machine.
- **Postgres** — `work_order`, `task_card`, `task_action`, `signature`, `finding`, `outbox`.
- **Identity / Cert Service** — mechanic identity + cert validity.
- **Parts Service** (system 08) — inventory + reservation.
- **MRO Orchestrator** (system 09) — long-running workflows.
- **Document Service** — PDF generation for regulator forms.
- **Kafka / RabbitMQ** — events for downstream BI, operator notifications.
- **Object Storage** (S3 with Object Lock) — signed records, immutable.
- **Audit log** — append-only.
- **Observability** — Prometheus, Loki.

---

## 5. ASCII architecture diagram

```
   Tablets / Workstations on hangar floor
       │ HTTPS + mTLS + cert-based auth
       ▼
   ┌─────────────────────┐
   │  API Gateway        │
   └─────┬───────────────┘
         ▼
   ┌─────────────────────────────┐
   │  Work Order Service         │
   │  (state machine, signatures)│
   └─┬────┬────┬────┬────────────┘
     │    │    │    │
     ▼    ▼    ▼    ▼
 ┌────┐┌────┐┌────────┐┌────────────┐
 │ID  ││Cert││Parts   ││ Document   │
 │svc ││svc ││Svc(#08)││ Svc (PDFs) │
 └────┘└────┘└────────┘└────────────┘
                              │
                              ▼
                       ┌────────────────────┐
                       │ Object Storage S3  │
                       │ (Object Lock WORM) │
                       └────────────────────┘

   ┌──────────────────────────────────┐
   │   Postgres                       │
   │ work_order, task_card,           │
   │ task_action, signature, finding, │
   │ outbox, audit_log                │
   └──────┬───────────────────────────┘
          │
          ▼
   ┌─────────────┐
   │ Outbox Pub. │
   └──────┬──────┘
          ▼
   ┌──────────────────────────────────────────┐
   │            KAFKA / RabbitMQ              │
   │ workorder.created/updated/closed         │
   │ task.signed, finding.created             │
   │ release.to.service                       │
   └──────────┬─────────────────────┬─────────┘
              ▼                     ▼
       ┌──────────────┐      ┌─────────────┐
       │ Operator     │      │ MRO         │
       │ MIS export   │      │ Orchestrator│
       │              │      │ (system 09) │
       └──────────────┘      └─────────────┘
```

---

## 6. Component-by-component

### Work Order Service
Owns the state machine and the persistence. Stateless app servers; state lives
in Postgres. All signature actions are atomic single-row writes with
optimistic locking.

### Postgres
Not sharded — scale doesn't demand it. Strong consistency on a single primary
with synchronous replica for HA.

### Identity & Cert services
Mechanic identity (typically OIDC against corporate IdP) plus a separate cert
service that exposes "is mechanic 12345 currently certified for ATA chapter
32 work?". Cert validity must be checked at signature time, not just at login.

### Object Storage
Signed PDFs (EASA Form 1, EASA Form 100, FAA 8130-3, release certificates)
are generated by Document Service and uploaded to S3 with Object Lock in
**Compliance Mode** for the legal retention period. Once written, they cannot
be deleted.

### Outbox / audit / Kafka
Per foundations §1, §2. Audit topic mirrored to S3 for immutable record.

---

## 7. Data model

```sql
CREATE TABLE work_order (
    id              UUID PRIMARY KEY,
    wo_number       VARCHAR(32) NOT NULL UNIQUE,    -- human-readable, e.g. "WO-2025-04421"
    aircraft_reg    VARCHAR(16) NOT NULL,           -- e.g. "D-AIBL"
    aircraft_type   VARCHAR(16) NOT NULL,           -- e.g. "A320"
    operator_id     BIGINT NOT NULL,                -- airline
    work_type       VARCHAR(32) NOT NULL,           -- A_CHECK / C_CHECK / D_CHECK / LINE / UNSCHEDULED
    state           VARCHAR(32) NOT NULL,           -- DRAFT/PLANNED/IN_PROGRESS/HOLD/READY_FOR_RTS/CLOSED/CANCELLED
    planned_start   TIMESTAMPTZ NOT NULL,
    planned_end     TIMESTAMPTZ NOT NULL,
    actual_start    TIMESTAMPTZ,
    actual_end      TIMESTAMPTZ,
    hangar_slot     VARCHAR(32),
    rts_at          TIMESTAMPTZ,                    -- release-to-service timestamp
    rts_by_user_id  BIGINT,
    rts_cert_id     VARCHAR(64),                    -- mechanic's certifying staff number
    version         INT NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by      BIGINT NOT NULL
);
CREATE INDEX idx_wo_state ON work_order(state);
CREATE INDEX idx_wo_aircraft ON work_order(aircraft_reg, planned_start);

CREATE TABLE task_card (
    id              UUID PRIMARY KEY,
    work_order_id   UUID NOT NULL REFERENCES work_order(id),
    task_card_ref   VARCHAR(64) NOT NULL,           -- e.g. "AMM 32-11-00 P/B 401"
    revision        VARCHAR(16) NOT NULL,           -- revision used (must be current)
    title           VARCHAR(256) NOT NULL,
    ata_chapter     INT NOT NULL,                   -- e.g. 32 (landing gear)
    sequence        INT NOT NULL,                   -- ordering within WO
    requires_inspection BOOLEAN NOT NULL DEFAULT false,
    state           VARCHAR(32) NOT NULL,           -- PENDING/IN_PROGRESS/COMPLETED/INSPECTED/DEFERRED
    estimated_hours NUMERIC(6,2),
    actual_hours    NUMERIC(6,2),
    deferred_reason VARCHAR(256),
    version         INT NOT NULL DEFAULT 0,
    UNIQUE (work_order_id, task_card_ref, sequence)
);
CREATE INDEX idx_task_wo_state ON task_card(work_order_id, state);

-- Append-only action log for each task card
CREATE TABLE task_action (
    id              BIGSERIAL PRIMARY KEY,
    task_card_id    UUID NOT NULL REFERENCES task_card(id),
    user_id         BIGINT NOT NULL,
    cert_id         VARCHAR(64),                    -- snapshot of cert at action time
    action_type     VARCHAR(32) NOT NULL,           -- START/PAUSE/COMPLETE/SIGN/INSPECT_PASS/INSPECT_FAIL/DEFER
    notes           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    idempotency_key VARCHAR(64) NOT NULL,
    UNIQUE (task_card_id, idempotency_key)
);
CREATE INDEX idx_action_task ON task_action(task_card_id, created_at);

CREATE TABLE signature (
    id              UUID PRIMARY KEY,
    task_card_id    UUID NOT NULL REFERENCES task_card(id),
    user_id         BIGINT NOT NULL,
    cert_id         VARCHAR(64) NOT NULL,
    signature_type  VARCHAR(16) NOT NULL,           -- MECHANIC / INSPECTOR / RTS
    signed_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    signature_hash  CHAR(64) NOT NULL,              -- sha256 of payload + cert + ts
    UNIQUE (task_card_id, signature_type)           -- one of each type per task
);

CREATE TABLE finding (
    id              UUID PRIMARY KEY,
    task_card_id    UUID NOT NULL REFERENCES task_card(id),
    description     TEXT NOT NULL,
    severity        VARCHAR(16) NOT NULL,           -- INFO / MINOR / MAJOR / CRITICAL
    state           VARCHAR(32) NOT NULL,           -- OPEN / DISPOSITIONED / DEFERRED / CLOSED
    disposition     TEXT,
    created_by      BIGINT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at       TIMESTAMPTZ
);

-- foundations §1 and §2
CREATE TABLE idempotency_record (...);
CREATE TABLE outbox_event (...);
```

### Constraints
- `UNIQUE(task_card_id, signature_type)` — only one mechanic signature per task; one inspector signature per task. Hard guarantee.
- `task_action` is append-only — never UPDATE, never DELETE. Defer/correct via new actions.
- `signature.signature_hash` — cryptographic seal; tampering detectable.

### Transaction boundaries
- Single state transition (`task_card.state`) + insert `task_action` + insert `signature` (when applicable) + insert outbox = one tx.
- Release-to-service is one big tx that asserts: all required tasks COMPLETED, all critical findings CLOSED, all required signatures present. Then sets `work_order.state = CLOSED`, `rts_*` fields, generates the EASA Form 1 PDF and uploads to S3 (after commit, via post-commit hook).

---

## 8. API design

### Create work order
```
POST /v1/work-orders
Body: {
  "aircraftReg": "D-AIBL",
  "aircraftType": "A320",
  "operatorId": 42,
  "workType": "C_CHECK",
  "plannedStart": "2025-05-20T08:00:00Z",
  "plannedEnd":   "2025-06-02T18:00:00Z",
  "hangarSlot":   "H3-05"
}
```

### Add task card
```
POST /v1/work-orders/{id}/task-cards
Body: {
  "taskCardRef": "AMM 32-11-00 P/B 401",
  "revision":    "REV 12 (2025-03-01)",
  "title":       "Landing gear inspection",
  "ataChapter":  32,
  "sequence":    1,
  "requiresInspection": true,
  "estimatedHours": 4.5
}
```

### Start a task
```
POST /v1/task-cards/{id}/actions
Headers: Idempotency-Key: act-<uuid>
Body: { "actionType": "START" }
```

### Sign a task (mechanic)
```
POST /v1/task-cards/{id}/signatures
Headers: Idempotency-Key: sig-<uuid>
Body: {
  "signatureType": "MECHANIC",
  "stepUpToken":   "<biometric/pin token>"   // re-auth at signature
}
```

### Inspector buy-back
```
POST /v1/task-cards/{id}/signatures
Body: { "signatureType": "INSPECTOR", "outcome": "PASS" }
```

### Release-to-service
```
POST /v1/work-orders/{id}/rts
Body: { "stepUpToken": "..." }
```

### Errors
| HTTP | code | when |
|------|------|------|
| 403  | `cert_invalid` | mechanic's cert expired or not for ATA chapter |
| 409  | `state_conflict` | sign on already-signed task; RTS without all signatures |
| 409  | `revision_outdated` | task card revision is no longer current |
| 412  | `prerequisites_not_met` | RTS attempt with open critical findings |
| 422  | `idempotency_conflict` |  |
| 423  | `step_up_required` | re-auth needed for signature |

---

## 9. Event design

| Topic | Key | Schema |
|-------|-----|--------|
| `workorder.created.v1` | `workOrderId` | full WO snapshot |
| `workorder.state_changed.v1` | `workOrderId` | `{from, to, byUserId, ts}` |
| `task.signed.v1` | `taskCardId` | `{taskCardId, signatureType, userId, certId, ts}` |
| `finding.opened.v1` | `findingId` | severity, description |
| `finding.closed.v1` | `findingId` | disposition |
| `release.to.service.v1` | `workOrderId` | `{rtsByUserId, certId, ts, formPdfUri}` |
| `audit.workorder.v1` | `workOrderId` | full audit, S3-mirrored |

### Partitioning
- All workorder topics keyed by `workOrderId` for in-order projection.
- Audit topic high partition count for parallel S3 archival.

### Retry & DLQ
Standard tiered retry. Critical signature events that fail are P1 — investigators
must reconcile manually because the regulator record might be incomplete.

---

## 10. Consistency strategy

| Boundary | Guarantee |
|----------|-----------|
| Signature insert + state transition + outbox | Strong (one tx) |
| Cert validity check ↔ signature | Cert validity captured at signature time (point-in-time snapshot) |
| RTS: every required signature present | Strong: enforced in single tx with explicit asserts |
| Task action append | Append-only, idempotent on `idempotency_key` |
| WO → operator MIS sync | Eventual (Kafka → exporter, retries) |
| WO → orchestrator (system 09) | Eventual (events) |

### Avoiding race conditions
- Two mechanics try to sign same task: `UNIQUE(task_card_id, signature_type='MECHANIC')` → one wins, other gets `state_conflict`.
- Two start actions in parallel: idempotency key dedup; second action returns the first's result. State machine refuses START on already IN_PROGRESS.
- RTS while a task is being signed: optimistic lock on `work_order.version`; concurrent state changes fail with retry.

### Strong vs eventual
- Strong: every action that affects the legal record (signatures, state, findings).
- Eventual: downstream notifications, dashboards, MIS exports.

---

## 11. Failure scenarios

| Scenario | Design response |
|----------|-----------------|
| Mechanic's cert expires *between* shift start and signature | Cert checked at signature time, not login. Stale cert → 403 `cert_invalid`. |
| Network outage in hangar (tablet offline) | Tablet has limited offline mode: actions queued locally. On reconnect, replayed with idempotency keys. Conflicts logged for review. **No automatic offline signatures** — signatures require live cert check. |
| Two devices try to sign same task | `UNIQUE(task_card_id, signature_type)` → one succeeds, other fails. UI guides loser to refresh. |
| Power loss mid-RTS | Tx rolls back — RTS is atomic. On restart, WO is still `READY_FOR_RTS`, mechanic re-attempts. |
| Document Service down at RTS | RTS tx commits without PDF; post-commit hook retries PDF generation. WO state is CLOSED but `formPdfUri` is null. Downstream consumers see CLOSED state via Kafka; PDF arrives later via update event. |
| Wrong revision used | Revision check at task creation. If revision changes mid-WO, system flags affected tasks; re-signing required with new revision. |
| Audit log lost | Mirrored to S3 immediately; Postgres copy is operational, S3 is legal. Discrepancy alarm. |
| Bad deploy: state machine bug allows RTS without all signatures | Pre-deploy synthetic test exercises every gating condition; canary catches; auto-rollback. |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.aerolabs.workorder
├── api
│   ├── WorkOrderController.java
│   ├── TaskCardController.java
│   ├── SignatureController.java
│   └── dto/...
├── domain
│   ├── WorkOrder.java
│   ├── TaskCard.java
│   ├── TaskAction.java
│   ├── Signature.java
│   ├── Finding.java
│   └── enums/...
├── service
│   ├── WorkOrderService.java
│   ├── TaskCardService.java
│   ├── SignatureService.java
│   ├── ReleaseToServiceService.java
│   ├── CertValidator.java
│   ├── RevisionValidator.java
│   └── DocumentClient.java
├── repository / infra
│   ├── kafka/OutboxPublisher.java
│   ├── http/CertServiceClient.java
│   └── s3/SignedRecordUploader.java
├── config/...
└── WorkOrderApplication.java
```

### Tests
- State-machine property test: every state × every action → legal/illegal correctly.
- Concurrent sign attempts → exactly one signature created.
- RTS pre-conditions checks: missing signature, open critical finding, expired cert all rejected.
- PDF post-commit failure recovery: retry until success.
- Cert validity snapshot: cert revoked after signature → audit shows it was valid at signing time.

---

## 13. Code skeletons

### Signature service

```java
@Service
@RequiredArgsConstructor
public class SignatureService {

    private final TaskCardRepository tasks;
    private final SignatureRepository signatures;
    private final TaskActionRepository actions;
    private final OutboxRepository outbox;
    private final CertValidator certValidator;
    private final StepUpValidator stepUpValidator;
    private final Clock clock;

    @Transactional
    public Signature sign(UUID taskCardId, SignatureRequest req, JwtUser user) {
        // 1. Step-up token must be fresh (<60s)
        stepUpValidator.requireFresh(req.stepUpToken(), user, Duration.ofSeconds(60));

        // 2. Cert validity at signature time
        CertSnapshot cert = certValidator.requireValid(user, req.signatureType(), atTaskAtaChapter(taskCardId));

        // 3. Lock task card; check state
        TaskCard t = tasks.lockForUpdate(taskCardId).orElseThrow(TaskNotFoundException::new);
        validateSignaturePrerequisites(t, req.signatureType());

        // 4. Insert signature (UNIQUE catches double sign)
        Signature s;
        try {
            s = Signature.builder()
                    .id(UUID.randomUUID())
                    .taskCardId(taskCardId)
                    .userId(user.getId())
                    .certId(cert.id())
                    .signatureType(req.signatureType())
                    .signedAt(clock.instant())
                    .signatureHash(computeHash(t, user, cert, clock.instant()))
                    .build();
            signatures.save(s);
        } catch (DataIntegrityViolationException dup) {
            throw new SignatureAlreadyExistsException();
        }

        // 5. Append action (idempotent)
        actions.save(TaskAction.builder()
                .taskCardId(taskCardId)
                .userId(user.getId())
                .certId(cert.id())
                .actionType(toActionType(req.signatureType()))
                .idempotencyKey(req.idempotencyKey())
                .createdAt(clock.instant())
                .build());

        // 6. Advance state
        if (req.signatureType() == SignatureType.INSPECTOR) {
            t.setState(TaskCardState.INSPECTED);
        } else if (req.signatureType() == SignatureType.MECHANIC) {
            t.setState(TaskCardState.COMPLETED);
        }

        // 7. Outbox
        outbox.append("WORK_ORDER", t.getWorkOrderId().toString(),
                "TASK_SIGNED", json(t, s));

        return s;
    }

    private void validateSignaturePrerequisites(TaskCard t, SignatureType type) {
        switch (type) {
            case MECHANIC -> {
                if (t.getState() != TaskCardState.IN_PROGRESS)
                    throw new StateConflictException("must be IN_PROGRESS");
            }
            case INSPECTOR -> {
                if (t.getState() != TaskCardState.COMPLETED)
                    throw new StateConflictException("must be COMPLETED before inspection");
                if (!t.isRequiresInspection())
                    throw new StateConflictException("does not require inspection");
            }
            case RTS -> { /* handled in ReleaseToServiceService */ }
        }
    }
}
```

### Release-to-service service

```java
@Service
@RequiredArgsConstructor
public class ReleaseToServiceService {

    private final WorkOrderRepository workOrders;
    private final TaskCardRepository tasks;
    private final SignatureRepository signatures;
    private final FindingRepository findings;
    private final OutboxRepository outbox;
    private final DocumentClient documents;
    private final ApplicationEventPublisher events;
    private final Clock clock;

    @Transactional
    public ReleaseToServiceResult rts(UUID workOrderId, RtsRequest req, JwtUser user) {
        WorkOrder wo = workOrders.lockForUpdate(workOrderId).orElseThrow();
        if (wo.getState() != WorkOrderState.READY_FOR_RTS)
            throw new StateConflictException("WO not ready for RTS, currently " + wo.getState());

        // Pre-conditions
        var openCritical = findings.findOpenCritical(workOrderId);
        if (!openCritical.isEmpty())
            throw new PreconditionsNotMetException("open critical findings: " + openCritical.size());

        var unsignedTasks = tasks.findUnsignedRequired(workOrderId);
        if (!unsignedTasks.isEmpty())
            throw new PreconditionsNotMetException("unsigned tasks: " + unsignedTasks.size());

        // RTS cert (Certifying Staff) — separate cert type
        certValidator.requireValid(user, SignatureType.RTS, wo.getAircraftType());

        // State transition
        wo.setState(WorkOrderState.CLOSED);
        wo.setRtsAt(clock.instant());
        wo.setRtsByUserId(user.getId());
        wo.setRtsCertId(user.getCertId());

        outbox.append("WORK_ORDER", wo.getId().toString(),
                "RELEASE_TO_SERVICE", json(wo));

        // Generate PDF after commit (post-commit event)
        events.publishEvent(new RtsCommittedEvent(wo.getId()));

        return new ReleaseToServiceResult(wo.getId(), wo.getRtsAt());
    }
}

// Post-commit: generate and upload PDF
@Component
@RequiredArgsConstructor
class RtsPostCommitHandler {
    private final DocumentClient documents;
    private final WorkOrderRepository workOrders;
    private final OutboxRepository outbox;

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void onRts(RtsCommittedEvent e) {
        try {
            URI pdfUri = documents.generateEasaForm1(e.workOrderId());
            workOrders.setRtsPdfUri(e.workOrderId(), pdfUri);
            outbox.append("WORK_ORDER", e.workOrderId().toString(),
                    "RTS_DOCUMENT_READY", json(pdfUri));
        } catch (Exception ex) {
            log.error("RTS PDF gen failed wo={}", e.workOrderId(), ex);
            // schedule retry via dedicated table
            documentRetryRepo.enqueue(e.workOrderId());
        }
    }
}
```

### Cert validator

```java
@Component
@RequiredArgsConstructor
public class CertValidator {

    private final CertServiceClient certs;

    public CertSnapshot requireValid(JwtUser user, SignatureType sigType, int ataChapter) {
        var snap = certs.lookup(user.getId(), Instant.now());
        if (snap == null || snap.expired())
            throw new CertInvalidException("expired");
        if (sigType == SignatureType.MECHANIC && !snap.coversAta(ataChapter))
            throw new CertInvalidException("not certified for ATA " + ataChapter);
        if (sigType == SignatureType.INSPECTOR && !snap.isInspector())
            throw new CertInvalidException("not an inspector");
        if (sigType == SignatureType.RTS && !snap.isCertifyingStaff())
            throw new CertInvalidException("not certifying staff");
        return snap;
    }
}
```

### Repository (lock + check)

```java
public interface TaskCardRepository extends JpaRepository<TaskCard, UUID> {

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT t FROM TaskCard t WHERE t.id = :id")
    Optional<TaskCard> lockForUpdate(@Param("id") UUID id);

    @Query("""
       SELECT t FROM TaskCard t
       WHERE t.workOrderId = :woId
         AND t.state NOT IN ('COMPLETED','INSPECTED','DEFERRED')
       """)
    List<TaskCard> findUnsignedRequired(@Param("woId") UUID woId);
}
```

### Integration test

```java
@Test
void rtsRefusedWithUnsignedTask() {
    UUID woId = createWorkOrder();
    UUID tcA = addTaskCard(woId, requiresInspection=true);
    UUID tcB = addTaskCard(woId, requiresInspection=false);
    sign(tcA, MECHANIC); sign(tcA, INSPECTOR);
    sign(tcB, MECHANIC);
    transition(woId, WorkOrderState.READY_FOR_RTS);
    // Add a NEW task that's incomplete
    UUID tcC = addTaskCard(woId, requiresInspection=false);

    assertThatThrownBy(() -> rts(woId, certifyingStaff))
        .isInstanceOf(PreconditionsNotMetException.class)
        .hasMessageContaining("unsigned tasks");
}

@Test
void concurrentSignaturesOneWins() throws Exception {
    UUID tcId = createTaskCardInProgress();
    var pool = Executors.newFixedThreadPool(2);
    var results = pool.invokeAll(List.of(
        () -> trySign(tcId, MECHANIC, mechanicA),
        () -> trySign(tcId, MECHANIC, mechanicB)
    ));
    long ok = results.stream().filter(SignatureResult::ok).count();
    long fail = results.stream().filter(r -> !r.ok()).count();
    assertThat(ok).isEqualTo(1);
    assertThat(fail).isEqualTo(1);
    assertThat(signatures.findByTask(tcId)).hasSize(1);
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "It's a maintenance work-order system whose hardest property isn't scale —
> it's correctness and traceability. Every signature, every action is appended
> to an immutable log; signatures themselves are unique-constrained per
> (task, signature_type) so two mechanics can't both sign. Cert validity is
> checked *at signature time*, not at login, with a snapshot stored. Release-
> to-service is a single transaction that asserts every required signature
> exists and every critical finding is closed; if any pre-condition fails it
> throws, no half-state. PDF generation (EASA Form 1) happens post-commit and
> uploads to S3 with Object Lock for legal retention. State machine is
> exhaustively tested because a wrong transition can ground an aircraft."

### 10-minute deep dive
1. Why scale isn't the problem; correctness is.
2. State machine on the board: WO and Task Card states.
3. Data model: signature uniqueness, append-only actions, finding lifecycle.
4. RTS as the apex transaction.
5. Cert validity at signature time with point-in-time snapshot.
6. Post-commit PDF generation (decoupled from RTS transaction).
7. Failure modes: hangar offline, expired cert mid-shift, PDF gen down.
8. Audit and immutability via Object Lock.

### Tradeoffs
- **Single Postgres vs sharded**: at this scale, single primary + replica is simpler and matches consistency demands. No need to distribute.
- **Tablet offline mode**: helpful for low-stakes actions (notes, viewing), refused for signatures because cert validity must be live.
- **PDF gen sync vs post-commit**: post-commit decouples transaction latency from heavyweight rendering and keeps RTS atomic; downside is brief window where state is CLOSED but PDF not yet ready (handled via separate event).
- **Outbox vs direct publish**: outbox always — the regulator audit must include any state change that committed.

### Senior-level details
- "Every signature stores the cert snapshot at the time of signing — that's
  what makes the record valid even after the cert later expires."
- "Object Lock in Compliance Mode means *we* can't delete the records either,
  even if we wanted to — that's the regulator's confidence."
- "Revision tracking on task cards: if the AMM publisher releases a new
  revision mid-WO, the system flags affected tasks for re-signing because the
  legal validity is tied to the revision used."
- "We could use a workflow engine (Temporal, Camunda) for the WO lifecycle
  but the state space here is small and benefits from explicit code review of
  every transition."

### Mistakes to avoid saying
- "We'll just use Kafka for the audit" — outbox first, Kafka for delivery; Object Lock S3 for legal.
- "We can scale this with sharding" — at this scale, that's complexity for no gain.
- "Mechanics can sign offline" — no; cert validity is live.
- "RTS is just the last task signature" — no; it's an explicit, separate, audited action.

---

## 15. 15 hard interviewer questions

### Q1. A mechanic signs a task at 14:00. At 14:30 their cert is revoked by EASA. Is the signature still valid?
**A:** Yes. Cert validity at signature time is captured in `signature.cert_id` and the cert snapshot. Subsequent revocation doesn't invalidate prior actions. However, *future* signatures by that mechanic on this WO are refused. Audit log shows the cert was valid at the moment of signing.

### Q2. Two mechanics try to sign the same task at the same instant. How does the system resolve?
**A:** `UNIQUE(task_card_id, signature_type)` constraint. First commit wins. Second sees `DataIntegrityViolationException`, mapped to 409 `signature_already_exists`. UI for the loser refreshes and shows the existing signature. No way to have two mechanic signatures on the same task.

### Q3. The hangar's network goes down for 30 minutes. What can mechanics do?
**A:** Tablet falls back to read-only offline mode plus action queueing for non-signature actions (start, pause, notes). Signatures and findings of MAJOR/CRITICAL severity require live connection because cert validity must be checked. When network returns, queued actions replay with idempotency keys. Anything refused offline is surfaced for re-attempt.

### Q4. Release-to-service is attempted. Critical finding is open. What happens?
**A:** Pre-condition check fails: `findOpenCritical(workOrderId)` returns non-empty. Service throws `PreconditionsNotMetException`. WO stays in `READY_FOR_RTS`. UI shows the user which findings to close first. No partial RTS, no half-released aircraft.

### Q5. PDF generation fails after RTS commit. State?
**A:** WO is `CLOSED`, `rts_at` set. `rts_pdf_uri` is null. Downstream consumers see CLOSED via Kafka. Document retry table picks up the failure; retried with backoff. Once succeeded, `RTS_DOCUMENT_READY` event published, `rts_pdf_uri` updated. Operator MIS export waits for the document URI before sending. P1 alert if not resolved within 1 hour because regulator expects the form promptly.

### Q6. The AMM (Aircraft Maintenance Manual) revision changes mid-WO. We've already signed 3 tasks against the old revision. What now?
**A:** Revision tracking on `task_card.revision`. When a new revision arrives, system computes affected tasks via diff (some revisions don't change a particular card; some do). Affected tasks marked `REVISION_OUTDATED` — must be re-signed against new revision. Signed-but-now-outdated signatures are not deleted; new signatures append. Audit shows both. Operator notified of the rework.

### Q7. How do you reconcile the system's records with the regulator's audit query "who certified release of D-AIBL on 2025-05-13"?
**A:** Join: `work_order WHERE aircraft_reg='D-AIBL' AND DATE(rts_at)='2025-05-13'`. Returns `rts_by_user_id`, `rts_cert_id`. Cross-reference cert service for cert details at that timestamp. Pull EASA Form 1 PDF from S3. End-to-end provenance.

### Q8. Why is `signature_hash` stored?
**A:** Tamper detection. The hash covers the signature payload (task ID, user, cert, timestamp). If the DB row is modified — even in error — the hash no longer matches. Daily integrity checker compares stored hash to recomputed; mismatch = critical alert. Adds confidence for regulator audits.

### Q9. The system is scaled to 50 hangars × 50 mechanics = 2500 concurrent users. Do you need to shard?
**A:** No. 2500 concurrent users with maybe 10–50 actions per user per hour = ~25–125 actions/sec sustained, peak maybe 500. Postgres handles this trivially on a single instance. Sharding adds operational cost without benefit. We optimise for simplicity and consistency, not horizontal scale.

### Q10. Operator MIS export consumer falls behind. What does that mean?
**A:** Airline's maintenance system sees stale WO data. Their dashboards lag. No safety impact. Alert if lag > 30 minutes; investigate consumer or downstream API. Long-term: poison-message dashboard, manual replay endpoint. We never block our system on theirs.

### Q11. Findings discovery: a mechanic finds corrosion in an unrelated area. How is that captured?
**A:** Mechanic creates a `finding` linked to a task (or a general WO finding). Severity assessed by inspector. If MAJOR/CRITICAL → may require additional task cards (created by planner). The original task can complete while the new task is added to the WO. Findings don't block the original task unless they reveal a defect in the original work.

### Q12. State machine bug allows DEFER on a CRITICAL finding. How do we prevent this?
**A:** Three layers. (1) Domain enum + service-layer guard rejecting illegal transitions. (2) Property test enumerating every (state × action × severity) combination. (3) Database CHECK constraint where feasible (e.g. on finding state). Pre-deploy synthetic suite exercises every gate. Canary with assert-style monitoring (count of state-conflict 409s) — spike triggers rollback.

### Q13. A regulator audit asks for "every action taken on aircraft D-AIBL in the last 24 months." Performance?
**A:** Index on `(aircraft_reg, planned_start)` finds work orders quickly. For each WO, fetch task_cards, task_actions, signatures, findings. Total dataset for one aircraft over 24 months: thousands of rows, easily served. For long-historical queries (>2 years), pull from cold storage (Parquet on S3 via Athena). Reports generated as PDF + ZIP of supporting forms.

### Q14. How does this interact with the parts inventory and orchestration systems?
**A:** Mechanics request parts from system 08; the request links the part to a task_card. Consumption recorded as a `task_action` of type `PART_INSTALLED`. The MRO orchestrator (system 09) coordinates large-scale workflows like AOG response — when an unscheduled work order is created, the orchestrator can trigger parts logistics, mechanic assignment, hangar slot reservation as a long-running saga.

### Q15. We need to support customer requests for AD (Airworthiness Directive) compliance. How does that work?
**A:** ADs are mandatory. They're modelled as a special work_type or as required task_cards added to scheduled checks. The system must report compliance: "AD-2025-01 was satisfied on D-AIBL on 2025-05-13 by WO-XXX, signed by mechanic Y, cert Z, supersedes action A from prior compliance B." That's a dedicated AD compliance projection rebuilt from work-order events. Stored long-term (life-of-aircraft).

---

### Quick recall card

```
SCALE        modest (~hundreds of actions/sec). Correctness is the hard problem.
STATE MX     WO: DRAFT→PLANNED→IN_PROGRESS→READY_FOR_RTS→CLOSED
SIGNATURES   UNIQUE(task_card, signature_type) — one mech, one inspector
CERTS        validated at sign time; snapshot stored
RTS          single tx with explicit pre-condition asserts
PDF          post-commit; retried; uploaded to S3 with Object Lock
AUDIT        append-only DB + S3 mirror; signature hash for tamper detection
```
