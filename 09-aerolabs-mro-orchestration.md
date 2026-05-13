# 09 — Aerolabs: Long-Running MRO Workflow Orchestration

## 1. Business explanation

A real MRO event — a C-check, an AOG response, an engine swap — is not one
work order. It's a **multi-week, multi-team, multi-system workflow** that
coordinates:

- Slot booking (hangar, dock, tooling).
- Mechanic crew planning (shifts, certifications).
- Pre-arrival kitting (parts pre-staged based on the planned check).
- Work order creation (system 07) with task cards.
- Parts reservation and consumption (system 08).
- Sub-vendor coordination (engine shop, NDT lab).
- Document collection (operator-supplied logbooks, AD compliance).
- Final release-to-service and operator handover.

The orchestration layer is what makes these workflows **resumable, observable,
and auditable** end-to-end, so that on day 8 of a 14-day check you can answer:
"where are we, what's blocking, who owns the next step?".

### Why it matters
- Misorchestration costs slot time — the most expensive resource in MRO.
- Coordination failures mean manual chase, paper trails, missed sign-offs.
- Customers (airlines) want predictable delivery; lateness has SLA penalties.
- Regulatory: even the orchestration trail itself is auditable evidence of process compliance.

### What goes wrong in production
- **Workflow stuck silently** — a step waited 3 days for a vendor response, no one noticed.
- **Compensation missed** — a parts reservation released, but slot stayed booked.
- **Replay non-determinism** — re-running a workflow with new code produces different results.
- **State drift** — orchestrator believes step is DONE, downstream system says PENDING.
- **Long-tail bugs** — workflow code changed mid-run; some workflows on old version, some new.

---

## 2. Functional requirements

**Triggers**
- Scheduled (planned check arrives in 30 days).
- Event-driven (AOG raised; aircraft diversion).
- Customer-initiated (airline books a slot).

**Workflow capabilities**
- Long-running (days to weeks) durable execution.
- Synchronous activities (call a service) and asynchronous waits (wait for human action, wait for time).
- Retries with backoff per activity.
- Compensation on failure (release slot, refund deposit).
- Visibility: every workflow's state, history, current step, owner.
- Cancellation by operator.

**Operator actions**
- View dashboard of in-flight workflows.
- Manually intervene (skip, retry, force-fail a step).
- Edit workflow inputs (e.g. extend planned end date).

**External integrations**
- Work Order Service (system 07).
- Parts Inventory (system 08).
- Mechanic scheduling.
- Customer (airline) systems for booking confirmations.
- Sub-vendor portals (engine shop).
- Notification (email/SMS/push).

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Throughput** | Tens of workflows per minute typical; thousands concurrently active. |
| **Latency** | Single workflow tick < 100 ms; activities measured separately. |
| **Availability** | 99.95%. Workflow execution must survive restarts. |
| **Durability** | Zero workflow loss; full history retained for all workflows. |
| **Determinism** | Re-running workflow with same inputs reproduces same external effects (idempotency). |
| **Versioning** | Workflow definitions versioned; in-flight workflows never break on code update. |
| **Auditability** | Every step's inputs, outputs, retries, decisions stored. |

---

## 4. High-level architecture

Two architectural choices, name both in the interview:

**Option A: Use Temporal (or Cadence/Camunda 8)** — recommended.
- Temporal cluster handles persistence + history + scheduling.
- Workflow code in Java SDK.
- Workers poll Temporal for tasks.
- Pros: battle-tested, time-travel debugging, versioning, signals, queries.
- Cons: introduces a heavyweight dependency.

**Option B: Hand-rolled saga orchestrator** — for environments where Temporal isn't allowed.
- Spring Boot service with state machine in Postgres.
- Scheduled poller advances workflows.
- Manual versioning + history.
- Pros: lighter ops footprint.
- Cons: reinvents what Temporal solved; you'll get retries, history, signals wrong on first try.

This document explains the design with both options clearly. **In an interview say: "I'd reach for Temporal first; here's how the system looks both ways."**

### Components (Temporal-flavoured)

- **Temporal cluster** — frontend, history, matching, worker services + Postgres/Cassandra backend.
- **MRO Orchestrator Workers** (Spring Boot apps embedding Temporal Java SDK).
- **Activity workers** — call the work order, parts, scheduling services.
- **Saga compensation logic** — encoded in workflow code.
- **Operator UI / API** — start workflows, send signals, query state.
- **Postgres** — workflow domain projections (read-side).
- **Kafka** — emit workflow events for downstream BI.
- **S3** — long-term archive of completed workflow histories.

---

## 5. ASCII architecture diagram

```
   Operator UI    Customer (airline) systems    Scheduled triggers
       │                  │                          │
       └────────┬─────────┴──────────────────────────┘
                ▼
       ┌─────────────────────────┐
       │  MRO Orchestrator API   │ (Spring Boot)
       │  start / signal / query │
       └─────────────┬───────────┘
                     │ Temporal SDK
                     ▼
   ┌────────────────────────────────────────────────┐
   │             TEMPORAL CLUSTER                   │
   │  frontend │ history │ matching │ worker        │
   │  + Postgres/Cassandra persistence              │
   └────┬────────────────────────────┬──────────────┘
        │                            │
        ▼                            ▼
   ┌────────────────────┐     ┌────────────────────┐
   │ Workflow Worker    │     │ Activity Workers   │
   │ (deterministic)    │     │ - Slot booking     │
   │                    │     │ - WO creation (#07)│
   │                    │     │ - Parts (#08)      │
   │                    │     │ - Notifications    │
   └────────────────────┘     │ - Vendor calls     │
                              └─────────┬──────────┘
                                        ▼
                               ┌────────────────────┐
                               │ Domain services:   │
                               │ Work Order (#07)   │
                               │ Parts (#08)        │
                               │ Scheduler          │
                               │ Vendor portals     │
                               └────────────────────┘

   ┌──────────────────────────────────────────────┐
   │        Read-side projections (Postgres)      │
   │   workflow_projection, step_history          │
   │   (built from Temporal events / outbox)      │
   └──────────────────────────────────────────────┘

   ┌──────────────────────────────────────────────┐
   │              Kafka                           │
   │  workflow.* events for BI/operator MIS       │
   └──────────────────────────────────────────────┘
```

---

## 6. Component-by-component

### Temporal cluster
The durable execution engine. Stores workflow events, schedules timers,
delivers tasks to workers. It is the source of truth for workflow state.

### Workflow Worker
Executes the deterministic workflow code. Workflow code can call activities,
sleep for days, wait for signals, branch on conditions.

### Activity Workers
Execute side effects (HTTP calls, DB writes, email). These are NOT
deterministic — they call the world. Activities have their own retry policies.

### Operator API
Spring Boot REST in front of Temporal SDK calls. `startWorkflow`,
`signalWorkflow`, `queryWorkflow`, `cancelWorkflow`, `listWorkflows`.

### Read-side projections
Temporal's UI is good but limited. We project workflow state into Postgres
for our domain UI: which aircraft, which stage, blocked by what, expected
finish date.

### Kafka events
For BI, downstream operator MIS notifications, archival. Workflow execution
emits `workflow.started.v1`, `workflow.step.completed.v1`, etc. via an
activity that publishes (not from inside the workflow, which must be deterministic).

### S3 archival
Completed workflow histories exported to S3 for long-term retention beyond
Temporal's configured retention.

---

## 7. Data model

### Temporal-managed (we don't design)
- Workflow execution history.
- Task queues, timers, signals.

### Our projection (Postgres)

```sql
CREATE TABLE workflow_projection (
    workflow_id     VARCHAR(128) PRIMARY KEY,         -- Temporal WorkflowId
    workflow_type   VARCHAR(64) NOT NULL,             -- e.g. "C_CHECK_V3"
    aircraft_reg    VARCHAR(16),
    operator_id     BIGINT,
    state           VARCHAR(32) NOT NULL,             -- RUNNING/COMPLETED/FAILED/CANCELLED/COMPENSATING
    current_step    VARCHAR(128),
    started_at      TIMESTAMPTZ NOT NULL,
    completed_at    TIMESTAMPTZ,
    expected_end    TIMESTAMPTZ,
    last_event_at   TIMESTAMPTZ NOT NULL,
    blocked_reason  TEXT,
    owner_team      VARCHAR(64),
    workflow_version VARCHAR(16) NOT NULL,
    inputs          JSONB NOT NULL
);
CREATE INDEX idx_wf_state ON workflow_projection(state);
CREATE INDEX idx_wf_aircraft ON workflow_projection(aircraft_reg);
CREATE INDEX idx_wf_blocked ON workflow_projection(blocked_reason) WHERE blocked_reason IS NOT NULL;

-- Step-level history (built from activity events)
CREATE TABLE step_history (
    id              BIGSERIAL PRIMARY KEY,
    workflow_id     VARCHAR(128) NOT NULL REFERENCES workflow_projection(workflow_id),
    step_name       VARCHAR(128) NOT NULL,
    state           VARCHAR(32) NOT NULL,             -- STARTED/COMPLETED/FAILED/COMPENSATED
    started_at      TIMESTAMPTZ NOT NULL,
    completed_at    TIMESTAMPTZ,
    attempts        INT NOT NULL DEFAULT 1,
    output          JSONB,
    error           TEXT
);
CREATE INDEX idx_step_wf ON step_history(workflow_id, started_at);
```

### Versioning table (for Temporal `Workflow.getVersion`)

```sql
CREATE TABLE workflow_version (
    workflow_type   VARCHAR(64) NOT NULL,
    version         INT NOT NULL,
    deployed_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    description     TEXT,
    PRIMARY KEY (workflow_type, version)
);
```

### Transaction boundaries
- Workflow state transitions live in Temporal — atomic by design.
- Projection writes happen in *our* DB via consumption of Temporal-emitted history events (or our own outbox from activities).
- Each activity's side effect is ideally idempotent; Temporal retries activities until success or hard failure.

---

## 8. API design

### Start workflow
```
POST /v1/workflows/c-check
Headers: Idempotency-Key: <uuid>     // becomes workflowId; Temporal dedupes
Body: {
  "aircraftReg": "D-AIBL",
  "operatorId":  42,
  "plannedStart": "2025-06-01T08:00:00Z",
  "plannedEnd":   "2025-06-15T18:00:00Z",
  "hangarPreference": "H3",
  "checkScope":  "C8"
}
```
Response: `202 { "workflowId":"c-check-D-AIBL-2025-06-01", "state":"RUNNING" }`

### Send signal (e.g. customer-supplied document arrived)
```
POST /v1/workflows/{id}/signals/customerDocsReady
Body: { "docUri":"s3://...", "uploadedBy":"airline" }
```

### Query workflow state
```
GET /v1/workflows/{id}
→ projection row + recent step history
```

### Cancel
```
POST /v1/workflows/{id}/cancel
Body: { "reason":"slot reassigned", "actorUserId":42 }
```

### Manual step intervention (rare, audited)
```
POST /v1/workflows/{id}/steps/{stepName}/force-complete
Body: { "reason":"vendor confirmed offline", "actorUserId":42 }
```

### Errors
| HTTP | code | when |
|------|------|------|
| 404  | `workflow_not_found` |  |
| 409  | `workflow_already_completed` |  |
| 409  | `signal_invalid_for_state` |  |

---

## 9. Event design

| Topic | Key | Schema |
|-------|-----|--------|
| `workflow.started.v1` | `workflowId` | `{workflowId, type, version, inputs}` |
| `workflow.step.completed.v1` | `workflowId` | `{workflowId, stepName, attempts, output}` |
| `workflow.step.failed.v1` | `workflowId` | `{workflowId, stepName, error, attempts}` |
| `workflow.completed.v1` | `workflowId` | `{workflowId, outcome}` |
| `workflow.failed.v1` | `workflowId` | `{workflowId, error}` |
| `workflow.compensated.v1` | `workflowId` | `{workflowId, reason}` |
| `audit.workflow.v1` | `workflowId` | full audit |

### Partitioning
All keyed by `workflowId` for in-order projection.

### Retry & DLQ
Workflow events are emitted via activities with their own retry policies.
Failed event publication writes to outbox table; outbox publisher is the
generic mechanism (foundations §2).

---

## 10. Consistency strategy

| Boundary | Guarantee |
|----------|-----------|
| Workflow state in Temporal | Strong (Temporal's contract) |
| Activity execution | Idempotency required (see below) |
| Workflow → projection DB | Eventual via event consumer |
| Workflow → downstream BI | Eventual via Kafka |
| Compensation execution | Strong commitment via Saga code in workflow |

### Activity idempotency
Activities must be idempotent because Temporal retries them. Patterns:
- Pass an idempotency key derived from `workflowId + stepName` to downstream services.
- Downstream services use that key in their `idempotency_record` table.
- Activities that are *intrinsically* non-idempotent (e.g. send a real email) are wrapped: store "email sent for workflowId+stepName" in DB; second invocation no-ops.

### Determinism
Workflow code must be deterministic — no `Math.random()`, no `Instant.now()`,
no direct I/O. Temporal provides deterministic alternatives (`Workflow.newRandom()`,
`Workflow.currentTimeMillis()`). Activities are where you escape determinism.

### Versioning
When the workflow code changes, in-flight workflows continue with the *old*
code path. Use `Workflow.getVersion("step-X-fix", 1, 2)` to branch new logic
without breaking history replay. Worker keeps old code until all workflows
running on it have completed.

---

## 11. Failure scenarios

| Scenario | Design response |
|----------|-----------------|
| Worker crash mid-activity | Temporal sees activity timed out; reassigns to another worker. Activity is idempotent so no harm. |
| Activity returns wrong result then crashes | Temporal records the result; workflow continues with the recorded value. If the result was wrong, fix in domain service, retry workflow. |
| Workflow code redeployed mid-flight | Old in-flight workflows execute with the version they started under. New ones use new code. `getVersion` markers prevent non-determinism. |
| Vendor never responds | Activity has timeout; on timeout, workflow branches: notify operator, escalate, or compensate. Encoded explicitly. |
| Customer doc never arrives | Workflow `Workflow.await(Duration.ofDays(7), () -> docReceived)` — after 7 days timeout, escalation step fires. |
| Step failed, compensation also fails | Workflow enters `COMPENSATION_FAILED` state; alert fires; manual operator intervention via API. |
| Temporal cluster outage | Workers stall; workflows resume on cluster recovery from durable state. No data loss. Operator API returns 503; UI shows degraded. |
| Projection consumer lag | Projection stale; UI shows lag indicator. Temporal UI remains source-of-truth. |
| Bad workflow definition deployed (broken determinism) | Detected by replay tests in CI before deploy. If escapes: in-flight workflows fail on next event; operators must hot-fix and redeploy. |
| Operator force-completes a step that wasn't actually done | Recorded as audit event with reason. Downstream services may not have the expected state — workflow may fail later. Use sparingly, requires elevated role. |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.aerolabs.mro.orchestration
├── api
│   ├── WorkflowController.java
│   └── dto/...
├── workflow
│   ├── CCheckWorkflow.java          (interface, @WorkflowInterface)
│   ├── CCheckWorkflowImpl.java      (deterministic code)
│   ├── AogWorkflow.java
│   └── ...
├── activity
│   ├── SlotBookingActivities.java
│   ├── WorkOrderActivities.java
│   ├── PartsActivities.java
│   ├── NotificationActivities.java
│   └── VendorActivities.java
├── service
│   ├── WorkflowStarter.java        (REST→Temporal)
│   ├── WorkflowSignalService.java
│   └── ProjectionUpdater.java
├── projection
│   ├── WorkflowProjectionRepository.java
│   └── WorkflowEventListener.java   (Kafka consumer of workflow.* events)
├── config
│   ├── TemporalConfig.java
│   └── WorkerConfig.java
└── MroOrchestrationApplication.java
```

### Tests
- Workflow replay test: re-run a workflow's history through current code → assert no nondeterminism error.
- Activity unit tests with mocks.
- Integration test with TestWorkflowEnvironment (Temporal in-process).
- Saga compensation test: trigger failure on step N, assert prior steps compensated.
- Versioning test: deploy a v2, replay v1 history, assert correctness.

---

## 13. Code skeletons

### Workflow interface

```java
@WorkflowInterface
public interface CCheckWorkflow {

    @WorkflowMethod
    CCheckResult execute(CCheckInput input);

    @SignalMethod
    void customerDocsReady(CustomerDocs docs);

    @SignalMethod
    void slotChanged(SlotChange change);

    @QueryMethod
    String currentStep();
}
```

### Workflow implementation (deterministic)

```java
public class CCheckWorkflowImpl implements CCheckWorkflow {

    private final SlotBookingActivities slot = Workflow.newActivityStub(
        SlotBookingActivities.class,
        ActivityOptions.newBuilder().setStartToCloseTimeout(Duration.ofMinutes(5))
            .setRetryOptions(RetryOptions.newBuilder().setMaximumAttempts(5).build()).build());

    private final WorkOrderActivities wo = Workflow.newActivityStub(
        WorkOrderActivities.class,
        ActivityOptions.newBuilder().setStartToCloseTimeout(Duration.ofMinutes(2)).build());

    private final PartsActivities parts = Workflow.newActivityStub(
        PartsActivities.class,
        ActivityOptions.newBuilder().setStartToCloseTimeout(Duration.ofMinutes(2)).build());

    private final NotificationActivities notify = Workflow.newActivityStub(
        NotificationActivities.class, ActivityOptions.newBuilder().build());

    private String currentStep = "INIT";
    private CustomerDocs docs;

    @Override
    public CCheckResult execute(CCheckInput in) {
        Saga.Options opts = new Saga.Options.Builder().setParallelCompensation(false).build();
        Saga saga = new Saga(opts);
        try {
            currentStep = "BOOK_SLOT";
            SlotBooking slotBooking = slot.book(in.aircraftReg(), in.plannedStart(), in.plannedEnd(), in.hangarPreference());
            saga.addCompensation(() -> slot.release(slotBooking.id()));

            currentStep = "PRESTAGE_PARTS";
            PartsKit kit = parts.prestageKit(in.aircraftReg(), in.checkScope(), in.plannedStart());
            saga.addCompensation(() -> parts.releaseKit(kit.id()));

            currentStep = "AWAIT_CUSTOMER_DOCS";
            boolean docsArrived = Workflow.await(Duration.ofDays(7), () -> docs != null);
            if (!docsArrived) {
                notify.escalate("customer_docs_late", in.aircraftReg());
                Workflow.await(() -> docs != null);   // wait indefinitely after escalation
            }

            currentStep = "CREATE_WORK_ORDER";
            String workOrderId = wo.create(in.aircraftReg(), in.checkScope(), kit, docs);
            saga.addCompensation(() -> wo.cancel(workOrderId, "workflow compensation"));

            currentStep = "AWAIT_RTS";
            Workflow.await(() -> wo.isReleasedToService(workOrderId));

            currentStep = "NOTIFY_CUSTOMER";
            notify.handover(in.operatorId(), workOrderId);

            currentStep = "DONE";
            return new CCheckResult(workOrderId, slotBooking.id(), kit.id());
        } catch (ActivityFailure e) {
            currentStep = "COMPENSATING";
            saga.compensate();
            throw e;
        }
    }

    @Override
    public void customerDocsReady(CustomerDocs d) { this.docs = d; }
    @Override
    public void slotChanged(SlotChange c) { /* propagate to slot activity in next iteration */ }
    @Override
    public String currentStep() { return currentStep; }
}
```

### Activity implementation (idempotent)

```java
@Component
@RequiredArgsConstructor
public class WorkOrderActivitiesImpl implements WorkOrderActivities {

    private final WorkOrderClient woClient;

    @Override
    public String create(String aircraftReg, String checkScope, PartsKit kit, CustomerDocs docs) {
        String idempotencyKey = ActivityExecutionContext.current().getInfo().getActivityId();
        return woClient.createWorkOrder(CreateWorkOrderRequest.builder()
                .idempotencyKey(idempotencyKey)
                .aircraftReg(aircraftReg)
                .workType("C_CHECK")
                .scope(checkScope)
                .partsKitId(kit.id())
                .customerDocs(docs)
                .build()).id();
    }

    @Override
    public boolean isReleasedToService(String workOrderId) {
        return woClient.getStatus(workOrderId).isClosed();
    }

    @Override
    public void cancel(String workOrderId, String reason) {
        woClient.cancel(workOrderId, reason, ActivityExecutionContext.current().getInfo().getActivityId());
    }
}
```

### Worker registration

```java
@Configuration
@RequiredArgsConstructor
public class WorkerConfig {

    private final WorkflowClient client;
    private final WorkOrderActivitiesImpl wo;
    private final SlotBookingActivitiesImpl slot;
    private final PartsActivitiesImpl parts;
    private final NotificationActivitiesImpl notify;

    @PostConstruct
    public void start() {
        WorkerFactory factory = WorkerFactory.newInstance(client);
        Worker worker = factory.newWorker("mro-task-queue");
        worker.registerWorkflowImplementationTypes(CCheckWorkflowImpl.class, AogWorkflowImpl.class);
        worker.registerActivitiesImplementations(wo, slot, parts, notify);
        factory.start();
    }
}
```

### Workflow starter API

```java
@RestController
@RequestMapping("/v1/workflows")
@RequiredArgsConstructor
public class WorkflowController {

    private final WorkflowClient client;

    @PostMapping("/c-check")
    public StartResponse startCCheck(@RequestHeader("Idempotency-Key") String key,
                                     @Valid @RequestBody CCheckInput in) {
        var options = WorkflowOptions.newBuilder()
                .setTaskQueue("mro-task-queue")
                .setWorkflowId(workflowIdFor("c-check", in, key))
                .setWorkflowIdReusePolicy(WorkflowIdReusePolicy.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE)
                .build();
        var stub = client.newWorkflowStub(CCheckWorkflow.class, options);
        WorkflowExecution exec = WorkflowClient.start(stub::execute, in);
        return new StartResponse(exec.getWorkflowId(), "RUNNING");
    }

    @PostMapping("/{id}/signals/customerDocsReady")
    public ResponseEntity<Void> docsReady(@PathVariable("id") String id, @RequestBody CustomerDocs docs) {
        client.newWorkflowStub(CCheckWorkflow.class, id).customerDocsReady(docs);
        return ResponseEntity.accepted().build();
    }
}
```

### Projection updater

```java
@Component
@RequiredArgsConstructor
public class WorkflowProjectionUpdater {

    private final WorkflowProjectionRepository repo;
    private final StepHistoryRepository steps;

    @KafkaListener(topics = {
        "workflow.started.v1", "workflow.step.completed.v1",
        "workflow.step.failed.v1", "workflow.completed.v1",
        "workflow.failed.v1", "workflow.compensated.v1"
    })
    @Transactional
    public void onWorkflowEvent(WorkflowEvent e) {
        switch (e.type()) {
            case STARTED -> repo.upsert(WorkflowProjection.from(e));
            case STEP_COMPLETED -> {
                steps.save(StepHistory.completed(e));
                repo.updateCurrentStep(e.workflowId(), e.stepName(), e.timestamp());
            }
            case STEP_FAILED -> steps.save(StepHistory.failed(e));
            case COMPLETED -> repo.markCompleted(e.workflowId(), e.timestamp(), e.outcome());
            case FAILED -> repo.markFailed(e.workflowId(), e.error());
            case COMPENSATED -> repo.markCompensated(e.workflowId(), e.reason());
        }
    }
}
```

### Workflow replay test

```java
@Test
void replayHistoryAgainstCurrentCode() throws Exception {
    var history = WorkflowHistoryLoader.load("c-check-history.json");
    var replayer = new WorkflowReplayer();
    replayer.registerWorkflowImplementationTypes(CCheckWorkflowImpl.class);
    replayer.replayWorkflowExecution(history);
    // No exception = code is replay-safe
}
```

### Integration test (Temporal test environment)

```java
@Test
void compensatesWhenWorkOrderCreationFails() {
    var env = TestWorkflowEnvironment.newInstance();
    Worker worker = env.newWorker("mro-task-queue");
    worker.registerWorkflowImplementationTypes(CCheckWorkflowImpl.class);
    worker.registerActivitiesImplementations(
        slotMock, partsMock,
        new WorkOrderActivities() {
            @Override public String create(String r, String s, PartsKit k, CustomerDocs d) {
                throw new RuntimeException("WO creation down");
            }
            @Override public boolean isReleasedToService(String id) { return false; }
            @Override public void cancel(String id, String reason) { throw new AssertionError("should not be called — WO never created"); }
        },
        notifyMock);
    env.start();

    var stub = env.getWorkflowClient().newWorkflowStub(CCheckWorkflow.class,
        WorkflowOptions.newBuilder().setTaskQueue("mro-task-queue").build());
    assertThatThrownBy(() -> stub.execute(input()))
        .hasCauseInstanceOf(RuntimeException.class);

    verify(slotMock).release(any());     // slot booking compensated
    verify(partsMock).releaseKit(any()); // kit compensated
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "It's a long-running orchestration layer for MRO workflows — C-checks, AOG
> response, engine swaps. I'd reach for Temporal because durable execution,
> versioning, signals, and time-travel debugging are exactly the hard
> problems it solves. Workflow code is deterministic; side effects live in
> activities, which carry idempotency keys derived from the workflow + step.
> Compensation is encoded with a saga pattern in the workflow itself —
> failures unwind through registered compensations. Versioning via
> `Workflow.getVersion` lets us deploy new code without breaking in-flight
> instances. Read-side projections in Postgres power the operator
> dashboard, fed by an event stream from activities. If Temporal isn't on
> the table, I'd hand-roll the same shape with a Postgres state machine and
> a poller — but I'd flag the maintenance cost."

### 10-minute deep dive
1. Why orchestration: long-running, multi-team, multi-system.
2. Temporal vs hand-rolled — say both, justify Temporal.
3. Workflow ↔ activity split: deterministic vs side effects.
4. Saga compensation pattern in code.
5. Versioning workflows in production.
6. Signals and queries for human/external events.
7. Idempotency contract activities must honor.
8. Failure modes: vendor late, worker crash, compensation failure.
9. Audit and projection strategy.

### Tradeoffs
- **Temporal vs hand-rolled**: Temporal is operationally heavier but solves the right problems. Hand-rolled is simpler day-1, painful day-100.
- **Choreography vs orchestration**: chosen orchestration because the workflows are >5 steps with explicit failure handling.
- **Workflow as code vs workflow as config (Camunda BPMN)**: code wins for testability and developer ergonomics; BPMN wins for non-developer authors. Pick code unless business analysts must edit flows.
- **Projection in Postgres vs reading Temporal directly**: projection enables custom UI and joins with our domain data; Temporal UI alone is too generic.

### Senior-level details
- "Activity idempotency is non-negotiable — Temporal will retry, and any side effect that isn't safe to repeat will eventually corrupt state."
- "Workflow versioning via `getVersion` markers — old workflows take old paths, new workflows take new paths. The marker is recorded in history forever."
- "We can't `now()` inside workflow code; `Workflow.currentTimeMillis()` is replay-safe."
- "Signals are how we model 'wait for the customer to upload the docs' — workflow blocks deterministically until signal arrives or timer fires."
- "Replay tests in CI catch non-determinism before deploy. We curate a corpus of real workflow histories and replay against new code."

### Mistakes to avoid saying
- "I'll use Spring State Machine for this" — it's in-process; doesn't solve durability or replay.
- "Workflow code can call HTTP" — no; that's an activity. Workflow must be deterministic.
- "Compensation handled by downstream services" — orchestrator owns the saga.
- "Just use Kafka and a state machine table" — that's the hand-rolled option; works but you'll reinvent everything Temporal gives you.

---

## 15. 15 hard interviewer questions

### Q1. Why is workflow code required to be deterministic?
**A:** Temporal replays history to rebuild workflow state after a worker crash or restart. If the code's behaviour depends on `now()` or `random()` or external I/O, replay will diverge from the recorded history — Temporal throws non-deterministic execution error. Deterministic code + history = guaranteed identical state on replay. Side effects belong in activities, which Temporal records the result of and never re-executes.

### Q2. We deploy workflow code v2. v1 workflows are running. What happens?
**A:** v1 workflows continue executing with v1 code in their history. New workflows use v2. To branch within an existing workflow without breaking v1, use `Workflow.getVersion("step-X-fix", DEFAULT_VERSION, 2)` and case on the returned version. Workers keep both versions deployed until all v1 workflows complete (or until you accept the breakage).

### Q3. An activity is non-idempotent — sending an email. How do you make the workflow safe?
**A:** Wrap the email send: in the activity, before sending, check a DB row keyed by `(workflowId, stepName)`. If row exists, no-op. Otherwise, send and insert the row in the same DB tx. Temporal retries become safe. Also: for production-grade external services (e.g. Stripe), use their idempotency-key support to dedupe at their end too.

### Q4. The vendor activity has been pending for 5 days. How do we model "give up after 7 days"?
**A:** `ActivityOptions.setStartToCloseTimeout(Duration.ofDays(7))`. On timeout, activity throws `ActivityFailure` with timeout cause. Workflow catches and branches: notify operator, escalate, or compensate. We never silently retry forever.

### Q5. The workflow needs a customer to upload a document — async, unknown timing. Pattern?
**A:** Signal method on the workflow + `Workflow.await(timeout, condition)`. The REST API exposes `POST /workflows/{id}/signals/customerDocsReady`. The workflow blocks deterministically until the signal arrives or timeout. On timeout, escalation step. Once signal received, workflow proceeds.

### Q6. Compensation step itself fails. What state are we in?
**A:** Workflow ends in failure with compensation incomplete. Status reflected in projection as `COMPENSATION_FAILED`. P1 alert. Operator API has manual intervention endpoints to retry the compensation or to mark it manually resolved with audit. We never silently swallow.

### Q7. Two operators concurrently send "cancel" signals. What happens?
**A:** Cancel is a signal; signals are sequenced by Temporal per workflow. The workflow code handles only the first cancel meaningfully; subsequent ones can be ignored (idempotent in the workflow code). Audit log records both signals.

### Q8. How do you query "all workflows blocked on customer docs"?
**A:** Two ways. (a) Temporal advanced visibility — search attributes set in workflow code (`Workflow.upsertSearchAttributes(Map.of("blockedReason","customer_docs"))`). Query via Temporal API. (b) Our projection table has `blocked_reason` indexed. Query Postgres. We use both: Temporal for ground truth, projection for joins with domain data (operator, hangar, aircraft).

### Q9. Temporal cluster is unreachable. What does our system do?
**A:** Workflow workers stall — they can't poll. Workflows themselves (in Temporal storage) are unaffected; resume on cluster recovery. Operator API returns 503 with circuit breaker open. Started workflows that haven't been persisted to Temporal get errors at start-time; client should retry. No data corruption — Temporal's storage layer (Postgres/Cassandra) is the durable substrate.

### Q10. Audit trail: regulator asks "show every action your orchestrator took during the C-check on D-AIBL on 2025-05-13." What do you produce?
**A:** Workflow history from Temporal (full event log). Step history from our projection. Audit Kafka topic mirrored to S3. The combination is end-to-end: who started the workflow, every activity invocation, every signal, every retry, every compensation, every output. Replayable via the workflow history JSON.

### Q11. We change the activity signature. In-flight workflows have queued tasks for the old signature. What happens?
**A:** Activity tasks for the old signature fail to deserialise on the new worker — task fails, Temporal retries. After max attempts, the workflow proceeds to its retry/compensation handler. **Best practice**: never change activity signatures. Add new methods, deprecate old. Or use versioned input/output schemas.

### Q12. How do you test a workflow that's supposed to take 7 days?
**A:** `TestWorkflowEnvironment` provides time skipping — `env.sleep(Duration.ofDays(7))` advances workflow time without real wait. Combined with mocked activities, full 7-day workflows execute in milliseconds in tests. We exercise timeout paths, signal paths, compensation paths.

### Q13. The team wants to write workflows in BPMN (Camunda) instead of Java. Pros and cons?
**A:** Pros: business analysts can author/visualise; better for processes that change frequently with minor logic; visual debugging. Cons: limited expressiveness for complex logic; testing is harder; refactoring across many flows is painful; ops complexity. For MRO orchestration with critical correctness and code-heavy compensation, Java SDK wins. BPMN better for, say, employee onboarding flows.

### Q14. A bug in workflow code put 50 workflows into an unrecoverable state. Recovery?
**A:** Operator API has `/force-fail` and `/force-complete` per step, audited with reason. For 50 workflows, write a one-shot tool that uses Temporal SDK to terminate and restart with a fixed input. New workflows pick up the fixed code. The terminated ones are kept in history for audit. Postmortem must produce a replay test that pins the bug.

### Q15. Why not just use Spring Batch or a cron job per step?
**A:** Cron + state-machine table + DB locks reinvents Temporal poorly. You'll get retries, signals, time-travel debugging, versioning, and history wrong on the first three production incidents. Spring Batch is for *batch* — ETL-style finite workloads, not long-running, signal-driven orchestration. The right answer is a durable execution engine; Temporal is the modern default. Mention Camunda 8 / Cadence for completeness.

---

### Quick recall card

```
ENGINE       Temporal first; hand-roll only when forbidden
SPLIT        workflow code = deterministic; activities = side effects
IDEMPOTENCY  every activity carries a workflow+step key
SAGA         compensations registered as you go; unwind on failure
SIGNALS      block on Workflow.await(timeout, condition)
VERSIONING   Workflow.getVersion markers; in-flight workflows safe
TESTS        replay tests in CI; TestWorkflowEnvironment for fast end-to-end
PROJECTION   Postgres for operator UI; Temporal for source of truth
```
