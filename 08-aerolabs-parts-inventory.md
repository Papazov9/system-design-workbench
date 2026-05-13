# 08 — Aerolabs: Inventory Reservation for Aircraft Parts

## 1. Business explanation

Aircraft parts are tracked at **serial-number granularity** through their
entire life. A landing-gear actuator isn't just "P/N 123-456-7" — it's
*serial 88421* with a specific install history, hours flown, cycles, and
remaining life before mandatory replacement. The MRO needs to:

- Reserve parts for an upcoming work order (so they're not double-booked).
- Issue them physically when the mechanic needs them.
- Track installation onto an aircraft (linking part → tail number → ATA position).
- Track removal and route to repair / scrap / quarantine.
- Maintain certification provenance (Form 1 / 8130-3 attestations).

A mistake in this system can mean **fitting a non-airworthy part to an
aircraft** — catastrophic safety and regulatory failure.

### Why it matters
- **Airworthiness**: every part on an aircraft must be traceable to its certification chain.
- **AOG (Aircraft on Ground) economics**: a missing part costs ~$10k–$150k/day for an A320.
- **Capital efficiency**: holding inventory ties up millions; need to reuse rotables wisely.
- **Counterfeit prevention**: bogus aviation parts are a real, ongoing threat.

### What goes wrong in production
- **Double reservation**: two work orders both think part 88421 is theirs.
- **Wrong serial issued**: mechanic receives serial 88420 instead of 88421; install records become inconsistent.
- **Expired part installed**: shelf-life passed (sealants, batteries) but system didn't flag.
- **Quarantined part returned to active stock**: workflow bug skips quarantine release approval.
- **Trace gap**: a part's history has a missing event — can't prove airworthiness.

---

## 2. Functional requirements

**Stores actions**
- Receive parts (goods inwards), record cert documents.
- Issue parts to a work order / task card.
- Return unused parts.
- Move between locations (warehouse → hangar bin).

**Mechanic / engineer actions**
- Search inventory by P/N, by aircraft compatibility.
- Reserve a part for a future task.
- Confirm install (link serial → aircraft tail + ATA position + work order).
- Record removal of a part (route to repair / scrap / quarantine).

**Quality actions**
- Quarantine a part (suspect / inspection needed).
- Approve return to service from quarantine.
- Disposition non-conformities.

**External integrations**
- Procurement / ERP (purchase orders, supplier docs).
- Repair vendor management (send parts out, track turnaround).
- Aircraft configuration database (aircraft → installed-parts state).
- Operator MIS / reliability reports.

---

## 3. Non-functional requirements

| Dimension | Target |
|-----------|--------|
| **Throughput** | Hundreds of reservations/sec at peak; thousands of read queries/sec |
| **Latency** | p99 < 300 ms for reservation; <100 ms for catalog reads |
| **Availability** | 99.95% during shifts |
| **Consistency** | **Strong** on reservation/issue/install — a serial can only be in one place |
| **Durability** | Zero loss; full part history retained life-of-aircraft + 2 years (often longer) |
| **Security** | mTLS, role-based; every action logged with user identity |
| **Auditability** | Every state transition of every serial reproducible |

---

## 4. High-level architecture

- **Inventory Service** (Spring Boot) — catalog + serial state machine.
- **Postgres** — `part_master`, `serial_unit`, `location`, `reservation`, `issue`, `install_record`, `cert_document`, `outbox`.
- **Redis** — read-side cache for catalog/availability counts (read-only optimisation).
- **Object Storage** — scanned cert documents (Form 1, 8130-3) immutably stored.
- **Kafka** — `inventory.received`, `inventory.reserved`, `inventory.issued`, `inventory.installed`, `inventory.removed`.
- **Outbox publisher**.
- **Reaper** — expired reservations released.
- **Reconciliation worker** — cycle counts vs system state.
- **Observability** — Prometheus, Loki.

---

## 5. ASCII architecture diagram

```
   Tablets / WMS terminals / mechanic UI
       │ HTTPS + mTLS
       ▼
   ┌─────────────────────┐
   │  API Gateway        │
   └─────┬───────────────┘
         ▼
   ┌─────────────────────────────────┐
   │  Inventory Service              │
   │  (state machine for serials)    │
   └─┬────┬────────────┬─────────────┘
     │    │            │
     ▼    ▼            ▼
  ┌────┐┌──────┐ ┌─────────────────┐
  │ERP ││Repair│ │ Aircraft Config │
  │/POS││Vendor│ │ DB              │
  └────┘└──────┘ └─────────────────┘

   ┌──────────────────────────────────┐
   │   Postgres                       │
   │ part_master, serial_unit,        │
   │ reservation, issue, install,     │
   │ cert_document, outbox            │
   └──────┬───────────────────────────┘
          │
          ▼
   ┌──────────────┐    ┌──────────────────┐
   │ Outbox Pub.  │    │ Redis (catalog   │
   └──────┬───────┘    │  + availability) │
          │            └──────────────────┘
          ▼
   ┌────────────────────────────────────┐
   │             KAFKA                  │
   │ inventory.received/reserved/issued │
   │ inventory.installed/removed/quarantined │
   └────┬─────────────┬─────────────────┘
        ▼             ▼
   ┌──────────┐  ┌─────────────────┐
   │ Work     │  │ Aircraft Config │
   │ Order    │  │ projection      │
   │ Service  │  │ (per tail)      │
   └──────────┘  └─────────────────┘

   ┌────────────────────┐  ┌──────────────────┐
   │ Object Storage S3  │  │ Reaper +         │
   │ cert documents     │  │ Reconciliation   │
   │ (Object Lock)      │  │ workers          │
   └────────────────────┘  └──────────────────┘
```

---

## 6. Component-by-component

### Inventory Service
Owns the **serial state machine**: `IN_STOCK → RESERVED → ISSUED → INSTALLED → REMOVED → IN_REPAIR / QUARANTINE / SCRAPPED → IN_STOCK` (or terminal).

### Postgres
Single primary + sync replica. Strong consistency. The serial is the unit of state.

### Redis (catalog cache)
Cached: P/N catalog data, availability counters per (P/N, location). Invalidated on any state change. **Reservation and issue never read from cache.**

### Object Storage
Cert documents (PDF/JPG) uploaded immutably. Every cert linked by S3 URI from `cert_document` table.

### Outbox / audit / Kafka
Per foundations §1, §2.

### Reaper
Releases expired reservations. Scheduled job, `SELECT … FOR UPDATE SKIP LOCKED`.

### Reconciliation worker
Periodically compares system state to physical cycle counts (uploaded by stores). Discrepancies opened as findings.

---

## 7. Data model

```sql
CREATE TABLE part_master (
    pn              VARCHAR(64) PRIMARY KEY,        -- e.g. "ACT-LG-12345"
    description     VARCHAR(256) NOT NULL,
    ata_chapter     INT NOT NULL,
    rotable         BOOLEAN NOT NULL,               -- repairable vs consumable
    shelf_life_days INT,                            -- null if no shelf life
    cycles_limit    INT,                            -- max cycles before mandatory removal
    hours_limit     INT
);

CREATE TABLE serial_unit (
    id              UUID PRIMARY KEY,
    pn              VARCHAR(64) NOT NULL REFERENCES part_master(pn),
    serial_no       VARCHAR(64) NOT NULL,
    state           VARCHAR(32) NOT NULL,           -- IN_STOCK/RESERVED/ISSUED/INSTALLED/IN_REPAIR/QUARANTINE/SCRAPPED
    location_id     BIGINT REFERENCES location(id),
    aircraft_reg    VARCHAR(16),                    -- if INSTALLED
    ata_position    VARCHAR(64),                    -- if INSTALLED
    install_hours   NUMERIC(10,2),
    install_cycles  INT,
    removed_at      TIMESTAMPTZ,
    expiry_date     DATE,                           -- shelf life expiry
    cert_doc_id     UUID REFERENCES cert_document(id),  -- last cert
    version         INT NOT NULL DEFAULT 0,
    UNIQUE (pn, serial_no)
);
CREATE INDEX idx_su_pn_state ON serial_unit(pn, state);
CREATE INDEX idx_su_state_loc ON serial_unit(state, location_id);
CREATE INDEX idx_su_aircraft ON serial_unit(aircraft_reg) WHERE state='INSTALLED';

-- Reservations link a serial (or a P/N quantity) to a work order
CREATE TABLE reservation (
    id              UUID PRIMARY KEY,
    work_order_id   UUID NOT NULL,
    task_card_id    UUID,
    pn              VARCHAR(64) NOT NULL,
    serial_unit_id  UUID,                           -- NULL until allocated to a specific serial (for consumables: never set)
    quantity        INT NOT NULL DEFAULT 1,
    state           VARCHAR(32) NOT NULL,           -- PENDING/ALLOCATED/ISSUED/RETURNED/EXPIRED/CANCELLED
    requested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at      TIMESTAMPTZ NOT NULL,
    fulfilled_at    TIMESTAMPTZ,
    requested_by    BIGINT NOT NULL,
    idempotency_key VARCHAR(64) NOT NULL,
    UNIQUE (work_order_id, idempotency_key)
);
CREATE INDEX idx_res_state_expiry ON reservation(state, expires_at);
CREATE INDEX idx_res_serial ON reservation(serial_unit_id) WHERE serial_unit_id IS NOT NULL;

-- Issue records (parts physically handed out)
CREATE TABLE issue_record (
    id              UUID PRIMARY KEY,
    reservation_id  UUID NOT NULL REFERENCES reservation(id),
    serial_unit_id  UUID NOT NULL REFERENCES serial_unit(id),
    issued_by       BIGINT NOT NULL,
    issued_to       BIGINT NOT NULL,                -- mechanic
    issued_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (serial_unit_id, reservation_id)
);

-- Install records (part fitted to aircraft)
CREATE TABLE install_record (
    id              UUID PRIMARY KEY,
    serial_unit_id  UUID NOT NULL REFERENCES serial_unit(id),
    work_order_id   UUID NOT NULL,
    task_card_id    UUID NOT NULL,
    aircraft_reg    VARCHAR(16) NOT NULL,
    ata_position    VARCHAR(64) NOT NULL,
    installed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    installed_by    BIGINT NOT NULL,
    cert_doc_id     UUID NOT NULL REFERENCES cert_document(id),
    UNIQUE (serial_unit_id, installed_at)           -- a serial can be installed multiple times over its life
);
CREATE INDEX idx_install_aircraft ON install_record(aircraft_reg);

CREATE TABLE removal_record (
    id              UUID PRIMARY KEY,
    serial_unit_id  UUID NOT NULL REFERENCES serial_unit(id),
    install_record_id UUID NOT NULL REFERENCES install_record(id),
    removed_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    removal_reason  VARCHAR(64) NOT NULL,           -- SCHEDULED/UNSCHEDULED/SUSPECT/MOD
    routed_to       VARCHAR(32) NOT NULL,           -- REPAIR/SCRAP/QUARANTINE/STOCK
    notes           TEXT
);

CREATE TABLE cert_document (
    id              UUID PRIMARY KEY,
    type            VARCHAR(32) NOT NULL,           -- EASA_FORM_1/FAA_8130_3/COC
    s3_uri          VARCHAR(500) NOT NULL,
    issued_by       VARCHAR(128),
    issued_at       DATE,
    serial_unit_id  UUID REFERENCES serial_unit(id),
    upload_hash     CHAR(64) NOT NULL,
    uploaded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- foundations §1 and §2
CREATE TABLE idempotency_record (...);
CREATE TABLE outbox_event (...);
```

### Constraints
- `UNIQUE(pn, serial_no)` — globally unique serial.
- `UNIQUE(work_order_id, idempotency_key)` on reservation — no duplicate reservations.
- `UNIQUE(serial_unit_id, reservation_id)` on issue — issue once per reservation.
- `serial_unit.state` enforced via app-layer state machine + DB CHECK.

### Transaction boundaries
- **Reserve specific serial**: one tx — `UPDATE serial_unit SET state='RESERVED' WHERE id=? AND state='IN_STOCK' AND version=?` (CAS), INSERT reservation, INSERT outbox.
- **Reserve by P/N (any-serial)**: pick the oldest available serial via `SELECT … FROM serial_unit WHERE pn=? AND state='IN_STOCK' ORDER BY received_at LIMIT 1 FOR UPDATE SKIP LOCKED`, then update.
- **Issue**: one tx — verify reservation, transition serial to ISSUED, INSERT issue_record, update reservation.
- **Install**: one tx — verify cert_doc valid, transition serial to INSTALLED, INSERT install_record, INSERT outbox (downstream aircraft config consumer updates).
- **Remove**: one tx — INSERT removal_record, transition serial to IN_REPAIR/QUARANTINE/SCRAPPED, INSERT outbox.

---

## 8. API design

### Reserve specific serial
```
POST /v1/reservations
Headers: Idempotency-Key: <uuid>
Body: {
  "workOrderId": "wo-abc",
  "taskCardId":  "tc-def",
  "pn":          "ACT-LG-12345",
  "serialNo":    "88421",
  "ttlHours":    72
}
```
Response: `201 { "reservationId":"r-77ab", "state":"ALLOCATED", "serialUnitId":"..." }`

### Reserve by P/N (any-serial; for rotables; system picks)
```
POST /v1/reservations
Body: {
  "workOrderId": "wo-abc",
  "pn":          "BRG-001",
  "quantity":    4,
  "ttlHours":    24
}
```

### Issue
```
POST /v1/issues
Headers: Idempotency-Key: <uuid>
Body: {
  "reservationId": "r-77ab",
  "serialUnitId":  "...",          // for explicit selection from a multi-qty reservation
  "issuedTo":      <mechanicUserId>
}
```

### Install
```
POST /v1/installs
Body: {
  "serialUnitId": "...",
  "workOrderId":  "wo-abc",
  "taskCardId":   "tc-def",
  "aircraftReg":  "D-AIBL",
  "ataPosition":  "32-11-01-LH",
  "certDocId":    "cd-123"
}
```

### Remove
```
POST /v1/removals
Body: {
  "serialUnitId":   "...",
  "installRecordId":"ir-...",
  "removalReason":  "UNSCHEDULED",
  "routedTo":       "QUARANTINE",
  "notes":          "Unusual wear pattern"
}
```

### Quarantine release (separate, audited)
```
POST /v1/serials/{id}/release-from-quarantine
Body: { "approverUserId": ..., "approverCertId": "..." }
```

### Errors
| HTTP | code | when |
|------|------|------|
| 403  | `not_certified` | user lacks role to issue/install |
| 404  | `serial_not_found` |  |
| 409  | `serial_not_available` | not in IN_STOCK / RESERVED state |
| 409  | `reservation_expired` |  |
| 409  | `cert_doc_invalid` | install with missing cert |
| 422  | `quantity_unavailable` | not enough in stock |
| 422  | `idempotency_conflict` |  |

---

## 9. Event design

| Topic | Key | Schema |
|-------|-----|--------|
| `inventory.received.v1` | `pn` | `{serialUnitId, pn, serialNo, location, certDocId}` |
| `inventory.reserved.v1` | `workOrderId` | `{reservationId, pn, serialUnitId?, qty}` |
| `inventory.issued.v1` | `workOrderId` | `{issueId, serialUnitId, mechanicId}` |
| `inventory.installed.v1` | `aircraftReg` | `{serialUnitId, aircraftReg, ataPosition, woId}` |
| `inventory.removed.v1` | `aircraftReg` | `{serialUnitId, aircraftReg, ataPosition, routedTo}` |
| `inventory.quarantined.v1` | `serialUnitId` | `{serialUnitId, reason}` |
| `audit.inventory.v1` | `serialUnitId` | full action audit |

### Partitioning
- Reservation/issue topics keyed by `workOrderId` so consumers see WO events in order.
- Install/remove topics keyed by `aircraftReg` so aircraft-config projection sees per-tail events in order.

### Retry & DLQ
Tiered retry. Aircraft config projection consumer must be exactly-as-once at the projection level (UNIQUE on `serial_unit_id, install_record_id` for installs).

---

## 10. Consistency strategy

| Boundary | Guarantee |
|----------|-----------|
| Serial state transition + reservation/issue/install record + outbox | Strong (one tx) |
| Reservation → issue → install lifecycle | Strong via state machine + idempotency |
| Catalog availability cache | Eventual (Redis), invalidated on event |
| Aircraft configuration projection | Eventual via Kafka, eventually-correct via dedupe |
| Cert document linkage | Strong: install requires valid cert_doc reference |

### Avoiding races
- **Two work orders both try to reserve serial 88421**: conditional UPDATE
  with `state='IN_STOCK'` ensures only one succeeds. Optimistic lock via `version`.
- **Reserve-by-PN concurrent picks**: `FOR UPDATE SKIP LOCKED` ensures each
  picker gets a different serial.
- **Issue races against expiry reaper**: reaper only releases reservations in
  PENDING/ALLOCATED state; if the reservation transitioned to ISSUED, reaper skips.

---

## 11. Failure scenarios

| Scenario | Design response |
|----------|-----------------|
| Two work orders reserve same serial concurrently | Conditional UPDATE serialises; second sees `serial_not_available`. |
| Mechanic installs wrong serial (88420 instead of 88421) | Install validation: scanned barcode/serial must match the issued reservation. Mismatch refused. |
| Cert document scan fails to upload to S3 | Install API returns 503 if cert_doc_id can't be created. Mechanic retries; idempotency key prevents duplicates. |
| Reservation TTL expires before issue | Reaper releases serial back to IN_STOCK. Mechanic sees reservation gone, must re-reserve. |
| Quarantined part accidentally moved to stock via UI bug | State machine refuses transition QUARANTINE → IN_STOCK without quarantine release endpoint (which requires approver cert). DB state diagram enforces. |
| Aircraft config projection lags by 30 min | Operational dashboards stale but no safety impact. Alert on lag. Catch-up automatic. |
| Cycle count discrepancy: physical 99, system 100 | Reconciliation worker raises a finding. Stores investigates — could be misplaced unit, theft, system bug. Adjustment posted with audit (separate `inventory_adjustment` table, signed off). |
| Bad deploy: state machine permits install of QUARANTINED serial | Pre-deploy state-machine property tests cover this. Canary fails, rollback. |
| Repair vendor returns a part with a wrong serial label | Receiving inspector must verify; if mismatch, part rejected back to vendor. Receiving record links vendor RMA + cert + actual scanned serial. |

---

## 12. Java / Spring Boot implementation plan

### Package structure
```
com.aerolabs.inventory
├── api
│   ├── ReservationController.java
│   ├── IssueController.java
│   ├── InstallController.java
│   ├── RemovalController.java
│   └── dto/...
├── domain
│   ├── SerialUnit.java
│   ├── SerialState.java
│   ├── Reservation.java
│   ├── ReservationState.java
│   └── ...
├── service
│   ├── ReservationService.java
│   ├── AllocationService.java        (picks a serial when given a P/N + qty)
│   ├── IssueService.java
│   ├── InstallService.java
│   ├── RemovalService.java
│   ├── QuarantineService.java
│   └── CertDocumentService.java
├── repository / infra
│   ├── kafka/OutboxPublisher.java
│   ├── scheduler/ReservationReaper.java
│   ├── scheduler/ReconciliationWorker.java
│   └── s3/CertDocUploader.java
├── config / ...
└── InventoryApplication.java
```

### Tests
- State-machine property test: every state × event → legal/illegal correct.
- Concurrent reserve same serial → exactly one succeeds.
- Concurrent reserve-by-PN with 5 serials in stock and 5 parallel reservations → each gets a different serial.
- Install requires valid cert_doc; missing → refused.
- Quarantine release requires approver cert.
- TTL reaper releases expired reservations and emits event.

---

## 13. Code skeletons

### Reservation service (specific serial)

```java
@Service
@RequiredArgsConstructor
public class ReservationService {

    private final SerialUnitRepository serials;
    private final ReservationRepository reservations;
    private final OutboxRepository outbox;
    private final Clock clock;

    @Transactional
    public Reservation reserveSerial(ReserveSerialRequest req, JwtUser user) {
        // CAS: only if currently IN_STOCK
        int updated = serials.tryReserve(req.serialUnitId());
        if (updated == 0) {
            SerialUnit s = serials.findById(req.serialUnitId())
                .orElseThrow(SerialNotFoundException::new);
            throw new SerialNotAvailableException(s.getState());
        }
        Reservation r;
        try {
            r = Reservation.builder()
                    .id(UUID.randomUUID())
                    .workOrderId(req.workOrderId())
                    .taskCardId(req.taskCardId())
                    .pn(req.pn())
                    .serialUnitId(req.serialUnitId())
                    .quantity(1)
                    .state(ReservationState.ALLOCATED)
                    .requestedAt(clock.instant())
                    .expiresAt(clock.instant().plus(req.ttl()))
                    .requestedBy(user.getId())
                    .idempotencyKey(req.idempotencyKey())
                    .build();
            reservations.save(r);
        } catch (DataIntegrityViolationException dup) {
            // duplicate reservation (work_order + idem key); roll back the serial CAS
            throw dup;   // outer @Transactional rolls back
        }
        outbox.append("INVENTORY", req.workOrderId().toString(),
                "RESERVED", json(r));
        return r;
    }
}
```

### Allocation service (any-serial reserve-by-PN)

```java
@Service
@RequiredArgsConstructor
public class AllocationService {

    private final SerialUnitRepository serials;
    private final ReservationRepository reservations;
    private final OutboxRepository outbox;
    private final Clock clock;

    @Transactional
    public Reservation reserveByPn(ReserveByPnRequest req, JwtUser user) {
        int qty = req.quantity();
        List<SerialUnit> picked = serials.lockOldestInStock(req.pn(), qty);
        if (picked.size() < qty) throw new QuantityUnavailableException(req.pn(), qty, picked.size());

        // Mark all reserved
        for (SerialUnit s : picked) {
            s.setState(SerialState.RESERVED);
            s.setVersion(s.getVersion() + 1);
        }

        // Single multi-qty reservation referencing serial IDs via `reservation_serial` join (omitted for brevity)
        Reservation r = Reservation.builder()
                .id(UUID.randomUUID())
                .workOrderId(req.workOrderId())
                .pn(req.pn())
                .quantity(qty)
                .state(ReservationState.ALLOCATED)
                .requestedAt(clock.instant())
                .expiresAt(clock.instant().plus(req.ttl()))
                .requestedBy(user.getId())
                .idempotencyKey(req.idempotencyKey())
                .build();
        reservations.save(r);

        outbox.append("INVENTORY", req.workOrderId().toString(),
                "RESERVED", json(r, picked));
        return r;
    }
}
```

### Repository (CAS + lock-skip)

```java
public interface SerialUnitRepository extends JpaRepository<SerialUnit, UUID> {

    @Modifying
    @Query(value = """
        UPDATE serial_unit
           SET state = 'RESERVED', version = version + 1
         WHERE id = :id AND state = 'IN_STOCK'
        """, nativeQuery = true)
    int tryReserve(@Param("id") UUID id);

    @Query(value = """
        SELECT * FROM serial_unit
         WHERE pn = :pn AND state = 'IN_STOCK'
         ORDER BY received_at
         LIMIT :n
         FOR UPDATE SKIP LOCKED
        """, nativeQuery = true)
    List<SerialUnit> lockOldestInStock(@Param("pn") String pn, @Param("n") int n);
}
```

### Install service

```java
@Service
@RequiredArgsConstructor
public class InstallService {

    private final SerialUnitRepository serials;
    private final InstallRecordRepository installs;
    private final CertDocumentService certs;
    private final OutboxRepository outbox;
    private final Clock clock;

    @Transactional
    public InstallRecord install(InstallRequest req, JwtUser user) {
        SerialUnit s = serials.lockForUpdate(req.serialUnitId()).orElseThrow();
        if (s.getState() != SerialState.ISSUED)
            throw new IllegalStateTransitionException(s.getState(), SerialState.INSTALLED);

        certs.requireValid(req.certDocId(), req.serialUnitId());

        s.setState(SerialState.INSTALLED);
        s.setAircraftReg(req.aircraftReg());
        s.setAtaPosition(req.ataPosition());
        s.setCertDocId(req.certDocId());
        s.setInstallHours(req.aircraftHoursAtInstall());
        s.setInstallCycles(req.aircraftCyclesAtInstall());

        InstallRecord ir = installs.save(InstallRecord.builder()
                .id(UUID.randomUUID())
                .serialUnitId(req.serialUnitId())
                .workOrderId(req.workOrderId())
                .taskCardId(req.taskCardId())
                .aircraftReg(req.aircraftReg())
                .ataPosition(req.ataPosition())
                .installedAt(clock.instant())
                .installedBy(user.getId())
                .certDocId(req.certDocId())
                .build());

        outbox.append("INVENTORY", req.aircraftReg(),
                "INSTALLED", json(s, ir));
        return ir;
    }
}
```

### Reaper

```java
@Component
@RequiredArgsConstructor
public class ReservationReaper {

    private final ReservationRepository reservations;
    private final SerialUnitRepository serials;
    private final OutboxRepository outbox;

    @Scheduled(fixedDelay = 60_000)
    public void sweep() {
        var batch = reservations.lockExpired(200);
        for (Reservation r : batch) expireOne(r);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    void expireOne(Reservation r) {
        // Multi-qty: release all referenced serials. Shown for single-serial case.
        if (r.getSerialUnitId() != null) {
            serials.releaseToStock(r.getSerialUnitId());
        }
        r.setState(ReservationState.EXPIRED);
        outbox.append("INVENTORY", r.getWorkOrderId().toString(), "RESERVATION_EXPIRED", json(r));
    }
}
```

### Quarantine release (separate, audited)

```java
@Service
public class QuarantineService {

    @Transactional
    public void releaseFromQuarantine(UUID serialUnitId, JwtUser approver, String approverCertId, String notes) {
        certValidator.requireQualityApprover(approver, approverCertId);

        SerialUnit s = serials.lockForUpdate(serialUnitId).orElseThrow();
        if (s.getState() != SerialState.QUARANTINE)
            throw new IllegalStateTransitionException(s.getState(), SerialState.IN_STOCK);

        s.setState(SerialState.IN_STOCK);

        actions.save(QuarantineAction.builder()
                .serialUnitId(serialUnitId)
                .actionType(QuarantineActionType.RELEASE)
                .actorUserId(approver.getId())
                .actorCertId(approverCertId)
                .notes(notes)
                .build());

        outbox.append("INVENTORY", serialUnitId.toString(), "QUARANTINE_RELEASED", json(s));
    }
}
```

### Integration test (concurrent reservation by PN)

```java
@Test
void concurrentReserveByPnDoesNotDoubleAllocate() throws Exception {
    seedSerials("BRG-001", count = 5);
    var pool = Executors.newFixedThreadPool(10);
    var results = pool.invokeAll(IntStream.range(0, 10)
        .mapToObj(i -> (Callable<Reservation>) () ->
            client.reserveByPn("BRG-001", 1, "wo-" + i))
        .toList());
    long ok = results.stream().filter(this::succeeded).count();
    long fail = results.stream().filter(r -> !succeeded(r)).count();
    assertThat(ok).isEqualTo(5);
    assertThat(fail).isEqualTo(5);

    long inStock = jdbc.queryForObject(
        "SELECT count(*) FROM serial_unit WHERE pn='BRG-001' AND state='IN_STOCK'",
        Long.class);
    assertThat(inStock).isZero();
}
```

---

## 14. Interview explanation

### 2-minute pitch
> "Inventory at serial-number granularity. Each serial is a state-machine row;
> transitions are CAS updates so two work orders can't reserve the same one.
> Reservations have TTL with a reaper releasing expired ones. Reserve-by-P/N
> picks oldest-first via `FOR UPDATE SKIP LOCKED`. Install records link
> serial → aircraft → ATA position with the cert document reference — that's
> the airworthiness chain. Cert documents stored immutably in S3 with Object
> Lock. Quarantine is a one-way door from a non-IN_STOCK state; only an
> explicit, audited release endpoint puts a serial back. Reconciliation
> against physical cycle counts surfaces discrepancies as findings — never
> auto-corrected."

### 10-minute deep dive
1. Why serial-level granularity (airworthiness, not just SKU count).
2. State machine on the board.
3. Two reservation flavours: specific serial vs reserve-by-P/N.
4. Concurrency: CAS for specific, SKIP LOCKED for any-serial.
5. Install record + cert document = airworthiness proof.
6. Reaper for expired reservations.
7. Quarantine flow with explicit approval.
8. Reconciliation as the safety net.

### Tradeoffs
- **Single Postgres vs sharded**: scale doesn't demand sharding; consistency does demand simplicity.
- **Cache for availability**: read-only. Reservation always hits primary.
- **Rotables vs consumables**: rotables tracked by serial, consumables by P/N + qty. Different code paths in reservation; same audit discipline.
- **Reserve TTL**: long enough to cover real workflow (24–72h), short enough to free stuck stock.

### Senior-level details
- "Cycle and hour limits on rotables are enforced at install time — a part
  with insufficient remaining life is refused and routed to repair."
- "Cert document hash is stored on upload. Daily integrity job re-hashes S3
  objects to detect tampering."
- "Quarantine is one-way until explicit release — that's the point. Bug-fix
  releases never automatically re-quarantine or release; that's a stores
  workflow with audit."
- "Aircraft configuration projection is eventually consistent but reproducible
  — replay events on a tail and you get the as-of-time fleet config."

### Mistakes to avoid saying
- "Treat parts like e-commerce inventory" — granularity and audit are completely different.
- "Cache the availability for fast reads" — fine for *display*, never for the reservation decision.
- "We can auto-quarantine and release" — no, both are explicit, audited.
- "Lock the entire P/N for reservation" — no; we lock specific rows with SKIP LOCKED.

---

## 15. 15 hard interviewer questions

### Q1. Why serial granularity instead of SKU + quantity counters?
**A:** Aviation parts have individual identity, history, life remaining, certification provenance. A "10 of P/N X in stock" model loses critical information. We need to know which specific serial was installed on which aircraft, when, by whom, with what cert. Counters can't represent that. Consumables (sealants, fasteners) are an exception — those are P/N + qty.

### Q2. Two work orders try to reserve serial 88421 within 1 ms of each other. What happens?
**A:** Conditional UPDATE: `UPDATE serial_unit SET state='RESERVED' WHERE id=? AND state='IN_STOCK'`. Postgres serialises the update on the row. First wins (1 row updated). Second sees 0 rows updated → service throws `SerialNotAvailableException`, returns 409. UI shows the loser the current state.

### Q3. Reserve-by-P/N with quantity 4 and only 3 in stock. Behavior?
**A:** `lockOldestInStock("PN", 4)` returns 3 rows. Service throws `QuantityUnavailableException(requested=4, available=3)`. Caller decides: accept partial (re-call with qty 3 + escalate procurement), or reject and notify planner.

### Q4. Mechanic scans wrong serial when installing. What protects?
**A:** Install API requires `serialUnitId` and validates the serial is currently in `ISSUED` state with a matching reservation for the work order. If the scanned serial doesn't match the issued reservation, install rejects with 409. The handheld scanner workflow surfaces this to the mechanic immediately.

### Q5. A serial in QUARANTINE is mistakenly issued to a mechanic by a UI bug. How does the system prevent?
**A:** Issue API has a state check: serial must be in RESERVED state for the corresponding reservation. QUARANTINE serials don't have active reservations. Even if a phantom reservation existed, the state machine refuses ISSUED transition from QUARANTINE. Belt-and-braces: DB CHECK enforces legal `(reservation.state, serial.state)` combinations via app code, with a daily consistency job.

### Q6. The cert document hash on a stored S3 object differs from the recorded hash. What does it mean and what do we do?
**A:** Tampering or corruption. Integrity check job alerts. Affected serials' airworthiness in question — quarantine all serials referencing that doc. Investigate: was the S3 bucket misconfigured (lock not enabled), insider action, or accidental overwrite? Restore from backup if available; otherwise the parts may need to be re-certified before reinstallation.

### Q7. A part's shelf life expires in stock. What happens?
**A:** Daily scheduled job scans `serial_unit WHERE expiry_date <= now() AND state='IN_STOCK'`. Auto-transitions to `EXPIRED` (a state that's a sub-type of QUARANTINE — must be explicitly dispositioned by quality, usually scrapped). Outbox event notifies stores to physically segregate.

### Q8. How do you recover when a reservation reaper crashes mid-batch?
**A:** Each `expireOne()` is `Propagation.REQUIRES_NEW` — independent transaction. Crash mid-batch leaves earlier rows EXPIRED, later rows still PENDING. Next reaper tick picks up the rest because `lockExpired` filters on state. Idempotent and resumable.

### Q9. The receiving department gets a part with no Form 1. What's the workflow?
**A:** Part received but `cert_doc_id` is null. Serial enters `QUARANTINE` immediately (cannot be IN_STOCK without cert). Quality investigates — request cert from supplier or reject delivery. Once cert obtained and uploaded, quality release-from-quarantine and the serial transitions to IN_STOCK with the new cert linked.

### Q10. How does the aircraft configuration projection stay consistent with the installs?
**A:** Aircraft Config Service consumes `inventory.installed.v1` (keyed by `aircraftReg` for ordering). Each event upserts a row in `aircraft_config(aircraft_reg, ata_position) → serial_unit_id`. Removal events do the inverse. Idempotent on `(aircraftReg, ataPosition, installRecordId)` — replays don't double-apply. Eventually consistent, typically <1s lag.

### Q11. We need to know "what was installed on D-AIBL on 2024-12-01"? Time-travel query?
**A:** From event log: replay `inventory.installed/removed.v1` events for `D-AIBL` up to that timestamp. Build state. Or maintain a snapshot table `aircraft_config_snapshot(aircraft_reg, snapshot_date, ...)` updated nightly. Reports take the snapshot + delta. For audits, both are kept.

### Q12. Repair vendor turnaround: we send out part 88421 for repair. They send back a different part 88555. How does the system handle?
**A:** Outgoing shipment recorded as `removal_record` with `routedTo=REPAIR`, vendor RMA reference. When the package returns, receiving inspector scans the actual serial returned. If different serial: stores must reconcile with vendor (paperwork, did they swap?). System enforces — the "return from vendor" workflow requires entering the actual serial received; it's not auto-assumed to be the one we sent.

### Q13. A regulator asks: "show me every action on serial 88421 ever." Implementation?
**A:** Index on `serial_unit_id` across all action tables (issue_record, install_record, removal_record, quarantine_action). Single query joining them or a unified `inventory_event` view. Plus the audit Kafka topic mirrored to S3 — full history queryable via Athena. The serial's life is fully reconstructible.

### Q14. We're evaluating shifting to event sourcing fully — is it worth it?
**A:** Event sourcing fits this domain well (everything is an event in a serial's life). Pros: natural fit, perfect audit, time-travel free. Cons: query complexity (need projections for every read shape), schema evolution pain, ops complexity. Hybrid is common: append-only event store + materialised projections (which is essentially what the current design is). I'd commit to full ES if the team had ES experience and the projection complexity grew. Otherwise, this hybrid is pragmatic.

### Q15. What's the difference between `IN_REPAIR` and `QUARANTINE`?
**A:** `IN_REPAIR` = part removed for scheduled maintenance / rework, expected to return airworthy after repair workflow. `QUARANTINE` = part is suspect and must not enter active stock until quality investigates. Different recovery paths: IN_REPAIR transitions to IN_STOCK upon repair vendor's certification; QUARANTINE requires explicit quality release. Treating them the same would mean a suspect part could quietly become available without sign-off — exactly the failure mode quarantine exists to prevent.

---

### Quick recall card

```
GRANULARITY    serial-level for rotables; P/N + qty for consumables
STATE MX       IN_STOCK→RESERVED→ISSUED→INSTALLED→REMOVED→{IN_REPAIR/QUARANTINE/SCRAPPED/IN_STOCK}
RESERVE        CAS for specific serial; FOR UPDATE SKIP LOCKED for any-serial
TTL            reaper releases expired reservations; per-row REQUIRES_NEW tx
INSTALL        requires valid cert_doc; emits inventory.installed keyed by aircraftReg
QUARANTINE     one-way; explicit release with approver cert
AUDIT          event log + S3 mirror + cert hash integrity
```
