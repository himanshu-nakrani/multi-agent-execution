# Ambiguous-write and recovery runbook

## Safety rule

An `effect` row records local intent and receipts; it does not make a network call atomic with the database. Only the destination can prove deduplication or provide a queryable receipt. Never retry a non-confirmable effect merely because a worker timed out or died.

## States

| State | Meaning | Allowed next action |
|---|---|---|
| `intended` | Logical effect is registered but no claim is active | Claim once before destination I/O |
| `started` | A particular attempt/lease owns the in-flight claim | Confirm that claim, recover it, or mark it uncertain |
| `confirmed` | A destination receipt is bound to the claim | Complete the attempt or list the effect for compensation |
| `uncertain` | Outcome cannot be proven | Stop automatic retries; require operator reconciliation |
| `reconciled` | Operator confirmed the original effect with evidence | Resume when the run policy allows |
| `abandoned` | Operator rejected the effect with a reason | Terminate; do not treat the effect as confirmed |

## Dedup or queryable destination after a lost acknowledgement

1. Preserve the run ID, node ID, attempt ordinal, lease ID, and effect key from the inspector.
2. Restore a healthy worker. Confirmable retries use the same effect key and a new attempt lease.
3. For a dedup destination, retry returns the prior receipt. For a queryable destination, look up the receipt by key/reference before any write.
4. Verify that the destination has one logical row for the effect key and that the run completes with the prior `receipt_ref`.
5. If the receipt cannot be found, move the effect to `uncertain`; do not keep retrying.

## Non-confirmable destination after a lost acknowledgement

1. Stop. The run must be `needs_reconciliation`; there must be no automatic second write.
2. Preserve the inspector timeline and destination evidence. A timeout is not proof of failure, and a local `intended` row is not proof that no write occurred.
3. Obtain out-of-band evidence from the destination operator: receipt reference, query result, or an explicit statement that no write occurred.
4. In the recovery console, select the exact effect key and read the consequences.
   - **Confirm original receipt:** enter the evidence and acknowledge the consequence. This records that the original effect completed and resumes only when run state permits. It does not authorize another publish.
   - **Abandon effect:** enter a reason. This prevents dependent execution from treating the effect as confirmed. It does not delete or roll back a remote side effect.
5. Record the operator, timestamp, evidence/reason, and resulting run state. If a remote write is later discovered after abandonment, perform explicit compensation; do not rewrite history.

## Cancellation with an in-flight publish

Cancellation prevents new dispatch and cooperatively interrupts agent work. An in-flight publish may finish so its receipt or uncertain outcome can be recorded.

- A confirmed effect appears in `completed_effects` and `compensation_required`.
- An uncertain effect remains in the recovery queue even when the run is cancelled.
- Compensation is a separate explicit action. Cancellation is not rollback.

## Projection lag and rebuild (local adapter)

`projection.last_event_seq` is the newest event; `projected_event_seq` is the newest fold applied to the run view. Nonzero `lag_ms` means the inspector may be stale.

For the local development adapter only, rebuild a run from its recorded event history without replaying activities:

```bash
cd backend
../.venv/bin/python - <<'PY'
from app.db import SessionLocal
from app.projection import rebuild_projection

with SessionLocal() as session:
    print(rebuild_projection(session, "run_REPLACE_ME"))
PY
```

Temporal deployments must rebuild from Temporal history through their projection worker; the local helper is not a Temporal-history reader.
