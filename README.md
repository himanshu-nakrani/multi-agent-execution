# Distributed Multi-Agent Execution Platform

Resume a workflow after failure: durable DAG execution, approval waits, and explicit effect reconciliation. Which operations are safe to repeat?

## Implemented vertical slice

- FastAPI control plane with server-resolved demo identities, tenant-scoped queries, immutable agent/workflow revisions, graph/schema/tool validation, launch budgets, and idempotent run creation/rerun.
- DAGs up to 20 nodes and 8 parallel branches, parallel joins, optional-input markers, attempt leases, stale-completion rejection, cost reservations/settlements, and per-tenant/global model caps.
- Exact-artifact reviewer decisions with self-approval denial and 24-hour expiry, idempotent cancellation, and explicit compensation listings.
- Stable effect keys with dedup, queryable, and deliberately non-confirmable mock destinations. Ambiguous non-confirmable writes pause for operator reconciliation instead of retrying blindly.
- Sequenced tenant-scoped events, artifact references/hashes, projection lag, and local projection rebuilds.
- Next.js registration, run inspector, attempt/event timeline, approval/cancel actions, and consequence-first recovery console.
- A real Temporal workflow/gateway/worker path with model, tool, and publish queues. The separate `local` adapter is only for development and deterministic tests.

The specification remains the design authority: `docs/SPEC.md`.

## Run locally

Requirements: Python 3.12+, Node 20+, and (for the Temporal path) a Temporal server.

```bash
make install
make test
make backend     # terminal 1: explicit local development adapter
make frontend    # terminal 2: http://localhost:3000
```

Open `http://localhost:3000` and save one of the fixed demo bearer tokens. Identity and roles come from the token on the server, never from request JSON.

| Token | Tenant | Roles |
|---|---|---|
| `demo-author-a` | tenant-a | author, operator |
| `demo-operator-a` | tenant-a | operator |
| `demo-reviewer-a` | tenant-a | reviewer |
| `demo-author-b` | tenant-b | author, operator |
| `demo-operator-b` | tenant-b | operator |
| `demo-reviewer-b` | tenant-b | reviewer |

These are demo identities, not production authentication.

Run the reference workflow through the public API:

```bash
python3 scripts/demo_reference.py
```

It registers versioned agents, runs research and metrics concurrently, joins them into a draft, waits for exact-revision approval, and publishes to the mock outbox.

```bash
# Reject the exact artifact and publish nothing.
python3 scripts/demo_reference.py --decision reject

# Cancel an active attempt; the repeated key returns 202 then 200.
python3 scripts/demo_reference.py --cancel --latency-s 5
```

## Run with Postgres and Temporal

```bash
docker compose up --build
```

Compose starts Postgres, Temporal, the FastAPI API, a `python -m app.worker` worker, and Next.js. API and worker share Postgres and the artifact volume. The default Compose execution backend is `temporal`; set `EXECUTION_BACKEND=local` only for an explicitly local demo.

For an existing Temporal server on `localhost:7233`:

```bash
make worker                            # terminal 1
EXECUTION_BACKEND=temporal make backend  # terminal 2
```

The worker listens on `${TEMPORAL_TASK_QUEUE}`, `${TEMPORAL_TASK_QUEUE}:model`, `${TEMPORAL_TASK_QUEUE}:tool`, and `${TEMPORAL_TASK_QUEUE}:publish`.

## Exercise ambiguous publication

```bash
# Dedup destination: recover the prior receipt without a second row.
python3 scripts/demo_reference.py --mode dedup --lose-ack

# Non-confirmable destination: stop in needs_reconciliation.
python3 scripts/demo_reference.py --mode non_confirmable --lose-ack
```

For the second run, use the recovery console with out-of-band destination evidence. Confirmation resumes the original effect; abandonment terminates it. Neither action assumes rollback or permission to publish again. See `docs/RUNBOOK.md`.

## Verification

```bash
cd backend && ../.venv/bin/python -m pytest
npm --prefix frontend run typecheck
npm --prefix frontend run build
```

The tests use deterministic mock activities and isolated databases. They cover graph rejection, tenant isolation, concurrent launch/rerun idempotency, parallel joins, approval expiry, stale leases, budget accounting, crash recovery, and ambiguous effects.

### Current evidence boundary

- No 500-workflow/100-failure campaign has been run; no p95 recovery or fairness-target result is claimed.
- The real worker and API have been exercised with `WorkflowEnvironment.start_local()` and a scratch Postgres database through approval, non-confirmable reconciliation, rejection, and cancellation. Compose is statically validated but has not been run with Docker.
- Model caps are process-local; worker replicas multiply them. Cross-process fair queueing remains deployment work.
- Activities use deterministic ADK-like mocks, filesystem artifacts, and a mock outbox. Real Google ADK, MCP providers, model gateways, and shared object storage must be substituted at those typed boundaries.
- A local database uniqueness rule cannot prove exactly one remote effect. Safety comes from destination dedup/receipt lookup or explicit reconciliation.

---
Private portfolio project. Spec: GenAI Project Specifications (2026-12-29). Build order across portfolio: llm-eval-platform -> ai-sre-agent -> multi-agent-execution (with Aegis) -> llm-gateway.
