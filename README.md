# Distributed Multi-Agent Execution Platform

A reference implementation of durable, tenant-scoped DAG execution for multi-agent workflows. It combines versioned agent and workflow definitions, Temporal-backed execution, human approvals, content-addressed artifacts, and explicit recovery for ambiguous external side effects.

> **Project status:** this is a working reference implementation, not a production-ready agent platform. The Temporal execution path is real; model/tool providers and the outbox are deterministic mocks, and authentication is demo-only. See [Current boundaries](#current-boundaries).

## Why this project exists

Retrying a failed agent call is not enough for a distributed workflow. A worker may die after publishing an artifact, an approval may wait for hours, or a network timeout may hide whether a remote side effect actually happened.

This project makes those states explicit:

- Workflow and agent definitions are immutable and pinned when a run starts.
- Every attempt has a lease, so stale workers cannot overwrite newer state.
- Approvals refer to an exact artifact revision rather than a mutable “latest” output.
- External effects have stable idempotency keys and receipt state.
- Ambiguous non-confirmable writes stop for operator reconciliation instead of being retried blindly.

## Implemented capabilities

| Area | Behavior |
| --- | --- |
| Definitions | Versioned agents and workflows, JSON Schema validation, tool allowlists, immutable run pins, and DAG validation |
| Execution | Parallel branches and joins, optional dependencies, attempt leases, stale-completion rejection, cancellation, and manual rerun |
| Resource controls | Launch-time cost and wall-clock budgets, append-only cost accounting, and model concurrency limits |
| Approvals | Exact-artifact reviewer decisions, self-approval denial, expiration, and idempotent decision handling |
| Observability | Tenant-scoped event sequences, attempt history, artifact references and hashes, run projections, and projection-lag reporting |
| External effects | Stable effect keys with dedup, queryable, and deliberately non-confirmable mock destinations |
| Recovery | Worker restart recovery, lost-acknowledgement handling, operator reconciliation, and compensation listings |
| Console | Definition registration, run launch, attempt/event inspection, approval, cancellation, and recovery workflows |

Graphs are limited to 20 nodes and 8 parallel branches in the current validator.

## Architecture

```mermaid
flowchart LR
    UI[Next.js console] -->|HTTP /v1| API[FastAPI control plane]
    API --> DB[(PostgreSQL or SQLite)]
    API -->|Start, signal, query| TS[Temporal server]
    TS <-->|Tasks and results| W[Temporal workers]
    W --> DB
    W --> FS[Artifact storage]
    W --> ADK[Mock model and tool activities]
    W --> OUT[Mock outbox]
```

The API owns authentication, authorization, validation, and run launch. Temporal owns durable workflow replay, timers, and activity retry in the `temporal` backend. Workers own model, tool, persistence, and publication activities.

`EXECUTION_BACKEND=local` selects a separate in-process adapter for development and deterministic tests. It is not a substitute for Temporal in a deployed multi-process system.

### Reference workflow

```mermaid
flowchart LR
    R[Research] --> D[Draft]
    M[Metrics] --> D
    D --> A{Exact artifact approval}
    A -->|Approve| P[Publish]
    A -->|Reject| X[Rejected]
    P --> O[Mock outbox]
```

Research and metrics run concurrently. Draft waits for both. Publication occurs only after approval of the draft artifact presented to the reviewer.

## Quick start

### Option 1: Docker Compose

Prerequisite: Docker with the Compose plugin.

```bash
docker compose up --build
```

Compose starts PostgreSQL, Temporal, the FastAPI API, a Temporal worker, and the Next.js console. The default execution backend is `temporal`; PostgreSQL and artifact data use named volumes.

| Surface | URL |
| --- | --- |
| Console | http://localhost:3000 |
| API | http://localhost:8000 |
| Interactive OpenAPI docs | http://localhost:8000/docs |
| Health check | http://localhost:8000/health |
| Temporal gRPC | `localhost:7233` |

To stop the services:

```bash
docker compose down
```

### Option 2: local development adapter

Prerequisites: Python 3.12+ and Node.js 20+.

```bash
make install
make test
```

Then use separate terminals:

```bash
# Terminal 1: API with the explicit development adapter
EXECUTION_BACKEND=local make backend

# Terminal 2: Next.js console
make frontend
```

Open http://localhost:3000. By default, the local API uses SQLite and filesystem artifacts under the backend working directory.

### Option 3: Temporal without Docker

Start a Temporal server separately, then use the same database, artifact, namespace, and task-queue configuration for the API and worker.

```bash
# Terminal 1: Temporal worker
EXECUTION_BACKEND=temporal make worker

# Terminal 2: Temporal-backed API
EXECUTION_BACKEND=temporal make backend

# Terminal 3: Next.js console
make frontend
```

The defaults expect Temporal at `localhost:7233`. Use PostgreSQL for deployed or multi-process runs rather than independent SQLite files.

The worker polls four queues derived from `TEMPORAL_TASK_QUEUE`:

- `${TEMPORAL_TASK_QUEUE}` for workflow and persistence activities
- `${TEMPORAL_TASK_QUEUE}:model`
- `${TEMPORAL_TASK_QUEUE}:tool`
- `${TEMPORAL_TASK_QUEUE}:publish`

## Demo identities

The console and API use fixed bearer tokens while `DEMO_AUTH=true`.

| Token | Tenant | Roles |
| --- | --- | --- |
| `demo-author-a` | `tenant-a` | author, operator |
| `demo-operator-a` | `tenant-a` | operator |
| `demo-reviewer-a` | `tenant-a` | reviewer |
| `demo-author-b` | `tenant-b` | author, operator |
| `demo-operator-b` | `tenant-b` | operator |
| `demo-reviewer-b` | `tenant-b` | reviewer |

Send the token as `Authorization: Bearer <token>`. Identity, tenant, and roles are resolved on the server; request JSON cannot select them. Tenant-b tokens are useful for checking isolation.

These identities are not production authentication. Setting `DEMO_AUTH=false` disables the demo verifier until a real authentication verifier is installed.

## Run the reference demo

With the API running:

```bash
python3 scripts/demo_reference.py
```

The script uses only the public HTTP API. It registers four versioned agents and a workflow, launches a run, waits for the exact draft artifact approval, submits the reviewer decision, and prints the resulting run view.

Useful variations:

```bash
# Use another API address.
python3 scripts/demo_reference.py --base http://localhost:8000

# Reject the presented artifact; no publication should occur.
python3 scripts/demo_reference.py --decision reject

# Cancel an active attempt and repeat the same idempotency key.
python3 scripts/demo_reference.py --cancel --latency-s 5

# Recover a dedup destination after its acknowledgement is lost.
python3 scripts/demo_reference.py --mode dedup --lose-ack

# Stop at an ambiguous non-confirmable publication.
python3 scripts/demo_reference.py --mode non_confirmable --lose-ack
```

Run `python3 scripts/demo_reference.py --help` for all options.

## Effect recovery safety

| Mode | Recovery behavior |
| --- | --- |
| `dedup` | Retries use the same effect key; the destination returns the prior receipt instead of creating another logical row |
| `queryable` | The destination receipt is looked up before another write is considered |
| `non_confirmable` | A lost acknowledgement moves the run to `needs_reconciliation`; automatic publication retry stops |

For a non-confirmable effect, an operator must supply out-of-band destination evidence. Confirming records the original receipt and resumes only when run state permits; abandoning prevents dependents from treating the effect as confirmed. Neither action is a rollback or permission to publish again.

See the [operator runbook](docs/RUNBOOK.md) for state transitions, cancellation with in-flight publication, evidence requirements, and projection rebuilding.

## Configuration

| Variable | Default | Purpose |
| --- | --- | --- |
| `DATABASE_URL` | `sqlite:///./multi_agent.db` | SQLAlchemy database URL |
| `EXECUTION_BACKEND` | `local` | `local` or `temporal`; Compose defaults to `temporal` |
| `TEMPORAL_HOST` | `localhost:7233` | Temporal frontend address |
| `TEMPORAL_NAMESPACE` | `default` | Temporal namespace |
| `TEMPORAL_TASK_QUEUE` | `multi-agent-execution` | Base worker task queue |
| `ARTIFACT_ROOT` | `./artifacts` | Filesystem artifact storage root |
| `APPROVAL_TTL_SECONDS` | `86400` | Approval validity period |
| `TENANT_MODEL_CONCURRENCY` | `4` | Per-tenant model cap within one worker process |
| `GLOBAL_MODEL_CONCURRENCY` | `6` | Model cap within one worker process |
| `TENANT_BUDGET_USD` | `100` | Tenant launch-reservation budget |
| `DEMO_AUTH` | `true` | Enables the fixed demo identity verifier |
| `NEXT_PUBLIC_API_URL` | `http://localhost:8000` | Browser-facing API URL for the frontend |

Relative database and artifact paths are resolved from the process working directory. The Make targets run backend commands from `backend/`.

After upgrading an existing deployment, restart the API before launching runs so its idempotent initialization creates new identity/budget tables and applies actor/claim-column upgrades. The API and worker must share the same database and artifact storage.

## HTTP API

Interactive documentation is available at http://localhost:8000/docs when the API is running.

| Resource | Main routes |
| --- | --- |
| Agents | `POST /v1/agents`, `GET /v1/agents`, `GET /v1/agents/{agent_id}` |
| Agent revisions | `GET /v1/agents/{agent_id}/revisions/{revision}` |
| Workflows | `POST /v1/workflows`, `GET /v1/workflows`, `GET /v1/workflows/{workflow_id}` |
| Workflow revisions | `GET /v1/workflows/{workflow_id}/revisions/{revision}` |
| Runs | `POST /v1/runs`, `GET /v1/runs`, `GET /v1/runs/{run_id}` |
| Events | `GET /v1/runs/{run_id}/events` |
| Decisions | `POST /v1/runs/{run_id}/decisions` |
| Cancellation | `POST /v1/runs/{run_id}/cancel` |
| Reconciliation | `POST /v1/runs/{run_id}/reconcile` |
| Manual rerun | `POST /v1/runs/{run_id}/rerun` |

Example:

```bash
curl http://localhost:8000/health

curl \
  -H "Authorization: Bearer demo-author-a" \
  http://localhost:8000/v1/runs
```

Use an `Idempotency-Key` header on every POST, including definition registration, run creation, rerun, decisions, cancellation, and reconciliation. Reusing a key with a different payload returns a conflict rather than performing a second operation. Successful responses and domain errors are replayed durably. Pending gateway claims are bound to their original actor; retry an ambiguous `504 signal_observation_timeout` with the same actor, key, and payload so the stable request ID can resolve the original signal.

Workflow names and explicitly supplied workflow IDs form a tenant-scoped one-to-one identity. Name-only registration adopts the existing ID and allocates a new revision when the graph changes. Conflicting names, IDs, or ambiguous legacy mappings return `409` rather than silently creating another identity.

Run listing accepts `offset` and `limit`; event history accepts `after_seq` and `limit`. The console follows these pages, deduplicates events by sequence, and prevents stale overlapping polls from replacing newer state.

[`scripts/demo_reference.py`](scripts/demo_reference.py) is a complete client example for registration, launch, polling, approval, cancellation, and failure injection.

## Repository layout

```text
.
├── backend/
│   ├── app/                 # API, control plane, execution adapters, Temporal worker
│   ├── tests/               # Control-plane, execution, recovery, and Temporal tests
│   └── pyproject.toml       # Python package and test configuration
├── frontend/
│   ├── app/                 # Next.js pages
│   ├── components/          # Registration, run inspection, and recovery UI
│   └── lib/                 # API client and shared frontend types
├── scripts/
│   └── demo_reference.py    # Public-API reference and failure-injection client
├── docs/
│   ├── SPEC.md              # Design specification
│   └── RUNBOOK.md           # Ambiguous-write operator guide
├── docker-compose.yml       # PostgreSQL, Temporal, API, worker, and console
└── Makefile                 # Install, test, API, worker, and frontend commands
```

## Development and verification

```bash
# Backend tests
make test

# Frontend tests and coverage
npm --prefix frontend test
npm --prefix frontend run test:coverage

# Frontend static and production checks
npm --prefix frontend run typecheck
npm --prefix frontend run build
```

The backend suite contains **446 cases: 405 normal passes and 41 strict expected failures** that keep reproduced product bugs visible. The frontend suite contains **164 cases**, including one expected-failure recovery identity regression. Tests use isolated databases, temporary artifacts, deterministic activities, fake Temporal boundaries, mocked fetch, and jsdom. See [the test plan](TEST_PLAN.md) for priorities, coverage deltas, commands, and the complete bug register. Existing coverage includes graph validation, tenant isolation, custom workflow identity races, durable registration-error replay, actor-bound pending claims, concurrent launch and rerun idempotency, parallel joins, approval expiry, stale leases, exact budget accounting, worker restart recovery, effect claims, and ambiguous publication.

The real Temporal worker and API have also been exercised with `WorkflowEnvironment.start_local()` and a scratch PostgreSQL database through approval, non-confirmable reconciliation, rejection, cancellation, and six-way concurrent approval. Additional live loops cover custom-ID races, durable error replay, accepted-signal timeout and same-actor recovery, one-attempt deterministic input failure, activity retry after a committed destination write, result-aware closed-workflow recovery without duplicate executions, concurrent final confirmations, two-process Postgres migration, and browser-driven recovery. Docker Compose has been statically validated but was not launched in the development environment.

## Current boundaries

- Model, MCP/tool, and outbox activities are deterministic mocks. Replace the typed activity boundaries with real Google ADK, MCP providers, model gateways, and destination clients for production use.
- Artifacts use filesystem storage. Shared object storage is required when workers do not share a filesystem.
- Authentication is a fixed demo verifier, not JWT/OIDC or another production identity system.
- Concurrency caps are process-local; multiple worker replicas multiply them. Cross-process fair queueing remains deployment work.
- Automatic rebuilding of Temporal projections from workflow history is not implemented. The local rebuild helper reads only the local event log.
- A database constraint cannot prove that a remote side effect happened exactly once. Destination deduplication, receipt lookup, or explicit reconciliation remains necessary.
- No 500-workflow/100-failure campaign has been run, and no p95 recovery-time or fairness-target result is claimed.

## Documentation

- [Design specification](docs/SPEC.md)
- [Ambiguous-write and recovery runbook](docs/RUNBOOK.md)
- [Test plan, coverage, and known bugs](TEST_PLAN.md)
- [Reference demo client](scripts/demo_reference.py)

Private portfolio project.
