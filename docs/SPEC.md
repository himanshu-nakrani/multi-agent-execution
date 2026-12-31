# Multi-Agent Execution — In-Depth Specification

| Field | Value |
|---|---|
| Status | Draft v0.1 — design spec, no implementation claimed |
| Owner | Himanshu Nakrani (solo builder) |
| Stack | FastAPI, Next.js, Postgres + pgvector, Google ADK, MCP, Temporal |
| Sibling systems | Aegis (visual agent workbench), Sourceful (RAG), ai-sre-agent, llm-eval-platform, llm-gateway |
| Role of this repo | The durable execution substrate Aegis can adopt; not a second workbench |
| Evidence rule | All numbers below are targets or demo limits. No measured results are claimed. |

## 1. Problem and users

AI workflows outlive a web request. A research-and-publish run may fan out to
several model calls, wait hours for a human reviewer, and span worker restarts,
deploys, and provider timeouts. A request-scoped implementation fails this in
predictable ways: a restart loses completed work or repeats it, a long approval
wait pins a worker, a retried publish double-posts, and afterwards nobody can
answer the operator's questions: which step ran, with what input, producing what
output, at what cost, approved by whom, and is it safe to retry?

This project is a reusable execution service that makes those questions
answerable and retries safe: versioned workflow definitions, durable scheduling,
pause/approve without holding a worker, idempotent external effects with
explicit reconciliation when an effect cannot be proven, and a run inspector
that is a rebuildable projection of an authoritative event history.

### Users

| User | Job | What they must be able to do |
|---|---|---|
| Workflow author (engineer) | Register agents, author a DAG | Validate before start; pin immutable versions; declare tool access and limits |
| Operator | Start, watch, cancel runs | See per-node state, outputs, cost, queue delay, event lag; cancel safely |
| Reviewer | Approve/reject a specific artifact | See the exact revision; decision bound to that revision, role-checked, expiring |
| Auditor / on-call | Reconstruct a run after the fact | Who approved which artifact, whether the external action completed, what a retry would repeat |
| Aegis (future consumer) | Adopt substrate instead of growing its own | Submit definitions/runs via API; render its own UI over the same events |

### Product surface

1. **Execution service** (FastAPI control plane + Temporal workers) — the core.
2. **Workflow editor** (Next.js, minimal) — author/validate a DAG, view versions.
   Deliberately thinner than Aegis; editing UX is not the differentiator.
3. **Run inspector** — node states, attempts, inputs/outputs (by reference),
   cost ledger, approvals, effects, event timeline with trace IDs.
4. **Recovery console** — runs in `needs_reconciliation`, expired approvals,
   stale attempts, and the operator actions (confirm receipt, abandon, fork)
   with their consequences stated before confirmation.

## 2. Non-goals and scope boundary

In scope (demo boundary): DAGs of **≤20 nodes**, **one approval type**
(approve/reject one artifact revision), **two tenants**, **one region**,
mock/idempotent destinations plus one deliberately non-confirmable destination.

Explicitly deferred / non-goals:

- Dynamic agent creation at runtime; agents are registered and versioned ahead.
- Arbitrary loops / cyclic graphs; bounded retry is the only repetition.
- Live migration of a running workflow to a new definition version.
- Multi-region execution, cross-region failover, exactly-once delivery claims.
- A general-purpose agent framework: ADK owns agent reasoning; this service
  owns scheduling, durability, approvals, effects, and audit.
- Prompt/model quality evaluation (llm-eval-platform) and retrieval quality
  (Sourceful); this service records their outputs, it does not judge them.
- Real third-party publishing in the demo; the publisher writes a mock outbox
  whose dedup behaviour is configurable (see §3, §8.3).

## 3. Scenarios

### 3.1 Reference workflow (the demo spine)

```text
research ──┐
           ├──> draft (writer) ──> review (human) ──> publish (mock outbox)
metrics  ──┘
```

- `research` and `metrics` run concurrently; `draft` joins both.
- `review` pauses the run and releases the worker until a reviewer decides.
- `publish` writes the approved artifact to a mock outbox with a stable
  effect key (§8.3).
- **Kill shot:** terminate the publisher worker after the outbox accepts the
  write but before the worker records success. On recovery the system must
  either find the prior receipt via the effect key and complete without a
  second write, or — with a destination that cannot dedup or be queried —
  pause in `needs_reconciliation` and ask an operator. It must never silently
  re-publish.

### 3.2 Supporting scenarios

| # | Scenario | Expected behaviour |
|---|---|---|
| S1 | Author submits a cyclic or schema-incompatible graph | Rejected pre-start with node-level errors; no run created |
| S2 | Worker restarts mid long-running model call | Run resumes; completed nodes not repeated; new attempt identifiable |
| S3 | Reviewer approves yesterday's artifact revision | Rejected (409); current revision unchanged, still waiting |
| S4 | Approval wait exceeds 24h | Run expires to a documented terminal state; no publish |
| S5 | One tenant floods submissions | Other tenant's ready task still starts within target (§11) |
| S6 | Operator cancels during parallel work | No new dispatch; in-flight signalled; completed effects listed for compensation |
| S7 | Duplicate `POST /v1/runs` (same Idempotency-Key) | Same run returned; different payload with same key → 409 |
| S8 | Content-changing manual rerun of a finished run | New run linked to original; fresh approval required |

## 4. Functional requirements and acceptance criteria

### WF-01 — Validate and version definitions
Reject, before any run starts: cycles, missing/unknown nodes, incompatible
input/output schemas on an edge, excessive fan-out (>20 nodes or >8 parallel
branches), and undeclared tool access (a node naming an MCP tool not in its
agent's allowlist). A registered definition is immutable; edits create a new
revision. At launch, agent/tool/model-policy revisions are resolved and pinned
to the run.
*Accept:* each invalid class has a fixture returning 422 with `{node, field,
reason}`; mutating a registered revision is impossible via API; a run started
before a new revision registers still executes the old revision.

### WF-02 — Schedule the DAG
Independent nodes run concurrently within tenant limits (§8.1). A join waits
for all required inputs; an optional input that fails or is skipped is marked
explicitly (`missing_optional`) in the join's input manifest — never silently
absent or null-filled without a marker.
*Accept:* with 2s mock activities, `research`+`metrics` overlap in the
timeline; `draft` starts only after both complete; optional-input fixture
shows the marker in inspector and event payload.

### WF-03 — Recover from worker loss
Restarting a worker mid long call resumes the run from recorded results.
Completed activity outputs are restored on replay, not recomputed. The resumed
work is a new, identifiable attempt (`attempt.ordinal` increments, new lease).
*Accept:* kill-worker fixture completes the run; attempt history shows the
interrupted and resumed attempts; upstream node attempt count stays 1.

### WF-04 — Pause, approve, expire
Approval waits release the worker (no thread/connection held). A decision is
accepted only from an authorized role, before expiry (24h), and bound to the
exact artifact revision presented. Expired, unauthorized, or
earlier-artifact approvals are rejected and recorded as rejected decisions.
*Accept:* worker pool drains to zero active tasks while waiting; stale-revision
decision → 409; wrong-role → 403; post-expiry decision → 409 and run is in
its expired terminal state.

### WF-05 — Reconcile external effects
A duplicate logical publication returns the prior receipt instead of writing
again, when the destination supports the effect key. When the response is
uncertain and the destination can neither dedup nor be queried by reference,
the run pauses in `needs_reconciliation`; no automatic retry of that effect.
*Accept:* lost-ack fixture against dedup outbox → exactly one outbox row,
receipt recovered; same fixture against non-confirmable outbox → run pauses,
zero automatic second writes, operator resolution recorded.

### WF-06 — Inspect and audit
`GET /v1/runs/{id}` returns node states, attempts, cost so far, and projection
event lag. Every state change is an event with stable ID, schema version,
per-run sequence, and trace ID. The dashboard projection is rebuildable from
engine history alone.
*Accept:* drop-and-rebuild projection test reproduces identical run views;
event lag is reported, not hidden, when projection falls behind.

### WF-07 — Cancel and compensate
Cancellation is idempotent, prevents new dispatch, signals in-flight workers,
and records which side effects already completed. Compensation is explicit
(operator- or definition-declared actions), never assumed rollback.
*Accept:* double-cancel returns the same terminal state; cancelled run lists
completed effects; no node starts after cancel is recorded.

### WF-08 — Bound cost and fairness
Reserve estimated run cost before dispatch; reject a task whose estimate
exceeds remaining time/cost budget. Per-tenant concurrency caps (§8.1) keep
one tenant from starving the other.
*Accept:* over-budget fixture fails fast with 422/`budget_exceeded` before any
model call; flood fixture meets the fairness target in §11 or reports the miss.

## 5. Architecture

### 5.1 Components

| Component | Responsibility | Notes |
|---|---|---|
| FastAPI control service | Tenant policy, definition/agent registration, run launch, decisions, cancel, inspection queries | Stateless; server-resolves tenant + roles from auth, never trusts client-supplied tenant |
| Temporal server | Durable workflow history, timers, retries, signals (approval/cancel) | Single region; history is authoritative |
| Workflow code | Sequencing only: DAG walk, joins, approval wait, expiry timer, budget checks | Deterministic; no I/O, no model calls, no clocks except engine timers |
| Activities (workers) | ADK agent runs, MCP tool calls, retrieval, external writes | All non-determinism lives here; outputs recorded in history |
| Postgres (+pgvector) | Immutable definitions, agent registry, run-view projection, attempts, effects, approvals, cost ledger | pgvector only if a node needs embeddings (e.g. Sourceful lookup); not core path |
| Object storage (tenant-scoped) | Large node outputs/artifacts, written once | History and DB hold references + hashes, not blobs |
| Next.js UI | Editor, run inspector, recovery console | Reads projection; writes only via control API |
| Mock outbox | Publisher destination with switchable dedup/lookup behaviour | The WF-05 test double; later a real destination behind same interface |

Queues are split by resource type (`model`, `tool`, `publish`) so a slow tool
cannot block model tasks. Demo limits: **4 active model tasks per tenant, 6
overall; 2 retries with bounded exponential backoff** per activity unless the
node declares stricter limits.

### 5.2 Data flow

```mermaid
flowchart LR
  UI[Next.js editor / inspector] --> API[FastAPI control service]
  API -->|register / validate| PG[(Postgres: definitions, projection)]
  API -->|start / signal / cancel| T[Temporal]
  T --> WF[Workflow code: DAG, timers, approval wait]
  WF -->|activities| W[Workers: ADK agents + MCP tools]
  W --> LLM[Model provider via llm-gateway]
  W --> MCP[MCP tool servers]
  W --> OBJ[(Object storage: artifacts)]
  W --> OUT[Mock outbox / destination]
  T -->|history events| PROJ[Projection worker]
  PROJ --> PG
  API -->|read run view + lag| PG
```

Launch path: API validates + pins revisions → reserves budget → starts
workflow with the pinned manifest → workflow schedules ready nodes as
activities on resource queues → activity outputs recorded in history, large
payloads by reference → projection worker folds history into `run_view` →
inspector reads projection and shows lag. Approval and cancel arrive as
signals via the API after role/revision checks (§8.5); the workflow, not the
API, owns the resulting state transition.

### 5.3 Engine decision: Temporal vs alternatives

| Option | Strengths | Costs / gaps for this project |
|---|---|---|
| **Temporal (chosen)** | Mature replay, timers, signals, retries, visibility; sequencing in code; activity model maps cleanly to ADK/MCP calls | Operational weight; workflow determinism discipline; history size limits force reference-passing |
| Hand-rolled Postgres journal | Full control; no new infra; Aegis already has DB checkpoints + worker mode to build on | Rebuilding timers, leases, replay, exactly the failure modes this project exists to study; high risk of subtle double-dispatch |
| DBOS / Restate | Durable execution with less operational surface; Postgres-backed (DBOS) | Smaller ecosystem; fewer worked examples for approval signals + fairness; still a new mental model |
| LangGraph checkpointing | Natural if agents were LangGraph graphs; checkpoint/resume built in | Checkpointing ≠ durable execution: no first-class timers, signals, activity retry semantics, or effect reconciliation; agents here are ADK, not LangGraph |

**Decision:** Temporal for the substrate; Aegis keeps its DB-backed approval
gates/checkpoints until this service proves WF-03/WF-05, then adopts it behind
the API (Aegis roadmap items — exact-action approvals, shadow mode, budgets,
idempotency/compensation, replay/fork — map onto §8.3–8.5 and WF-07).
**Reversal condition:** if operating Temporal (even single-node) consumes more
build time than the workflow/activity code across two consecutive milestones,
or Aegis adoption is dropped, re-evaluate DBOS (Postgres-native, closer to
Aegis's existing checkpoints) before hand-rolling anything. Hand-rolled journal
is the fallback only if both are rejected for operational reasons, with the
failure campaign (§11) as the gate it must pass.

Key semantic honesty: recorded activity outputs restore on replay, but a
*retried* activity can repeat its external call. Destination behaviour
(dedup/lookup/neither) is therefore part of the design, not an afterthought —
that is the whole of WF-05.

## 6. Data model

Postgres; engine history remains authoritative for execution state. All tables
carry `tenant_id`; every query is tenant-scoped server-side.

| Table | Key columns | Uniqueness / constraints |
|---|---|---|
| `agent_definition` | `id, revision, tenant_id, input_schema, output_schema, tool_allowlist, resource_limits` | PK `(id, revision)`; immutable once referenced |
| `workflow_identity` | `tenant_id, id, name` | PK `(tenant_id, id)`; unique `(tenant_id, name)`; one name per ID |
| `workflow_definition` | `id, revision, tenant_id, graph_ref, graph_hash, created_by` | PK `(id, revision)`; `graph_ref` → object storage |
| `run_view` (projection) | `run_id, engine_id, tenant_id, definition_id, definition_revision, status, last_event_seq, cost_reserved, cost_spent, started_at, finished_at` | PK `run_id`; unique `engine_id`; rebuildable |
| `node_attempt` | `run_id, node_id, ordinal, lease_id, status, input_ref, output_ref, output_hash, started_at, finished_at, error_class` | PK `(run_id, node_id, ordinal)` |
| `effect` | `tenant_id, effect_key, run_id, node_id, status, receipt_ref, destination` | **Unique `(tenant_id, effect_key)`**; status ∈ `intended, confirmed, uncertain, reconciled, abandoned` |
| `approval` | `run_id, artifact_revision, actor, role, decision, decided_at, expires_at` | Unique `(run_id, artifact_revision, actor)` for accepted decisions; rejected attempts appended |
| `cost_ledger` | `run_id, node_id, attempt_ordinal, reserved_usd, actual_usd, model, tokens_in, tokens_out` | Append-only |
| `event_log` (projection) | `event_id, run_id, seq, schema_version, type, trace_id, payload_ref` | Unique `(run_id, seq)`; no secrets in payloads |

Critical caveat, stated in code and UI: uniqueness on `effect_key` in our DB
**cannot by itself guarantee one remote effect** — only destination-side
dedup on the same key (or a queryable reference) can. The local row records
intent and receipt; it does not create atomicity across the network.

## 7. API contracts

Shared conventions: server-resolved tenant/roles; `Idempotency-Key` on all
POSTs (same key + same payload → original response; same key + different
payload → 409); long operations return **202** with a job/run resource in
`queued | running | waiting | succeeded | failed | cancelled` plus domain
states (`waiting_for_approval`, `needs_reconciliation`, `expired`);
errors `400/401/403/404/409/422/429/503` with `{code, message, details}`;
events carry stable ID, schema version, per-run sequence, trace ID; no
secrets in events or logs.

### `POST /v1/workflows` — register immutable revision
```json
{
  "name": "research-publish",
  "nodes": [
    {"id": "research", "agent": "researcher@3", "tools": ["mcp:search"]},
    {"id": "metrics",  "agent": "metrics@1",    "tools": ["mcp:sql.readonly"]},
    {"id": "draft",    "agent": "writer@2",     "depends_on": ["research", "metrics"]},
    {"id": "review",   "type": "approval",      "depends_on": ["draft"]},
    {"id": "publish",  "agent": "publisher@1",  "depends_on": ["review"],
     "effect": {"destination": "mock-outbox", "operation": "publish"}}
  ],
  "limits": {"max_cost_usd": 2.50, "max_wall_clock_s": 90000}
}
```
→ `201 {id, revision, graph_hash}` or `422` with per-node validation errors.

### `POST /v1/runs` — start run (202)
```json
{"workflow_id": "wf_123", "revision": 4,
 "inputs": {"topic": "durable execution"},
 "idempotency_key": "client-supplied-or-header"}
```
→ `202 {run_id, status: "queued", pinned: {agents: {...}, policies: {...}}}`.
Budget reservation failure → `422 budget_exceeded` before dispatch.

### `GET /v1/runs/{id}` — inspector view
```json
{"run_id": "run_456", "status": "waiting_for_approval",
 "artifact_revision": "art_9f2", "completed_nodes": ["research", "metrics", "draft"],
 "nodes": [{"id": "draft", "state": "succeeded", "attempts": 1, "output_ref": "s3://…"}],
 "cost": {"reserved_usd": 2.50, "spent_usd": 0.83},
 "projection": {"last_event_seq": 41, "lag_ms": 120}}
```

### `POST /v1/runs/{id}/decisions` — approve/reject
```json
{"artifact_revision": "art_9f2", "decision": "approve"}
```
Role checked server-side. Stale revision or expired wait → `409`;
unauthorized role → `403`; decision recorded with actor + timestamp (§8.5).

### `POST /v1/runs/{id}/cancel` — idempotent
→ `202` first time, `200` with same terminal state on repeats. Response lists
completed effects requiring explicit compensation, if any.

## 8. Key algorithms

### 8.1 Scheduling and fairness
Workflow code computes the ready set (dependencies satisfied) and schedules
activities onto resource queues; Temporal task queues plus worker concurrency
caps enforce 4 model tasks/tenant, 6 overall. Tenant fairness is by cap, not
priority: a flooding tenant saturates only its own cap, leaving headroom so
the second tenant's ready task starts within the §11 target. Join semantics
per WF-02; optional-input markers are part of the join manifest.

### 8.2 Cost reservation
At launch, reserve `max_cost_usd` against the tenant budget; each node
dispatch checks its estimate (agent-declared token ceiling × model price)
against remaining reserved budget and remaining wall clock; exceeding either
fails the node fast (`budget_exceeded`) rather than mid-call. Actuals settle
into `cost_ledger` per attempt; unspent reservation releases at terminal
state. Estimates are ceilings, not predictions — the ledger records both.

### 8.3 Effect-key derivation and reconciliation
`effect_key = hash(tenant_id, run_id, node_id, logical_operation)` — stable
across attempts and retries, distinct across runs. Before the external call,
write `effect(status=intended)`; call destination with the key; on response,
store receipt (`confirmed`). On uncertain outcome (timeout, lost ack, worker
killed post-accept): if destination dedups on key, retry returns prior
receipt; else if queryable by reference, look up; else mark `uncertain`,
pause run in `needs_reconciliation`, and surface in recovery console. Operator
resolution (`confirmed` with evidence / `abandoned` with reason) is recorded
and resumes or terminates the run. **No automatic retry of an unprovable
effect, ever.**

### 8.4 Stale-attempt rejection
Each attempt carries a lease/attempt version. Completion is accepted only if
it matches the current lease for `(run_id, node_id)`; a late completion from a
superseded attempt (e.g. presumed-dead worker returning) is rejected and
logged, its output discarded, and — if it performed an effect — routed
through §8.3 by effect key rather than trusted.

### 8.5 Approval binding
Approval wait is a workflow timer (24h) + signal. The decision payload must
name `artifact_revision` (content hash of the exact output); API checks role,
expiry, and revision against the run's current waiting state before signalling;
workflow re-checks revision on receipt. Record actor, decision, exact output
revision, timestamp. A content-changing manual rerun creates a **new run**
linked via `parent_run_id` and needs fresh approval; replay of history is not
a fresh run and never re-asks or re-publishes.

### 8.6 ADK agents and MCP tools inside activities
An agent node activity constructs the ADK agent from its pinned definition,
runs it with the node's input manifest, and returns schema-validated output.
MCP tool calls happen inside the activity through a client that enforces the
agent's allowlist server-side (the model asking for a tool is not
authorization). Tool results that are large go to object storage by reference.
Model access goes through llm-gateway so cost/rate policy is shared with
sibling projects; retrieval nodes may call Sourceful as an MCP tool.

## 9. Failure modes and recovery matrix

| Failure | Detection | Recovery | Guarantee |
|---|---|---|---|
| Worker killed mid model call | Activity heartbeat/timeout | Retry as new attempt; upstream outputs from history | No upstream recomputation |
| Worker killed after outbox accept, before record | Uncertain effect on retry | Dedup key returns prior receipt | Exactly one outbox row (dedup destination) |
| Lost ack, non-confirmable destination | Timeout, no lookup | Pause `needs_reconciliation`; operator decides | Zero automatic duplicate writes |
| Duplicate activity delivery | Same attempt/lease delivered twice | Lease check (§8.4); effect key dedup | One accepted completion |
| Slow/hung tool | Activity timeout, heartbeat | Bounded retries (2, exp. backoff), then node failure per join rules | Run reaches documented state |
| Approval never arrives | 24h timer | Expire run; no publish | No worker held while waiting |
| Stale/wrong-role approval | API + workflow re-check | Reject 409/403; record attempt | Only exact-revision, authorized approval counts |
| Projection falls behind / corrupted | `lag_ms`, seq gaps | Rebuild from engine history | Inspector never silently stale |
| Tenant flood | Queue depth per tenant | Per-tenant caps (§8.1) | Other tenant meets start target |
| Budget exhausted mid-run | Reservation check at dispatch | Fail fast, terminal state with ledger | No spend beyond reservation |
| Cancel during publish | Signal + effect state | If effect confirmed, list for compensation; if uncertain, reconcile first | No assumed rollback |

## 10. Security and privacy

- **Tenant isolation:** tenant resolved from auth token server-side; every
  table, object-storage prefix, queue cap, and effect key is tenant-scoped;
  cross-tenant IDs return 404, not 403 (no existence oracle).
- **Tool allowlists:** declared per agent revision, validated at registration
  (WF-01), enforced in the MCP client at call time; undeclared tool = hard
  failure, recorded as a security-relevant event.
- **Approval authorization:** reviewer role per tenant; decision bound to
  artifact revision + actor + timestamp; self-approval policy is an open
  question (§15), default deny for the run's starter in the demo.
- **Secrets:** never in events, workflow history payloads, or logs; workers
  fetch credentials at activity start; history holds references/hashes.
- **Data minimisation:** large/sensitive outputs in tenant-scoped object
  storage with short-lived signed URLs from the inspector; retention policy
  per tenant is deferred but the reference indirection makes it implementable.
- **Audit:** append-only approvals, cost ledger, and event log; rejected
  decisions and stale completions are recorded, not dropped.

## 11. Evaluation plan

No results exist yet; this is the design the build must satisfy.

### Baselines and fixtures
Deterministic mock agents/tools (fixed outputs, fixed 2s latency variant) run
the reference workflow under (a) a sequential in-process baseline and (b) the
durable service, on identical fixtures. Compare: end-to-end latency excluding
review wait, queue delay, model attempts per run, duplicate writes, and
repeated work after crash (upstream attempt counts).

### Failure campaign
**500 workflows, 100 controlled failures** injected across: worker shutdowns
(mid-call and post-effect), duplicate deliveries, slow tools, approval expiry,
lost acks — split across dedup and non-confirmable destinations. Oracle: final
outbox contents vs approved artifact revisions.

### Gates (targets, to be measured)
- **Zero** duplicate publications and **zero** unapproved publications across
  the campaign; every case ends in a documented terminal or
  `needs_reconciliation` state — no silent hangs.
- Fixed 2s mock activities, 10 concurrent runs: **p95 recovery <60s** after
  healthy replacement workers are up, for retryable failures.
- Fairness: flood one tenant; second tenant's ready task starts **<10s**.
- Human wait measured and reported separately, never inside latency numbers.

### Statistics and honesty
Report per-failure-class counts (injected / recovered / reconciled / failed),
not just aggregates; latency as p50/p95 with n stated; any gate miss reported
as a miss with the failing fixture preserved. Deterministic fixtures mean
results characterise the execution semantics, not model quality — say so
wherever numbers are shown.

## 12. Build milestones (solo, part-time)

Assumes ~6–8 focused hours/week alongside a full-time role; each week ends
with something demonstrable, not just code.

| Week | Milestone | Exit evidence |
|---|---|---|
| 1 | Graph validation + typed workers: definition/agent registry, WF-01 fixtures, ADK activity wrapper with MCP allowlist | Invalid-graph fixtures rejected; one-node run completes |
| 2 | Temporal workflow: DAG scheduling, joins, resource queues, run inspector (projection + lag) | Reference workflow runs end-to-end without approval |
| 3 | Approval pause/expire + cancellation (WF-04, WF-07); decisions API | Worker pool idle during wait; stale approval 409 |
| 4 | Effects: effect keys, mock outbox (dedup + non-confirmable modes), recovery console | Lost-receipt demo passes both destination modes |
| 5 | Cost reservation, per-tenant caps, fairness fixture (WF-08) | Flood test vs <10s target, result recorded either way |
| 6 | Failure campaign harness: fault injection, 500/100 run, oracle checks | Campaign report with per-class counts |
| 7 | Event replay/projection rebuild, ambiguous-write runbook, hardening | Drop-and-rebuild test; runbook exercised once |
| 8 | Portfolio packaging: demo script, architecture write-up, Aegis adoption note | Recorded demo + README linking spec, campaign, runbook |

## 13. Portfolio evidence

The story is the lost receipt, told in two acts: (1) kill the publisher after
the dedup outbox accepts — recovery returns the prior receipt, one row, run
completes; (2) same kill against a non-confirmable destination — the system
refuses to guess, pauses, and asks. Explain why only the first recovery can
automate: atomicity lives at the destination, not in our database. Supporting
evidence: failure-campaign report (per-class counts, gates met/missed),
inspector timeline of a crashed-and-recovered run, cost ledger for a run,
and the Temporal-vs-alternatives decision (§5.3) including what Aegis already
had and what adoption would replace. This targets AI-focused SDE2 evaluation:
distributed-systems judgement (idempotency, reconciliation, fairness) applied
to agent infrastructure, with measured claims only where the campaign ran.

## 14. Risks
| Risk | Impact | Mitigation |
|---|---|---|
| Temporal operational weight eats build time | Milestones slip | Single-node dev setup; reversal condition in §5.3 |
| Workflow determinism bugs (I/O in workflow code) | Replay divergence | Lint/review rule: workflow code touches no I/O; replay test in CI |
| History bloat from large outputs | Slow replay, size limits | References + hashes only; artifacts in object storage |
| Mock outbox too easy vs real destinations | False confidence | Non-confirmable mode mandatory in campaign; interface mirrors real dedup/lookup split |
| Scope creep toward Aegis features | Substrate never finishes | Editor stays minimal; Aegis is a consumer, not a merge target |
| Approval UX treated as trivial | WF-04 holes (stale revision) | Revision binding tested as security case, not UI case |
| Cost estimates wildly off | Budget gate useless or blocking | Ceiling-based reservation; ledger compares estimate vs actual from week 5 |

## 15. Open questions
1. Self-approval: may a run's starter approve its artifact if they hold the
   reviewer role? (Demo default: no. Real policy TBD.)
2. Compensation declaration: per-node compensating action in the definition,
   or operator-only manual compensation in v1?
3. Replay/fork (Aegis roadmap): fork from a node with edited input — new run
   semantics (§8.5) or engine-level fork? Needs a spike after week 6.
4. Shadow mode (Aegis roadmap): run new definition revision alongside live
   without effects — effect suppression flag at activity layer, or separate
   destination namespace?
5. Agent definition ownership: register ADK agents by code reference +
   schema, or declarative config the service instantiates?
6. Retention: how long are histories, artifacts, and ledgers kept per tenant,
   and what does deletion do to auditability?
7. When Aegis adopts this: does its DB approval gate migrate to signals here,
   or stay as a second check? (Avoid two sources of truth.)
