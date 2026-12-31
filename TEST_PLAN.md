# Comprehensive Test Plan

## 1. Scope and constraints

This plan covers the FastAPI control plane, local and Temporal execution adapters, persistence and artifact boundaries, the Next.js console, and the public demo client. The existing 176 backend tests are retained unchanged. New work targets uncovered P0/P1 behavior rather than duplicating the existing state-machine and race suites.

Constraints for the generated suite:

- No production-code changes. A product defect is documented here and represented by a focused strict `xfail` test when a stable behavioral oracle exists.
- No real external services or production data. Tests use temporary SQLite databases, temporary artifact directories, fake Temporal clients/workflow primitives, mocked `fetch`, and jsdom.
- Existing pytest conventions are retained: `backend/tests/test_*.py`, explicit arrange/act/assert phases, `tmp_path`, `monkeypatch`, `TestClient`, direct workflow instances, and deterministic fake activities.
- New tests use events, barriers, deferred promises, fake timers, and bounded waits rather than time-based sleeps.
- No snapshot tests. Assertions target public behavior, durable effects, and error contracts.
- P2 items are follow-ups when covering them would require shallow tests, new infrastructure, or live services.

## 2. Phase 1 — repository map

### 2.1 Languages, frameworks, and entry points

| Surface | Stack and entry points | Module boundary |
| --- | --- | --- |
| HTTP API | Python 3.12, FastAPI, Uvicorn; `app.main:app`, `create_app()` in `backend/app/main.py:36-101` | `routes.py` → `control.py` → `contracts.py` → execution adapter |
| Persistence | SQLAlchemy 2, SQLite default, PostgreSQL deployment; `backend/app/db.py`, `models.py` | Tenant-scoped definitions, runs, attempts, effects, approvals, ledger, events, outbox, idempotency |
| Local execution | `LocalEngine` in `backend/app/execution.py`; explicit development/test adapter | Dispatcher/reaper threads, model/publish executors, DB checkpoints, filesystem artifacts, mock outbox |
| Temporal execution | `ExecutionWorkflow` and `TemporalGateway` in `backend/app/temporal.py`; `python -m app.worker` | Durable workflow/signals/timers; synchronous activities in `worker.py`; four task queues |
| Console | Next.js 15 App Router, React 19, strict TypeScript; `frontend/app`, `frontend/components`, `frontend/lib` | Browser token state, API client, run discovery, inspector, recovery console |
| Demo CLI | `scripts/demo_reference.py` | Standard-library HTTP client for registration, launch, polling, approval, cancellation, and fault injection |
| Containers | `backend/Dockerfile`, `frontend/Dockerfile`, `docker-compose.yml` | PostgreSQL, Temporal, API, worker, console; named DB/artifact volumes |

### 2.2 Public HTTP and CLI surfaces

- Sixteen `/v1` routes cover agent/workflow registration and revision reads, run creation/list/inspection, events, decisions, cancellation, reconciliation, and rerun (`backend/app/routes.py:66-211`).
- `GET /health` is public; all `/v1` routes require a demo identity (`backend/app/main.py:77-79`, `backend/app/security.py:36-48`).
- POST routes accept `Idempotency-Key`; selected bodies also accept `idempotency_key` and require header/body agreement.
- Run list supports `status`, `offset`, and `limit=1..1000`; events support `after_seq` and `limit=1..1000` (`backend/app/routes.py:142-168`).
- Demo CLI options are `--base`, `--mode`, `--lose-ack`, `--decision`, `--cancel`, and `--latency-s` (`scripts/demo_reference.py:53-60`). It is a manual driver, not a semantic test oracle.

### 2.3 Background work and external integrations

- Local dispatcher and optional reaper threads; separate model and publication executors (`backend/app/execution.py:82-165`).
- Temporal base/model/tool/publish pollers with sized activity executors (`backend/app/worker.py:1613-1709`).
- SQL database, filesystem artifact storage, Temporal gRPC, browser `fetch`/localStorage, and environment configuration.
- Model, tool, and destination providers are deterministic mocks (`activities.py`, `effects.py`); no real third-party model or destination API is called.
- Settings are read at import time from `DATABASE_URL`, `EXECUTION_BACKEND`, Temporal settings, `ARTIFACT_ROOT`, approval TTL, concurrency caps, tenant budget, and `DEMO_AUTH` (`backend/app/config.py:16-30`).

### 2.4 Existing tests, CI, and conventions

- `make test` runs `cd backend && ../.venv/bin/python -m pytest`; pytest uses `testpaths=["tests"]`, asyncio auto mode, and `-q` (`Makefile:10-11`, `backend/pyproject.toml:31-35`).
- Existing suites cover control-plane authorization/idempotency, definition identity races, local DAG execution, approvals, budgets, stale leases, effect atomicity, restart recovery, event allocation, direct Temporal activities, workflow helpers, fake gateway behavior, and worker executor lifecycle.
- Fixtures commonly use file-backed SQLite under `tmp_path`, in-memory SQLite with `StaticPool`, temporary artifact roots, fake gateways, direct `TemporalActivities`, and monkeypatched workflow clock/wait primitives.
- There is no shared `conftest.py`; helpers are explicit per module, with a few cross-test imports.
- Frontend scripts provide only dev/build/start/typecheck. There are no frontend tests, test runner, lint script, coverage tool, or browser-test dependency.
- No checked-in CI workflow, coverage configuration, random-order plugin, or property-based testing plugin was found.

## 3. Critical paths and current risk

1. **Tenant and role enforcement:** server-derived identity, cross-tenant 404 behavior, reviewer/operator/author boundaries, self-approval denial, and artifact prefix confinement.
2. **Idempotency and concurrency:** durable response/error replay, actor-bound pending claims, stable gateway request IDs, custom workflow identity races, event sequence allocation, and launch budget exclusion.
3. **Money and data integrity:** estimated versus actual cost, append-only reservation/settlement rows, exact-budget boundaries, finite/non-negative values, and no duplicate settlement.
4. **Execution state machines:** DAG joins, optional dependencies, attempt lease fencing, approval expiry/revision checks, cancellation, reconciliation, and projection rebuilding.
5. **Ambiguous external effects:** single-flight claims, dedup/queryable recovery, non-confirmable stop behavior, multiple simultaneous uncertain effects, and no silent hangs.
6. **Operator safety:** exact effect/artifact identity, stable retry keys, stale-response suppression, cancellation consequences, evidence/reason acknowledgement, and identity changes.
7. **Recently changed code:** distributed recovery fixes in `35d66b4` and the eight UI commits through `8a6d540` need contract and component regressions, especially pagination, stale snapshots, and mutation identity.

## 4. Phase 2 — module test matrix

Priority meanings: **P0** = isolation, duplicate side effects, money, stranding, or operator safety; **P1** = important contracts and robust boundaries; **P2** = nice-to-have/follow-up.

| Module/surface | What to test | Type | Priority | Risk covered | Planned new files |
| --- | --- | --- | --- | --- | --- |
| `contracts.py` | Canonical JSON ordering/unicode, hash sensitivity, agent-ref parsing, stable and distinct effect keys | Unit, parametrized boundary | P1 | Wrong replay identity, cross-tenant/effect collisions | `test_contracts.py` |
| `artifacts.py` | Round-trip, canonical bytes/hash/size, unicode, tenant separation, invalid kinds/refs, dot segments, symlinks, corrupt/missing files, concurrent writers, replace failure cleanup | Unit + filesystem integration | P0/P1 | Path traversal, cross-tenant reads, false success from unreadable artifacts | `test_artifacts.py` |
| `activities.py` | Tool policy, input/output schemas, deterministic examples, deep copies, cancellation, injected failure, metadata, negative/non-finite cost | Unit with temporary filesystem | P0/P1 | Policy bypass, invalid output checkpoint, corrupt cost accounting | `test_activities.py` |
| `security.py` | Every demo identity, missing/unknown/malformed auth, disabled auth, role allow/deny | Unit + HTTP contract | P0 | Authentication bypass and permission escalation | `test_security.py` |
| `main.py`, `routes.py`, `schemas.py` | Health, lifespan recover/close, backend selection, CORS, malformed JSON, unknown/null/wrong-type fields, query bounds, structured error envelopes | Subprocess smoke + HTTP contract | P0/P1 | Untested composition root and inconsistent public errors | `test_main.py`, `test_api_boundaries.py` |
| `control.py` | Cross-tenant mutation matrix, active/terminal parent rules, key scope across operations/tenants, blank identifiers, exact budget and tenant independence | HTTP integration with fake gateway and isolated SQLite | P0/P1 | Existence oracle, state-machine bypass, duplicate runs/reservations | `test_api_boundaries.py` |
| `projection.py` | Compensation matrix, latest-attempt state, tenant-scoped views, naive/aware timestamps, lag gaps, terminal rebuild, deferred cancellation flag | Unit + SQLite integration | P1 | Stale/misleading inspector and lost cancellation audit | `test_projection.py` |
| `effects.py` / `MockOutbox` | Tenant-scoped lookup, invalid mode/reference, dedup/queryable/non-confirmable distinctions, post-commit faults | Unit + SQLite integration | P1 | Cross-tenant receipt disclosure and incorrect retry assumptions | `test_outbox.py` |
| `temporal.py` workflow | Simultaneous uncertain effects, both resolution orders, no recomputation, persistent pending plus cancellation, signal conflict/observation behavior | Deterministic async workflow tests with fake activities/clock | P0 | Lost reconciliation, duplicate model/publication calls, silent hangs | `test_temporal_workflow_contract.py` |
| `temporal.py` gateway / `worker.py` | Initial-start ambiguity, queue/retry/timeout arguments, tenant-scoped activity lookup, limiter permit release | Contract tests with fake client/activities | P1 | Duplicate workflow execution, unclassified timeout, cross-tenant writes | `test_temporal_gateway_contract.py` |
| Frontend `lib/json.ts`, `lib/format.ts` | Empty/null/scalars/arrays/malformed JSON, nested unicode, invalid/missing timestamps, status formatting | Unit | P1 | Invalid form payloads and misleading inspector output | `frontend/lib/*.test.ts` |
| Frontend `lib/api.ts` | Token/header behavior, structured/network/abort/invalid-response errors, URL encoding, collection envelopes, mutation keys, multi-page event cursor/dedup/non-advancement | Unit with mocked `fetch` and storage | P0/P1 | Duplicate mutations, cross-tenant data, infinite pagination | `frontend/lib/api.test.ts` |
| Frontend identity/forms | Token restore/save/clear, JSON validation, launch revision bounds, stable/changed idempotency keys, late-response suppression | Component integration with jsdom and mocked API | P0/P1 | Cross-tenant receipt leaks and duplicate launch/registration | `frontend/components/*.test.tsx` |
| `RunList.tsx` | Filtering, attention counts, empty states, page dedup, paused polling, refresh-latest, token changes | Component integration with deferred API promises/fake timers | P1 | Stale lists, hidden runs, unexpected duplicate requests | `frontend/components/RunList.test.tsx` |
| `RunInspector.tsx` | Independent run/event failures, event merge/filter, exact decision input, cancellation dialog/focus/pending behavior, compensation, terminal controls | Component integration | P0/P1 | Accidental duplicate decisions/cancellation and misleading history | `frontend/components/RunInspector.test.tsx` |
| `RecoveryConsole.tsx` | Exact effect details, evidence/reason/acknowledgement, stable retry key, stale disablement, successful refresh recovery, abandonment | Component integration | P0 | Reconciling the wrong/stale external effect | `frontend/components/RecoveryConsole.test.tsx` |
| Shared UI | Error envelope presentation, compensation fields, JSON labels, active navigation | Component contract | P2 | Accessible but lower-risk presentation regressions | Follow-up unless needed by P0/P1 fixtures |
| Demo CLI | HTTP status handling and semantic final-state/publication assertions | Contract/e2e with local fake HTTP server | P2 | Manual driver currently accepts multiple terminal states without asserting the expected one | Follow-up |
| Real PostgreSQL/Temporal/Compose | Multi-process locks, real retries/timers/history replay, container health | Opt-in integration/e2e | P2 in this pass | Dialect/runtime behavior not represented by fakes | Follow-up with explicit service fixtures |

## 5. Cross-cutting edge-case matrix

| Edge class | Required examples |
| --- | --- |
| Empty/null/boundary | Missing token/body/fields, `{}`, `[]`, `null`, empty/whitespace IDs and evidence, revision 0/negative, page limit 0/1/1000/1001, offset/after-seq negative, exact budget equality |
| Invalid types | Scalar instead of object, array instead of object, string instead of integer/list, unknown fields, malformed JSON, invalid enum/mode/reference |
| Large inputs | Multi-page 25/500-item boundaries, 128/129-character keys and IDs, 20/21 graph nodes where not already covered, nested payloads; no memory-exhaustion input |
| Unicode/time | Nested unicode JSON and artifact values, unicode identifiers where accepted, naive versus aware datetimes, exact approval deadline, ISO `Z` timestamps, locale-independent timestamp assertions |
| Retries/timeouts | Definitive versus ambiguous gateway failure, stable request ID, lost acknowledgement, post-commit crash, non-advancing event cursor, persistent effect pending |
| Partial failures | Run read succeeds while events fail, registration agent succeeds while workflow fails, artifact replace fails, one of two effect resolutions fails |
| Races | Same/different keys and actors, simultaneous uncertain effects, concurrent artifact writers, token change during deferred mutation, older-page load during polling |
| Permissions | Every demo role, cross-tenant read/mutation/replay, self-approval, wrong-role cross-tenant ordering, artifact/outbox tenant scope |

Deterministic parametrized matrices are used instead of adding a property-based framework in this pass. Hypothesis-based graph/artifact fuzzing is a P2 follow-up.

## 6. Bug register from exploration

Strict xfail means the test must fail while the bug exists; an unexpected pass will fail the suite so the marker can be removed after a proper fix. No production fix is included in this task.

| ID | Priority | Confirmed behavior and evidence | Planned test oracle |
| --- | --- | --- | --- |
| BUG-001 | P0 | `ArtifactStore.write()` accepts `tenant_id=".."`; the probe wrote outside the artifact root and returned a ref that `read()` rejects. Write-side paths lack the read-side confinement checks (`backend/app/artifacts.py:30-81`). | Every accepted identity component produces a root-confined, readable round-trip; dot segments are rejected or safely encoded. |
| BUG-002 | P0 | `resolve_identity("demo-author-a")` succeeds without the required `Bearer` scheme because `removeprefix` is optional (`backend/app/security.py:39-42`). | Missing/malformed scheme returns 401; only a valid bearer scheme authenticates. |
| BUG-003 | P0 | Two simultaneous non-confirmable effects reproduced loss of one reconciliation slot: one resolution was rejected and the peer model/effect activities ran again (`backend/app/temporal.py:643-648,1066-1152,1153-1214`). | Both effects remain resolvable in either order, with one model/effect execution per node and no dependent dispatch until all resolve. |
| BUG-004 | P0 | `MockADKActivity` returned `actual_usd=-5.0` from `model_policy.actual_cost_usd`; no non-negative/finite validation exists (`backend/app/activities.py:191-204`). | Negative and non-finite actual costs are rejected before an artifact/cost result can be committed. |
| BUG-005 | P1 | Schema probes accepted whitespace-only agent/workflow/node IDs and infinite `estimated_cost_usd` (`backend/app/schemas.py:16-70`). | Blank identifiers and non-finite resource values receive structured validation errors. |
| BUG-006 | P1 | An initial Temporal `start_workflow` timeout escapes as raw `TimeoutError` instead of a classified ambiguous gateway error (`backend/app/temporal.py:1376-1504`). | Initial-start ambiguity returns a structured 504 and preserves a safe same-ID retry/recovery path. |
| BUG-007 | P0 | Persistent confirmable ambiguity is re-driven after cancellation and the cancellation observation remains pending (`backend/app/temporal.py:823-856,1153-1214`). | Cancellation stops re-drive and settles through reconciliation without another effect dispatch. |
| BUG-008 | P0 | `/rerun` checks role before tenant lookup and returns 403 for a cross-tenant reviewer, violating the specified cross-tenant 404 contract (`control.py:1725-1728`, `docs/SPEC.md:394-396`). | Cross-tenant mutation returns 404 without a gateway call or new run; same-tenant wrong role remains 403. |
| BUG-009 | P1 | Direct run creation links to an active parent because it checks existence but not terminal state, unlike `/rerun` (`control.py:878-892,1016-1017,1725-1728`). | Active parents return 409; terminal parents preserve the link and fresh input state. |
| BUG-010 | P1 | Projection rebuild derives `cancel_requested` only from `run.cancelled` and loses deferred `cancel.requested` state (`projection.py:277`, `worker.py:1429-1457`). | Rebuild preserves deferred cancellation and compensation. |
| BUG-011 | P1 | A whitespace-only body idempotency key passes public schema and control validation and can be persisted (`schemas.py:77-106`, `control.py:100-120`). | Blank keys receive a structured 422 and create neither an idempotency record nor a run. |
| BUG-012 | P1 | Router-generated 404 responses bypass the FastAPI `HTTPException` handler and return plain `{"detail":"Not Found"}` instead of the structured envelope (`backend/app/main.py:21-33,82-97`). | Unknown routes use the same structured HTTP error envelope as control-plane errors. |
| BUG-013 | P0 | A late reconciliation completion calls the unmounted recovery form's captured `onResolved`, reloading and potentially restoring the previous token's queue (`frontend/components/RecoveryConsole.tsx:91-175,181-276`). | Token changes invalidate old mutations; late completions cause no queue reload, card restoration, or state update. |

Test-oracle corrections made during integration:

- Create and rerun deliberately share a tenant-wide run-key constraint. Reusing that key across those operations must return `409 idempotency_conflict` with no second run or gateway start; an initial xfail expecting operation-independent keys was replaced with this passing contract test.
- A new case asserting lowercase `bearer` is invalid was removed because the demo contract does not specify scheme case sensitivity. That behavior remains unpinned rather than being asserted in either direction.
- Bug IDs were normalized across independently generated slices; the IDs above are the single registry used by tests and final reporting.

## 7. Test-only dependency justification

- **Backend:** add `coverage>=7,<8` to the existing dev extra. It is the standard lightweight line/branch coverage runner required for the requested before/after report; it does not alter production dependencies.
- **Frontend:** add `vitest@3.2.4`, `jsdom@26.1.0`, and `@vitest/coverage-v8@3.2.4` as dev dependencies, plus `test`/`test:coverage` scripts and a minimal Vitest config. These Node-20-compatible versions provide the missing unit/component runner and coverage required by the request. React's own `act`, `react-dom`, native DOM events, and Vitest waits are used instead of adding Testing Library, user-event, or Playwright. The lockfile grows by 203 packages (59 to 262), which is justified by the previously absent DOM/component safety suite and required V8 coverage; it is dev-only. Production versions remain unchanged (Next 15.5.31, React/React DOM 19.3.1).
- No Hypothesis, random-order plugin, testcontainers, or live-service dependency is added. Random-order execution is therefore reported as unsupported; new tests are run twice and with deterministic file-order variation.

## 8. Deliberate exclusions and P2 follow-ups

- Real PostgreSQL, multi-process PostgreSQL, real Temporal server/history replay, Docker Compose, and deployed browser E2E are not in the default suite because the request forbids real external services and no such reusable fixture exists. Add opt-in service fixtures separately.
- The 500-workflow/100-failure campaign, p95 recovery measurement, fairness timing targets, soak tests, and memory-exhaustion inputs are not simulated or claimed.
- Production JWT/OIDC, real model/MCP/destination providers, and remote exactly-once guarantees are outside this demo implementation.
- Visual screenshot snapshots and pixel-perfect CSS tests are excluded; behavior, labels, focus, overflow measurements, and accessibility contracts are tested instead.
- Full line coverage is not a goal. Complex Temporal sandbox/replay branches and deployment-only paths may remain uncovered and are called out in the final risk list.
- CI configuration is absent; adding a CI provider is a separate infrastructure change, not silently introduced with the tests.

## 9. Verification procedure and performance budget

1. Run the complete backend suite normally and with `coverage run --branch`; export JSON for per-module line/branch comparison against this baseline.
2. Run frontend tests, coverage, typecheck, and production build. Report frontend coverage separately from Python coverage.
3. Run every newly added test file at least twice. Repeat with deterministic reversed file order; random order is unsupported unless a plugin is already present.
4. Use `--durations` for new tests. Target <1s per test. Any subprocess composition-root test or intentionally concurrent integration test over ~1s is documented with its isolation reason.
5. Run existing frontend typecheck/build and Python compile/diff checks. No Python formatter/linter is configured; new code follows the existing style and is checked with `py_compile` and `git diff --check`.
6. Report tests added by type/priority, coverage delta, exact commands, slow tests, strict xfails and bug IDs, and the top five remaining risk areas.

## 10. Baseline backend coverage

Measured before new tests with:

```bash
cd backend
../.venv/bin/python -m coverage run --branch --source=app \
  --data-file=/tmp/mae-baseline.coverage -m pytest -p no:cacheprovider
../.venv/bin/python -m coverage json --data-file=/tmp/mae-baseline.coverage \
  -o /tmp/mae-baseline-coverage.json
```

Result: **176 passed**. Overall line coverage **81.4%** (3561/4374), branch coverage **64.0%** (884/1382), combined coverage **77.2%**. Percentages below are rounded to one decimal; `n/a` means no branches.

| Module | Line | Branch |
| --- | ---: | ---: |
| `app/__init__.py` | 100.0% | n/a |
| `app/activities.py` | 57.9% | 24.2% |
| `app/artifacts.py` | 88.0% | 50.0% |
| `app/config.py` | 100.0% | n/a |
| `app/contracts.py` | 86.4% | 75.0% |
| `app/control.py` | 86.3% | 74.4% |
| `app/db.py` | 94.1% | 100.0% |
| `app/effects.py` | 83.6% | 63.6% |
| `app/errors.py` | 100.0% | n/a |
| `app/events.py` | 100.0% | 100.0% |
| `app/execution.py` | 87.1% | 76.2% |
| `app/main.py` | 0.0% | 0.0% |
| `app/models.py` | 100.0% | n/a |
| `app/projection.py` | 86.4% | 77.5% |
| `app/routes.py` | 94.9% | n/a |
| `app/schemas.py` | 100.0% | n/a |
| `app/security.py` | 87.5% | 50.0% |
| `app/temporal.py` | 71.0% | 52.1% |
| `app/validation.py` | 80.4% | 70.8% |
| `app/worker.py` | 79.7% | 58.0% |
| **Total** | **81.4%** | **64.0%** |

Frontend baseline: no test runner or measurable test coverage exists; only typecheck and production build were available.

---

## 11. Final delivery and verification results

### 11.1 Tests added by file, type, and priority

No existing test was deleted or weakened. Two invalid new oracles were corrected during integration and are documented in section 6. Counts below include parametrized cases.

#### Backend: 270 new cases — 229 normal passes and 41 strict xfails

| File | Type | Priority | Cases | Strict xfails |
| --- | --- | --- | ---: | ---: |
| `test_temporal_workflow_contract.py` | Deterministic async workflow tests | P0 | 3 | 3 (BUG-003 ×2, BUG-007) |
| `test_security.py` | Identity/role unit and HTTP contract | P0 | 36 | 1 (BUG-002) |
| `test_artifacts.py` | Filesystem unit/integration | P0/P1 | 34 | 11 (BUG-001) |
| `test_activities.py` | Activity boundary unit tests | P0/P1 | 41 | 11 (BUG-004 ×4, BUG-005 ×7) |
| `test_api_boundaries.py` | HTTP integration/contract | P0/P1 | 84 | 12 (BUG-005 ×9, BUG-008, BUG-009, BUG-011) |
| `test_main.py` | Isolated composition-root integration | P0/P1 | 6 | 1 (BUG-012) |
| `test_temporal_gateway_contract.py` | Fake-client/activity contract | P0/P1 | 10 | 1 (BUG-006) |
| `test_contracts.py` | Canonical unit/parametrized tests | P1 | 22 | 0 |
| `test_outbox.py` | SQLite/outbox integration | P1 | 20 | 0 |
| `test_projection.py` | SQLite projection unit/integration | P1 | 14 | 1 (BUG-010) |
| **Total** | | | **270** | **41** |

Priority totals are 39 cases in P0-only files, 56 in P1-only files, and 175 in explicitly mixed P0/P1 files. Mixed files are not artificially reclassified to make the aggregate look more precise.

#### Frontend: 164 new cases — 163 normal passes and one expected product failure

| File | Type | P0 | P1 | Total |
| --- | --- | ---: | ---: | ---: |
| `lib/api.test.ts` | Mocked-fetch unit/contract | 11 | 32 | 43 |
| `lib/json.test.ts` | JSON unit/boundary | 0 | 15 | 15 |
| `lib/format.test.ts` | Formatting unit/boundary | 0 | 8 | 8 |
| `components/TokenProvider.test.tsx` | Component integration | 3 | 1 | 4 |
| `components/TokenForm.test.tsx` | Component integration | 0 | 3 | 3 |
| `components/RunLauncher.test.tsx` | Component integration | 5 | 6 | 11 |
| `components/RegistrationPanel.test.tsx` | Component integration | 4 | 8 | 12 |
| `components/RunList.test.tsx` | Component integration | 0 | 18 | 18 |
| `components/RunInspector.test.tsx` | Component integration | 13 | 17 | 30 |
| `components/RecoveryConsole.test.tsx` | Component integration | 8 | 8 | 16 |
| `components/NavLinks.test.tsx` | Component contract | 0 | 4 | 4 |
| **Total** | | **44** | **120** | **164** |

The recovery total includes one strict `it.fails` regression for BUG-013. Vitest reports it as an expected-failure pass; it is not counted as a normal product-behavior pass.

### 11.2 Known failures and expected-failure register

There are **no unexpected test failures**. The following strict markers intentionally keep reproduced product bugs visible. Removing a marker without fixing the behavior will fail the suite.

| Bug | Priority | Cases | Behavior kept visible |
| --- | --- | ---: | --- |
| BUG-001 | P0 | 11 backend | Artifact write/read confinement, encoding, dot segments, and symlink escapes |
| BUG-002 | P0 | 1 backend | Bare token accepted without `Bearer` |
| BUG-003 | P0 | 2 backend | Simultaneous uncertain effects lose one reconciliation and recompute the peer |
| BUG-004 | P0 | 4 backend | Negative/non-finite actual cost accepted after artifact writing |
| BUG-005 | P1 | 16 backend | Blank identifiers and infinite resource values accepted |
| BUG-006 | P1 | 1 backend | Initial Temporal start timeout escapes unclassified |
| BUG-007 | P0 | 1 backend | Confirmable ambiguity re-drives after cancellation |
| BUG-008 | P0 | 1 backend | Cross-tenant rerun returns 403 instead of required 404 |
| BUG-009 | P1 | 1 backend | Direct creation accepts an active parent |
| BUG-010 | P1 | 1 backend | Rebuild loses deferred cancellation state |
| BUG-011 | P1 | 1 backend | Whitespace-only idempotency key accepted |
| BUG-012 | P1 | 1 backend | Unknown route lacks the structured error envelope |
| BUG-013 | P0 | 1 frontend | Late reconciliation can reload the previous token's recovery queue |
| **Total** | | **41 backend + 1 frontend** | |

The only test warning is Starlette's external `TestClient` deprecation warning. It is not suppressed or treated as a product failure.

### 11.3 Final backend coverage delta

Final totals use a successful original-176 coverage run combined with `--keep` and a successful new-270 coverage run. An earlier complete integrated coverage run also passed 405/41 in 179.06s at 81.65% combined, consistent with the final partitioned 81.62%. A later monolithic rerun exceeded 600s under host contention and produced no data; the independent new-test command exited 0 and wrote JSON despite an incomplete display, which was reported as a tooling issue.

| Module | Line before → after | Branch before → after |
| --- | ---: | ---: |
| `app/__init__.py` | 100.0% → 100.0% | n/a |
| `app/activities.py` | 57.9% → 96.0% | 24.2% → 90.3% |
| `app/artifacts.py` | 88.0% → 98.0% | 50.0% → 100.0% |
| `app/config.py` | 100.0% → 100.0% | n/a |
| `app/contracts.py` | 86.4% → 100.0% | 75.0% → 100.0% |
| `app/control.py` | 86.3% → 85.6% | 74.4% → 74.0% |
| `app/db.py` | 94.1% → 94.1% | 100.0% → 100.0% |
| `app/effects.py` | 83.6% → 85.6% | 63.6% → 71.2% |
| `app/errors.py` | 100.0% → 100.0% | n/a |
| `app/events.py` | 100.0% → 100.0% | 100.0% → 100.0% |
| `app/execution.py` | 87.1% → 87.0% | 76.2% → 75.8% |
| `app/main.py` | 0.0% → 92.0% | 0.0% → 60.0% |
| `app/models.py` | 100.0% → 100.0% | n/a |
| `app/projection.py` | 86.4% → 91.8% | 77.5% → 85.0% |
| `app/routes.py` | 94.9% → 96.2% | n/a |
| `app/schemas.py` | 100.0% → 100.0% | n/a |
| `app/security.py` | 87.5% → 100.0% | 50.0% → 100.0% |
| `app/temporal.py` | 71.0% → 76.9% | 52.1% → 59.6% |
| `app/validation.py` | 80.4% → 80.7% | 70.8% → 71.4% |
| `app/worker.py` | 79.7% → 80.6% | 58.0% → 58.5% |
| **Total** | **81.4% → 85.2%** | **64.0% → 70.2%** |

Combined coverage increased from **77.2% to 81.6%**. Exact final totals are 3728/4374 lines (85.23%) and 970/1382 branches (70.19%).

The small `control.py` and `execution.py` decreases are within measured original-suite variance, not evidence of a regression: three original-only runs covered 617–624 control lines and 709–711 execution lines while all 176 tests passed each time.

### 11.4 Final frontend coverage

There was no measurable frontend baseline because no runner existed. Final V8 coverage is **98.61% statements/lines, 92.42% branches, and 97.67% functions**. Component files total 98.39% statements and 90.94% branches; library files are 100% on every measure.

| Module | Baseline | Statements/lines | Branches |
| --- | --- | ---: | ---: |
| `lib/api.ts` | No runner | 100.0% | 100.0% |
| `lib/format.ts` | No runner | 100.0% | 100.0% |
| `lib/json.ts` | No runner | 100.0% | 100.0% |
| `components/CompensationList.tsx` | No runner | 100.0% | 75.0% |
| `components/ErrorMessage.tsx` | No runner | 90.9% | 83.33% |
| `components/JsonField.tsx` | No runner | 100.0% | 100.0% |
| `components/NavLinks.tsx` | No runner | 100.0% | 100.0% |
| `components/RecoveryConsole.tsx` | No runner | 98.44% | 85.71% |
| `components/RegistrationPanel.tsx` | No runner | 100.0% | 100.0% |
| `components/RunInspector.tsx` | No runner | 96.7% | 90.41% |
| `components/RunLauncher.tsx` | No runner | 100.0% | 100.0% |
| `components/RunList.tsx` | No runner | 100.0% | 92.77% |
| `components/TokenForm.tsx` | No runner | 100.0% | 75.0% |
| `components/TokenProvider.tsx` | No runner | 100.0% | 100.0% |

### 11.5 Repeatability, duration, and static checks

- Final full backend run: **405 passed, 41 xfailed in 58.57s**. A separate final full run also passed in 149.20s; host contention caused the difference.
- Reverse-order run of every new backend file: **229 passed, 41 xfailed in 42.45s**; slowest case 0.66s.
- Frontend: **164/164 tests passed in 50.27s**, and the coverage run passed all 164 in 61.73s. TypeScript typecheck and the Next.js 15.5.31 production build passed.
- Every new test file was run at least twice. Reverse file order was used because no random-order plugin is installed. No new flaky failure was observed.
- One pre-existing test exceeded 1s in the final duration sample: `test_tenant_cap_leaves_capacity_for_another_tenant` at 1.49s, required for its intentional 0.6s latency fairness scenario. One cold composition-root case measured 1.01s once; its reverse-order duration was below 0.5s. The slowest observed frontend case was 958ms. New tests use no time-based sleeps.
- AST parsing succeeded for 47 Python files. `git diff --check` passed. No Python linter/formatter or frontend lint script is configured, so no unconfigured tool was added.

### 11.6 Commands

```bash
# Install backend and frontend dependencies
make install

# Complete backend suite (make test intentionally remains backend-only)
make test

# Complete frontend suite and coverage
npm --prefix frontend test
npm --prefix frontend run test:coverage

# Frontend static and production checks
npm --prefix frontend run typecheck
npm --prefix frontend run build

# Backend line/branch coverage
cd backend
../.venv/bin/python -m coverage run --branch --source=app -m pytest
../.venv/bin/python -m coverage report -m
../.venv/bin/python -m coverage json -o /tmp/mae-coverage.json
```

### 11.7 Top five remaining risk areas

1. **Real PostgreSQL and multi-process behavior:** row-locking, migration races, and cross-process budgets/claims are covered with SQLite and dialect fakes, not a real PostgreSQL service.
2. **Real Temporal runtime semantics:** serialization, sandbox imports, history replay, actual timers/retries, and task polling are not exercised by the default fake/direct-workflow suite.
3. **Distributed failure and performance campaign:** the 500-workflow/100-failure matrix, soak behavior, p95 recovery, and fairness targets remain unmeasured; BUG-003 and BUG-007 are known open stranding/retry risks.
4. **Production identity and sensitive-data boundaries:** demo auth is not production authentication, scheme case sensitivity is unpinned, and sensitive input/history minimization needs a dedicated threat-model suite.
5. **Real browser and deployment topology:** jsdom is not a browser, and Compose, shared artifact storage, real destination providers, CSS/layout behavior, and remote exactly-once behavior remain unverified.
