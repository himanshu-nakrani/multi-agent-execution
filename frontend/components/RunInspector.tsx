"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { cancelRun, decide, getRun, listAllEvents, newIdempotencyKey } from "@/lib/api";
import { formatStatus, formatTimestamp } from "@/lib/format";
import type { CancellationResponse, EventView, RunView } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { ErrorMessage } from "./ErrorMessage";
import { CompensationList } from "./CompensationList";

function text(value: unknown): string {
  return value === undefined || value === null || value === "" ? "—" : String(value);
}

const TERMINAL_RUN_STATES: Record<string, true> = {
  succeeded: true,
  failed: true,
  cancelled: true,
  expired: true,
  rejected: true,
  abandoned: true,
};

function mergeEvents(current: EventView[], incoming: EventView[]): EventView[] {
  if (incoming.length === 0) return current;
  const merged = new Map<number, EventView>();
  for (const event of current) merged.set(event.seq, event);
  for (const event of incoming) merged.set(event.seq, event);
  return [...merged.values()].sort((a, b) => a.seq - b.seq);
}

export function RunInspector({ runId }: { runId: string }) {
  const { token, loaded } = useToken();
  const [run, setRun] = useState<RunView | null>(null);
  const [events, setEvents] = useState<EventView[]>([]);
  const [eventQuery, setEventQuery] = useState("");
  const [eventType, setEventType] = useState("all");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [eventError, setEventError] = useState<unknown>(null);
  const [actionError, setActionError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const [artifactRevision, setArtifactRevision] = useState("");
  const [decisionPending, setDecisionPending] = useState(false);
  const [cancelPending, setCancelPending] = useState(false);
  const [cancelResult, setCancelResult] = useState<CancellationResponse | null>(null);
  const cancelDialogRef = useRef<HTMLDialogElement | null>(null);
  const keepRunButtonRef = useRef<HTMLButtonElement | null>(null);
  const decisionKeyRef = useRef<{ fingerprint: string; value: string } | null>(null);
  const cancelKeyRef = useRef<{ runId: string; value: string } | null>(null);
  const generationRef = useRef(0);
  const actionGenerationRef = useRef(0);
  const pollAbortRef = useRef<AbortController | null>(null);
  const inFlightRef = useRef(false);
  const eventsRef = useRef<EventView[]>([]);

  const load = useCallback(async () => {
    const generation = ++generationRef.current;
    pollAbortRef.current?.abort();
    const controller = new AbortController();
    pollAbortRef.current = controller;
    const isCurrent = () => generationRef.current === generation && !controller.signal.aborted;

    if (!token) {
      eventsRef.current = [];
      if (isCurrent()) {
        inFlightRef.current = false;
        setRun(null);
        setEvents([]);
        setError(null);
        setEventError(null);
        setLoading(false);
      }
      return;
    }

    if (isCurrent()) {
      inFlightRef.current = true;
      setLoading(true);
    }
    try {
      const cachedEvents = eventsRef.current;
      const lastSeq = cachedEvents.reduce((latest, event) => Math.max(latest, event.seq), 0);
      const [runResult, eventResult] = await Promise.allSettled([
        getRun(runId, controller.signal),
        listAllEvents(runId, {
          afterSeq: cachedEvents.length > 0 ? lastSeq : undefined,
          signal: controller.signal,
        }),
      ]);
      if (!isCurrent()) return;

      if (runResult.status === "fulfilled") {
        setRun(runResult.value);
        setError(null);
      } else {
        setError(runResult.reason);
      }
      if (eventResult.status === "fulfilled") {
        const mergedEvents = mergeEvents(cachedEvents, eventResult.value);
        eventsRef.current = mergedEvents;
        setEvents(mergedEvents);
        setEventError(null);
      } else {
        setEventError(eventResult.reason);
      }
    } finally {
      if (isCurrent()) {
        inFlightRef.current = false;
        setLoading(false);
      }
    }
  }, [runId, token]);

  useEffect(() => {
    generationRef.current += 1;
    actionGenerationRef.current += 1;
    cancelDialogRef.current?.close();
    pollAbortRef.current?.abort();
    inFlightRef.current = false;
    eventsRef.current = [];
    decisionKeyRef.current = null;
    cancelKeyRef.current = null;
    setRun(null);
    setEvents([]);
    setEventQuery("");
    setEventType("all");
    setLoading(false);
    setError(null);
    setEventError(null);
    setActionError(null);
    setNotice("");
    setArtifactRevision("");
    setDecisionPending(false);
    setCancelPending(false);
    setCancelResult(null);
    void load();
    if (!token) return;
    const interval = window.setInterval(() => {
      if (inFlightRef.current) return;
      void load();
    }, 2000);
    return () => {
      generationRef.current += 1;
      actionGenerationRef.current += 1;
      inFlightRef.current = false;
      pollAbortRef.current?.abort();
      pollAbortRef.current = null;
      cancelDialogRef.current?.close();
      window.clearInterval(interval);
    };
  }, [load, token]);

  useEffect(() => {
    setArtifactRevision(run?.artifact_revision ?? "");
  }, [run?.artifact_revision]);

  async function submitDecision(decision: "approve" | "reject") {
    const actionGeneration = actionGenerationRef.current;
    const isCurrent = () => actionGenerationRef.current === actionGeneration;
    const revision = artifactRevision.trim();
    if (!revision) {
      setActionError(new Error("Enter the exact artifact revision before deciding"));
      return;
    }
    const fingerprint = JSON.stringify({ runId, revision, decision });
    let key = decisionKeyRef.current;
    if (key?.fingerprint !== fingerprint) {
      key = { fingerprint, value: newIdempotencyKey() };
      decisionKeyRef.current = key;
    }
    setDecisionPending(true);
    setActionError(null);
    setNotice("");
    try {
      await decide(runId, { artifact_revision: revision, decision }, key.value);
      if (!isCurrent()) return;
      setNotice(`${decision === "approve" ? "Approval" : "Rejection"} submitted for artifact ${revision}.`);
      await load();
    } catch (decisionError) {
      if (isCurrent()) setActionError(decisionError);
    } finally {
      if (isCurrent()) setDecisionPending(false);
    }
  }

  function submitDecisionForm(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    void submitDecision("approve");
  }

  function openCancellation() {
    const dialog = cancelDialogRef.current;
    if (!dialog || cancelPending || dialog.open) return;
    dialog.showModal();
    keepRunButtonRef.current?.focus();
  }

  async function submitCancellation() {
    const actionGeneration = actionGenerationRef.current;
    const isCurrent = () => actionGenerationRef.current === actionGeneration;
    let key = cancelKeyRef.current;
    if (key?.runId !== runId) {
      key = { runId, value: newIdempotencyKey() };
      cancelKeyRef.current = key;
    }
    setCancelPending(true);
    setActionError(null);
    setNotice("");
    try {
      const result = await cancelRun(runId, key.value);
      if (!isCurrent()) return;
      setCancelResult(result);
      setNotice("Cancellation submitted. Repeating this action reuses the same Idempotency-Key.");
      await load();
    } catch (cancelError) {
      if (isCurrent()) setActionError(cancelError);
    } finally {
      if (isCurrent()) {
        setCancelPending(false);
        cancelDialogRef.current?.close();
      }
    }
  }

  if (!loaded) {
    return <section className="panel"><h1>Run inspector</h1><p className="empty" role="status">Restoring browser token…</p></section>;
  }
  if (!token) {
    return <section className="panel"><h1>Run inspector</h1><p className="empty">Save a bearer token to inspect this run.</p></section>;
  }

  const attempts = run?.attempts?.length
    ? run.attempts
    : run?.nodes.flatMap((node) =>
        (node.attempt_history ?? node.attempt_details ?? []).map((attempt) => ({
          ...attempt,
          node_id: attempt.node_id ?? node.id,
        })),
      ) ?? [];
  const projectionLagging = run ? run.projection.lag_ms > 0 || run.projection.last_event_seq !== run.projection.projected_event_seq : false;
  const eventTypes = [...new Set(events.map((event) => event.type))].sort();
  const normalizedEventQuery = eventQuery.trim().toLowerCase();
  const eventFiltersActive = normalizedEventQuery.length > 0 || eventType !== "all";
  const visibleEvents = events.filter((event) => {
    const matchesQuery = !normalizedEventQuery || [event.type, event.event_id, event.trace_id]
      .some((value) => value.toLowerCase().includes(normalizedEventQuery));
    return matchesQuery && (eventType === "all" || event.type === eventType);
  }).sort((a, b) => a.seq - b.seq);

  return (
    <>
      <div className="page-heading inspector-heading">
        <div>
          <Link href="/">← All runs</Link>
          <p className="eyebrow">Run inspector</p>
          <h1><code>{runId}</code></h1>
          <p>Polls the run projection and event timeline every 2 seconds. Output payloads remain references, not inline blobs.</p>
        </div>
        <div className="header-actions">
          {run && <span className={`status status-${run.status.replace(/[^a-z0-9_-]/gi, "-")}`}>{run.status}</span>}
          <button className="button secondary" type="button" onClick={() => void load()} disabled={loading}>{loading ? "Refreshing…" : "Refresh"}</button>
          {run && !TERMINAL_RUN_STATES[run.status] && !run.cancel_requested && (
            <button className="button danger" type="button" onClick={openCancellation} disabled={cancelPending}>
              {cancelPending ? "Cancelling…" : "Cancel run"}
            </button>
          )}
        </div>
      </div>

      <dialog
        ref={cancelDialogRef}
        className="cancel-dialog"
        aria-labelledby="cancel-dialog-title"
        aria-describedby="cancel-dialog-description"
        aria-busy={cancelPending}
        onCancel={(event) => {
          if (cancelPending) event.preventDefault();
        }}
      >
        <h2 id="cancel-dialog-title">Cancel run <code>{runId}</code>?</h2>
        <p id="cancel-dialog-description">
          Cancellation stops new dispatch and cooperatively interrupts active work. It does <strong>not</strong> roll back remote effects; completed effects may require explicit compensation.
        </p>
        <div className="confirmation-actions">
          <button ref={keepRunButtonRef} className="button secondary" type="button" onClick={() => cancelDialogRef.current?.close()} disabled={cancelPending}>
            Keep run active
          </button>
          <button className="button danger" type="button" onClick={() => void submitCancellation()} disabled={cancelPending}>
            {cancelPending ? "Cancelling…" : "Confirm cancellation"}
          </button>
        </div>
      </dialog>

      <ErrorMessage error={error} title="Run inspection" />
      <ErrorMessage error={actionError} title="Run action" />
      {notice && <p className="success" role="status">{notice}</p>}
      {cancelResult !== null && (
        <section className="panel" aria-labelledby="cancellation-result-title">
          <h2 id="cancellation-result-title">Cancellation result</h2>
          <p>Run <code>{cancelResult.run_id}</code>: <strong>{cancelResult.status}</strong> · Cancellation requested: {cancelResult.cancel_requested ? "yes" : "no"}.</p>
          {cancelResult.completed_effects.length > 0 && (
            <div>
              <h3>Completed effects</h3>
              {cancelResult.completed_effects.map((effect) => (
                <article className="record" key={effect.effect_key}>
                  <strong>{effect.status}</strong> · {text(effect.node_id)} · {text(effect.destination)} · {text(effect.operation)}
                  <code className="break-code">{effect.effect_key}</code>
                  <small>Receipt: {text(effect.receipt_ref)}</small>
                </article>
              ))}
            </div>
          )}
          {cancelResult.compensation_required.length > 0 && (
            <div className="warning-message">
              <strong>Explicit compensation is required.</strong>
              <p>Cancellation does not roll back these remote effects. Review and compensate them explicitly.</p>
              <Link className="button recovery-link" href="/recovery">Open recovery console</Link>
              <CompensationList entries={cancelResult.compensation_required} />
            </div>
          )}
          <details><summary>Raw cancellation response</summary><pre>{JSON.stringify(cancelResult, null, 2)}</pre></details>
        </section>
      )}
      {!run && loading && <p className="empty">Loading run…</p>}

      {run && (
        <div className="stack">
          <section className="metric-grid" aria-label="Run summary">
            <div className="metric"><span>Workflow</span><strong>{run.workflow_id} @ {run.workflow_revision}</strong></div>
            <div className="metric"><span>Reserved cost</span><strong>${run.cost.reserved_usd.toFixed(2)}</strong></div>
            <div className="metric"><span>Spent cost</span><strong>${run.cost.spent_usd.toFixed(4)}</strong></div>
            <div className={`metric ${projectionLagging ? "warning" : ""}`}>
              <span>Projection lag</span><strong>{run.projection.lag_ms} ms</strong>
              <small>Events {run.projection.projected_event_seq} / {run.projection.last_event_seq}</small>
            </div>
          </section>
          {projectionLagging && <p className="warning-message" role="status">The projection is behind the authoritative event history. Values below may be stale.</p>}

          {run.status === "waiting_for_approval" && (
            <section className="panel" aria-labelledby="approval-title">
              <h2 id="approval-title">Exact-revision decision</h2>
              <p className="muted">Current artifact: <code>{text(run.artifact_revision)}</code>. Expiry: <code>{text(run.approval_expires_at)}</code>.</p>
              <p className="muted">The API enforces reviewer role, self-approval policy, exact content revision, and the 24-hour expiry.</p>
              <form onSubmit={submitDecisionForm} className="decision-form">
                <div className="field">
                  <label htmlFor="artifact-revision">Artifact revision</label>
                  <input id="artifact-revision" value={artifactRevision} onChange={(event) => setArtifactRevision(event.target.value)} required spellCheck={false} />
                </div>
                <button className="button" type="submit" disabled={decisionPending}>Approve exact revision</button>
                <button className="button danger" type="button" onClick={() => void submitDecision("reject")} disabled={decisionPending}>Reject exact revision</button>
              </form>
            </section>
          )}

          <section className="panel" aria-labelledby="nodes-title">
            <h2 id="nodes-title">Nodes</h2>
            <p className="muted">Completed: {run.completed_nodes.length ? run.completed_nodes.join(", ") : "none"}</p>
            <p className="scroll-hint muted small">Scroll horizontally for output references, hashes, and errors.</p>
            <div className="table-wrap wide-table" tabIndex={0} role="region" aria-label="Node projection table; scroll horizontally for all columns">
              <table>
                <caption className="sr-only">Node projection states and output references</caption>
                <thead><tr><th scope="col">Node</th><th scope="col">State</th><th scope="col">Attempts</th><th scope="col">Output reference</th><th scope="col">Output hash</th><th scope="col">Error</th></tr></thead>
                <tbody>
                  {run.nodes.map((node) => (
                    <tr key={node.id}>
                      <th scope="row">{node.id}</th>
                      <td><span className={`status status-${node.state.replace(/[^a-z0-9_-]/gi, "-")}`}>{formatStatus(node.state)}</span></td>
                      <td>{node.attempts}</td>
                      <td><code className="break-code">{text(node.output_ref)}</code></td>
                      <td><code className="break-code">{text(node.output_hash)}</code></td>
                      <td>{text(node.error_class)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
            {run.nodes.some((node) => node.input_manifest && Object.keys(node.input_manifest).length > 0) && (
              <div className="detail-grid">
                {run.nodes.filter((node) => node.input_manifest && Object.keys(node.input_manifest).length > 0).map((node) => (
                  <details key={node.id}><summary>{node.id} input manifest</summary><pre>{JSON.stringify(node.input_manifest, null, 2)}</pre></details>
                ))}
              </div>
            )}
          </section>

          <section className="panel" aria-labelledby="attempts-title">
            <h2 id="attempts-title">Attempt history</h2>
            {attempts.length === 0 ? <p className="empty">No detailed attempts returned; node attempt counts are shown above.</p> : (
              <div className="attempt-list">
                {attempts.map((attempt) => (
                  <article className="attempt-card" key={`${attempt.node_id}-${attempt.ordinal}`}>
                    <div className="attempt-heading">
                      <div><strong>{text(attempt.node_id)}</strong><small>Attempt {attempt.ordinal}</small></div>
                      <span className={`status status-${attempt.status.replace(/[^a-z0-9_-]/gi, "-")}`}>{formatStatus(attempt.status)}</span>
                    </div>
                    {attempt.error_class && <p className="attempt-error">Error: <code>{attempt.error_class}</code></p>}
                    <details>
                      <summary>Lease, artifact references, and timing</summary>
                      <dl className="attempt-details">
                        <div><dt>Lease</dt><dd><code>{text(attempt.lease_id)}</code></dd></div>
                        <div><dt>Input reference</dt><dd><code>{text(attempt.input_ref)}</code></dd></div>
                        <div><dt>Output reference</dt><dd><code>{text(attempt.output_ref)}</code></dd></div>
                        <div><dt>Output hash</dt><dd><code>{text(attempt.output_hash)}</code></dd></div>
                        <div><dt>Started</dt><dd>{attempt.started_at ? <time dateTime={attempt.started_at} title={attempt.started_at}>{formatTimestamp(attempt.started_at)}</time> : "—"}</dd></div>
                        <div><dt>Finished</dt><dd>{attempt.finished_at ? <time dateTime={attempt.finished_at} title={attempt.finished_at}>{formatTimestamp(attempt.finished_at)}</time> : "—"}</dd></div>
                      </dl>
                    </details>
                  </article>
                ))}
              </div>
            )}
          </section>

          <div className="two-column">
            <section className="panel" aria-labelledby="effects-title">
              <h2 id="effects-title">External effects</h2>
              {run.effects.length === 0 ? <p className="empty">No effects recorded.</p> : run.effects.map((effect) => (
                <article className="record" key={effect.effect_key}>
                  <strong>{effect.status}</strong> · {text(effect.node_id)} · {text(effect.destination)} · {text(effect.operation)}
                  <code className="break-code">{effect.effect_key}</code>
                  <small>Receipt: {text(effect.receipt_ref)}</small>
                  {effect.evidence !== undefined && effect.evidence !== null && (
                    <small>
                      {effect.status === "abandoned"
                        ? "Abandonment reason"
                        : effect.status === "confirmed" || effect.status === "reconciled"
                          ? "Confirmation evidence"
                          : "Evidence"}: {text(effect.evidence)}
                    </small>
                  )}
                </article>
              ))}
            </section>
            <section className="panel" aria-labelledby="approvals-title">
              <h2 id="approvals-title">Approvals and rejected attempts</h2>
              {run.approvals.length === 0 ? <p className="empty">No decisions recorded.</p> : run.approvals.map((approval, index) => (
                <article className="record" key={`${approval.artifact_revision}-${approval.actor ?? "unknown"}-${index}`}>
                  <strong>{text(approval.decision ?? approval.status)}</strong> · <code>{approval.artifact_revision}</code>
                  <small>Actor: {text(approval.actor)} · Role: {text(approval.role)}</small>
                  <small>Decided: {formatTimestamp(approval.decided_at)} · Expires: {formatTimestamp(approval.expires_at)}</small>
                  {approval.accepted !== undefined && approval.accepted !== null && (
                    <small>Attempt result: <strong>{approval.accepted ? "Accepted" : "Rejected"}</strong></small>
                  )}
                  {approval.reason && <small>Reason: {approval.reason}</small>}
                </article>
              ))}
            </section>
          </div>

          {run.compensation_required.length > 0 && cancelResult?.run_id !== run.run_id && (
            <section className="panel warning" aria-labelledby="compensation-title">
              <h2 id="compensation-title">Explicit compensation required</h2>
              <p>Cancellation or abandonment does not roll back remote systems. Review each completed effect and perform any declared compensation explicitly.</p>
              <Link className="button recovery-link" href="/recovery">Open recovery console</Link>
              <CompensationList entries={run.compensation_required} />
            </section>
          )}

          <section className="panel" aria-labelledby="events-title">
            <h2 id="events-title">Event timeline</h2>
            <ErrorMessage error={eventError} title="Event timeline" />
            {events.length === 0 ? (!eventError && <p className="empty">No events returned.</p>) : (
              <>
                <div className="run-toolbar timeline-toolbar" aria-label="Event filters">
                  <div className="field">
                    <label htmlFor="event-search">Search events</label>
                    <input id="event-search" type="search" value={eventQuery} onChange={(event) => setEventQuery(event.target.value)} placeholder="Type, event ID, or trace ID" />
                  </div>
                  <div className="field">
                    <label htmlFor="event-type-filter">Event type</label>
                    <select id="event-type-filter" value={eventType} onChange={(event) => setEventType(event.target.value)}>
                      <option value="all">All event types</option>
                      {eventTypes.map((type) => <option key={type} value={type}>{type}</option>)}
                      {eventType !== "all" && !eventTypes.includes(eventType) && <option value={eventType}>{eventType}</option>}
                    </select>
                  </div>
                  <button className="button quiet clear-filters" type="button" onClick={() => { setEventQuery(""); setEventType("all"); }} disabled={!eventFiltersActive}>Clear filters</button>
                </div>
                <p className="timeline-count muted small" aria-live="polite">Showing {visibleEvents.length} of {events.length} events · Times shown locally.</p>
                {visibleEvents.length === 0 ? <p className="empty">No events match the current filters.</p> : (
                  <ol className="timeline">
                    {visibleEvents.map((event) => (
                      <li key={event.event_id}>
                        <div className="event-heading"><strong>#{event.seq} {event.type}</strong><time dateTime={event.created_at} title={event.created_at}>{formatTimestamp(event.created_at)}</time></div>
                        <small>Event <code>{event.event_id}</code> · Schema {event.schema_version} · Trace <code>{event.trace_id}</code></small>
                        <details><summary>Event payload</summary><pre>{JSON.stringify(event.payload, null, 2)}</pre></details>
                      </li>
                    ))}
                  </ol>
                )}
              </>
            )}
          </section>
        </div>
      )}
    </>
  );
}
