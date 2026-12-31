"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import { listRuns } from "@/lib/api";
import type { RunSummary } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { ErrorMessage } from "./ErrorMessage";

const ATTENTION_RUN_STATES: Record<string, true> = {
  waiting_for_approval: true,
  needs_reconciliation: true,
  expired: true,
  failed: true,
};

function formatTimestamp(value: string | undefined): string {
  if (!value) return "—";
  const date = new Date(value);
  return Number.isNaN(date.getTime()) ? value : date.toLocaleString();
}

export function RunList() {
  const { token, loaded } = useToken();
  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [query, setQuery] = useState("");
  const [statusFilter, setStatusFilter] = useState("all");
  const [error, setError] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const generationRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);
  const inFlightRef = useRef(false);

  const load = useCallback(async () => {
    const generation = ++generationRef.current;
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;
    const isCurrent = () => generationRef.current === generation && !controller.signal.aborted;

    if (!token) {
      if (isCurrent()) {
        inFlightRef.current = false;
        setRuns([]);
        setError(null);
        setLoading(false);
      }
      return;
    }

    if (isCurrent()) {
      inFlightRef.current = true;
      setLoading(true);
      setError(null);
    }
    try {
      const nextRuns = await listRuns({ limit: 100, signal: controller.signal });
      if (!isCurrent()) return;
      setRuns(nextRuns);
      setError(null);
    } catch (loadError) {
      if (isCurrent()) setError(loadError);
    } finally {
      if (isCurrent()) {
        inFlightRef.current = false;
        setLoading(false);
      }
    }
  }, [token]);

  useEffect(() => {
    inFlightRef.current = false;
    setRuns([]);
    setQuery("");
    setStatusFilter("all");
    setError(null);
    setLoading(false);
    void load();
    if (!token) return;
    const interval = window.setInterval(() => {
      if (inFlightRef.current) return;
      void load();
    }, 5000);
    return () => {
      generationRef.current += 1;
      inFlightRef.current = false;
      abortRef.current?.abort();
      abortRef.current = null;
      window.clearInterval(interval);
    };
  }, [load, token]);

  const attentionCount = runs.filter((run) => ATTENTION_RUN_STATES[run.status]).length;
  const statuses = [...new Set(runs.map((run) => run.status))].sort();
  const normalizedQuery = query.trim().toLowerCase();
  const filtersActive = normalizedQuery.length > 0 || statusFilter !== "all";
  const visibleRuns = runs.filter((run) => {
    const matchesQuery = !normalizedQuery || [run.run_id, run.workflow_id, run.parent_run_id]
      .some((value) => value?.toLowerCase().includes(normalizedQuery));
    const matchesStatus = statusFilter === "all" ||
      (statusFilter === "attention" ? Boolean(ATTENTION_RUN_STATES[run.status]) : run.status === statusFilter);
    return matchesQuery && matchesStatus;
  });

  return (
    <section className="panel" id="runs" aria-labelledby="runs-title">
      <div className="section-heading">
        <div>
          <h2 id="runs-title">Workflow runs</h2>
          <p className="muted">Up to 100 newest runs, tenant-scoped on the server. Refreshes every 5 seconds.</p>
        </div>
        <button className="button secondary" type="button" onClick={() => void load()} disabled={!loaded || !token || loading}>
          {loading ? "Refreshing…" : "Refresh"}
        </button>
      </div>
      {!loaded && <p className="empty" role="status">Restoring browser token…</p>}
      {loaded && !token && <p className="empty">Save a bearer token to list runs.</p>}
      <ErrorMessage error={error} title="Run list" />
      {loaded && token && loading && runs.length === 0 && <p className="empty" role="status">Loading runs…</p>}
      {loaded && token && !loading && runs.length === 0 && !error && <p className="empty">No runs returned for this identity. Register a workflow and launch the first run below.</p>}
      {runs.length > 0 && (
        <>
          <div className="run-summary" aria-label="Run summary">
            <span className="summary-chip"><strong>{runs.length}</strong> total</span>
            <span className={`summary-chip ${attentionCount > 0 ? "attention" : ""}`}><strong>{attentionCount}</strong> need attention</span>
            <span className="summary-chip" aria-live="polite"><strong>{visibleRuns.length}</strong> shown</span>
          </div>
          <div className="run-toolbar" aria-label="Run filters">
            <div className="field run-search">
              <label htmlFor="run-search">Search runs</label>
              <input id="run-search" type="search" value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Run, workflow, or parent ID" />
            </div>
            <div className="field">
              <label htmlFor="run-status-filter">Status</label>
              <select id="run-status-filter" value={statusFilter} onChange={(event) => setStatusFilter(event.target.value)}>
                <option value="all">All statuses</option>
                <option value="attention">Needs attention</option>
                {statuses.map((status) => <option key={status} value={status}>{status.replaceAll("_", " ")}</option>)}
                {statusFilter !== "all" && statusFilter !== "attention" && !statuses.includes(statusFilter) && <option value={statusFilter}>{statusFilter.replaceAll("_", " ")}</option>}
              </select>
            </div>
            <button className="button quiet clear-filters" type="button" onClick={() => { setQuery(""); setStatusFilter("all"); }} disabled={!filtersActive}>Clear filters</button>
          </div>
          {visibleRuns.length === 0 ? <p className="empty">No runs match the current filters.</p> : (
            <div className="table-wrap" tabIndex={0} role="region" aria-label="Run results; scroll horizontally on small screens">
              <table>
                <caption className="sr-only">Run identity, workflow, status, local update time, and inspection action</caption>
                <thead><tr><th scope="col">Run</th><th scope="col">Workflow</th><th scope="col">Status</th><th scope="col">Updated (local)</th><th scope="col">Action</th></tr></thead>
                <tbody>
                  {visibleRuns.map((run) => {
                    const timestamp = run.updated_at ?? run.created_at;
                    return (
                      <tr key={run.run_id}>
                        <td><code className="compact-id" title={run.run_id}>{run.run_id}</code></td>
                        <td>
                          <code className="compact-id workflow-id" title={run.workflow_id}>{run.workflow_id ?? "—"}</code>
                          {run.workflow_revision ? <small>Revision {run.workflow_revision}</small> : null}
                          {run.parent_run_id && <small className="parent-run" title={run.parent_run_id}>↳ Rerun of {run.parent_run_id}</small>}
                        </td>
                        <td><span className={`status status-${run.status.replace(/[^a-z0-9_-]/gi, "-")}`}>{run.status.replaceAll("_", " ")}</span></td>
                        <td>{timestamp ? <time dateTime={timestamp} title={run.created_at ? `Created ${formatTimestamp(run.created_at)}` : undefined}>{formatTimestamp(timestamp)}</time> : "—"}</td>
                        <td><Link className="button secondary table-action" href={`/runs/${encodeURIComponent(run.run_id)}`} aria-label={`Inspect run ${run.run_id}`}>Inspect</Link></td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
        </>
      )}
    </section>
  );
}
