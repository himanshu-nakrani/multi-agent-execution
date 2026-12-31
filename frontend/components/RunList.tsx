"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import { listRuns } from "@/lib/api";
import { formatStatus, formatTimestamp } from "@/lib/format";
import type { RunSummary } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { ErrorMessage } from "./ErrorMessage";

const PAGE_SIZE = 25;

const ATTENTION_RUN_STATES: Record<string, true> = {
  waiting_for_approval: true,
  needs_reconciliation: true,
  expired: true,
  failed: true,
};

export function RunList() {
  const { token, loaded } = useToken();
  const [runs, setRuns] = useState<RunSummary[]>([]);
  const [query, setQuery] = useState("");
  const [statusFilter, setStatusFilter] = useState("all");
  const [error, setError] = useState<unknown>(null);
  const [loading, setLoading] = useState(false);
  const [loadingOlder, setLoadingOlder] = useState(false);
  const [hasMore, setHasMore] = useState(false);
  const generationRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);
  const inFlightRef = useRef(false);
  const runsRef = useRef<RunSummary[]>([]);
  const expandedRef = useRef(false);

  const load = useCallback(async (older = false) => {
    const generation = ++generationRef.current;
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;
    const isCurrent = () => generationRef.current === generation && !controller.signal.aborted;

    if (!token) {
      if (isCurrent()) {
        inFlightRef.current = false;
        runsRef.current = [];
        expandedRef.current = false;
        setRuns([]);
        setHasMore(false);
        setError(null);
        setLoading(false);
        setLoadingOlder(false);
      }
      return;
    }

    if (isCurrent()) {
      inFlightRef.current = true;
      setLoading(true);
      setLoadingOlder(older);
      setError(null);
    }
    try {
      const offset = older ? runsRef.current.length : 0;
      const nextRuns = await listRuns({ offset, limit: PAGE_SIZE, signal: controller.signal });
      if (!isCurrent()) return;
      const combined = older ? [...runsRef.current, ...nextRuns] : nextRuns;
      const deduplicated = [...new Map(combined.map((run) => [run.run_id, run])).values()];
      runsRef.current = deduplicated;
      expandedRef.current = deduplicated.length > PAGE_SIZE;
      setRuns(deduplicated);
      setHasMore(nextRuns.length === PAGE_SIZE);
      setError(null);
    } catch (loadError) {
      if (isCurrent()) setError(loadError);
    } finally {
      if (isCurrent()) {
        inFlightRef.current = false;
        setLoading(false);
        setLoadingOlder(false);
      }
    }
  }, [token]);

  useEffect(() => {
    inFlightRef.current = false;
    runsRef.current = [];
    expandedRef.current = false;
    setRuns([]);
    setQuery("");
    setStatusFilter("all");
    setError(null);
    setLoading(false);
    setLoadingOlder(false);
    setHasMore(false);
    void load(false);
    if (!token) return;
    const interval = window.setInterval(() => {
      if (inFlightRef.current || expandedRef.current) return;
      void load(false);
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
          <p className="muted">{PAGE_SIZE} runs per page, tenant-scoped on the server. Refreshes every 5 seconds.</p>
        </div>
        <button className="button secondary" type="button" onClick={() => void load(false)} disabled={!loaded || !token || loading}>
          {loading && !loadingOlder ? "Refreshing…" : runs.length > PAGE_SIZE ? "Refresh latest" : "Refresh"}
        </button>
      </div>
      {runs.length > PAGE_SIZE && <p className="pagination-note muted small">Automatic refresh is paused while older pages are loaded. Choose “Refresh latest” to return to the newest page.</p>}
      {!loaded && <p className="empty" role="status">Restoring browser token…</p>}
      {loaded && !token && <p className="empty">Save a bearer token to list runs.</p>}
      <ErrorMessage error={error} title="Run list" />
      {loaded && token && loading && runs.length === 0 && <p className="empty" role="status">Loading runs…</p>}
      {loaded && token && !loading && runs.length === 0 && !error && <p className="empty">No runs returned for this identity. Register a workflow and launch the first run below.</p>}
      {runs.length > 0 && (
        <>
          <div className="run-summary" aria-label="Run summary">
            <span className="summary-chip"><strong>{runs.length}</strong> loaded</span>
            <span className={`summary-chip ${attentionCount > 0 ? "attention" : ""}`} title="Attention count covers loaded runs only"><strong>{attentionCount}</strong> need attention</span>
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
                {statuses.map((status) => <option key={status} value={status}>{formatStatus(status)}</option>)}
                {statusFilter !== "all" && statusFilter !== "attention" && !statuses.includes(statusFilter) && <option value={statusFilter}>{formatStatus(statusFilter)}</option>}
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
                        <td><span className={`status status-${run.status.replace(/[^a-z0-9_-]/gi, "-")}`}>{formatStatus(run.status)}</span></td>
                        <td>{timestamp ? <time dateTime={timestamp} title={run.created_at ? `Created ${formatTimestamp(run.created_at)}` : undefined}>{formatTimestamp(timestamp)}</time> : "—"}</td>
                        <td><Link className="button secondary table-action" href={`/runs/${encodeURIComponent(run.run_id)}`} aria-label={`Inspect run ${run.run_id}`}>Inspect</Link></td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>
          )}
          {hasMore && (
            <div className="pagination-actions">
              <button className="button secondary" type="button" onClick={() => void load(true)} disabled={loading}>
                {loadingOlder ? "Loading older runs…" : "Load older runs"}
              </button>
              <span className="muted small">{runs.length} loaded</span>
            </div>
          )}
          {!hasMore && runs.length > PAGE_SIZE && <p className="pagination-note muted small">End of loaded run history.</p>}
        </>
      )}
    </section>
  );
}
