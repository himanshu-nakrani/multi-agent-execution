"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import { listRuns } from "@/lib/api";
import type { RunSummary } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { ErrorMessage } from "./ErrorMessage";

export function RunList() {
  const { token } = useToken();
  const [runs, setRuns] = useState<RunSummary[]>([]);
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

  return (
    <section className="panel" aria-labelledby="runs-title">
      <div className="section-heading">
        <div>
          <h2 id="runs-title">Runs</h2>
          <p className="muted">Tenant-scoped on the server. Refreshes every 5 seconds.</p>
        </div>
        <button className="button secondary" type="button" onClick={() => void load()} disabled={!token || loading}>
          {loading ? "Refreshing…" : "Refresh"}
        </button>
      </div>
      {!token && <p className="empty">Save a bearer token to list runs.</p>}
      <ErrorMessage error={error} title="Run list" />
      {token && !loading && runs.length === 0 && !error && <p className="empty">No runs returned for this identity.</p>}
      {runs.length > 0 && (
        <div className="table-wrap">
          <table>
            <caption className="sr-only">Runs visible to the current tenant</caption>
            <thead><tr><th scope="col">Run</th><th scope="col">Workflow</th><th scope="col">Status</th><th scope="col">Cost spent</th><th scope="col">Projection lag</th></tr></thead>
            <tbody>
              {runs.map((run) => (
                <tr key={run.run_id}>
                  <td><Link href={`/runs/${encodeURIComponent(run.run_id)}`}>{run.run_id}</Link></td>
                  <td>{run.workflow_id ?? "—"}{run.workflow_revision ? ` @ ${run.workflow_revision}` : ""}</td>
                  <td><span className={`status status-${run.status.replace(/[^a-z0-9_-]/gi, "-")}`}>{run.status}</span></td>
                  <td>{run.cost ? `$${run.cost.spent_usd.toFixed(4)} / $${run.cost.reserved_usd.toFixed(2)}` : "—"}</td>
                  <td>{run.projection ? `${run.projection.lag_ms} ms` : "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
