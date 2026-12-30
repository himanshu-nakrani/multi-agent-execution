"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { getRun, listRuns, newIdempotencyKey, reconcile } from "@/lib/api";
import type { RunView } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { ErrorMessage } from "./ErrorMessage";

function needsRecovery(run: RunView): boolean {
  return run.status === "needs_reconciliation" || run.status === "expired" ||
    run.compensation_required.length > 0 || run.effects.some((effect) => effect.status === "uncertain");
}

function RecoveryCard({ run, onResolved }: { run: RunView; onResolved: () => Promise<void> }) {
  const { token } = useToken();
  const candidates = run.effects.filter((effect) => effect.status === "uncertain" || effect.status === "intended");
  const [effectKey, setEffectKey] = useState(candidates[0]?.effect_key ?? "");
  const [resolution, setResolution] = useState<"confirmed" | "abandoned">("confirmed");
  const [evidence, setEvidence] = useState("");
  const [reason, setReason] = useState("");
  const [acknowledged, setAcknowledged] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const keyRef = useRef<{ fingerprint: string; value: string } | null>(null);

  useEffect(() => {
    if (!candidates.some((effect) => effect.effect_key === effectKey)) {
      setEffectKey(candidates[0]?.effect_key ?? "");
    }
  }, [run.effects, effectKey]); // eslint-disable-line react-hooks/exhaustive-deps

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!effectKey || !acknowledged) return;
    if (resolution === "confirmed" && !evidence.trim()) {
      setError(new Error("Evidence is required to confirm the original external effect"));
      return;
    }
    if (resolution === "abandoned" && !reason.trim()) {
      setError(new Error("A reason is required to abandon the external effect"));
      return;
    }
    const operation = {
      effect_key: effectKey,
      resolution,
      evidence: resolution === "confirmed" ? evidence.trim() : null,
      reason: resolution === "abandoned" ? reason.trim() : null,
    };
    const fingerprint = JSON.stringify({ runId: run.run_id, ...operation });
    let key = keyRef.current;
    if (key?.fingerprint !== fingerprint) {
      key = { fingerprint, value: newIdempotencyKey() };
      keyRef.current = key;
    }
    setPending(true);
    setError(null);
    setNotice("");
    try {
      await reconcile(run.run_id, operation, key.value);
      setNotice(`Reconciliation ${resolution} recorded for ${effectKey}.`);
      setAcknowledged(false);
      await onResolved();
    } catch (reconciliationError) {
      setError(reconciliationError);
    } finally {
      setPending(false);
    }
  }

  return (
    <article className="panel recovery-card">
      <div className="section-heading">
        <div><h2><Link href={`/runs/${encodeURIComponent(run.run_id)}`}>{run.run_id}</Link></h2><p className="muted">{run.workflow_id} @ {run.workflow_revision}</p></div>
        <span className={`status status-${run.status.replace(/[^a-z0-9_-]/gi, "-")}`}>{run.status}</span>
      </div>
      {run.compensation_required.length > 0 && (
        <div className="warning-message"><strong>Compensation may be required.</strong><pre>{JSON.stringify(run.compensation_required, null, 2)}</pre></div>
      )}
      {candidates.length === 0 ? (
        <p className="empty">No uncertain effect was returned. Inspect the run for expired-approval or compensation details; no reconciliation action is available here.</p>
      ) : (
        <form onSubmit={submit} className="stack">
          <div className="field">
            <label htmlFor={`effect-${run.run_id}`}>Effect to reconcile</label>
            <select id={`effect-${run.run_id}`} value={effectKey} onChange={(event) => { setEffectKey(event.target.value); setAcknowledged(false); }}>
              {candidates.map((effect) => <option key={effect.effect_key} value={effect.effect_key}>{effect.node_id ?? "node"} · {effect.status} · {effect.effect_key}</option>)}
            </select>
          </div>
          <fieldset className="resolution-picker">
            <legend>Operator resolution</legend>
            <label><input type="radio" name={`resolution-${run.run_id}`} value="confirmed" checked={resolution === "confirmed"} onChange={() => { setResolution("confirmed"); setAcknowledged(false); }} /> Confirm original receipt</label>
            <label><input type="radio" name={`resolution-${run.run_id}`} value="abandoned" checked={resolution === "abandoned"} onChange={() => { setResolution("abandoned"); setAcknowledged(false); }} /> Abandon effect</label>
          </fieldset>
          {resolution === "confirmed" ? (
            <div className="field"><label htmlFor={`evidence-${run.run_id}`}>Destination evidence</label><textarea id={`evidence-${run.run_id}`} value={evidence} onChange={(event) => setEvidence(event.target.value)} rows={3} required placeholder="Receipt reference, query result, or other proof" /></div>
          ) : (
            <div className="field"><label htmlFor={`reason-${run.run_id}`}>Abandonment reason</label><textarea id={`reason-${run.run_id}`} value={reason} onChange={(event) => setReason(event.target.value)} rows={3} required placeholder="Why the effect must not be resumed" /></div>
          )}
          <div className={`consequence ${resolution === "abandoned" ? "warning" : ""}`}>
            <h3>Before you confirm: consequences</h3>
            {resolution === "confirmed" ? (
              <p>This records that the <strong>original</strong> external effect completed and resumes the run when allowed. It does not prove the destination by itself and must not be used to justify a second write. Your evidence and actor identity are recorded.</p>
            ) : (
              <p>This marks the effect abandoned and prevents dependent execution from treating it as confirmed. It does <strong>not</strong> delete or roll back a remote side effect; any completed effect may still require explicit manual compensation.</p>
            )}
            <p>Local effect-key uniqueness cannot guarantee exactly one remote write. Only destination deduplication or a queryable receipt can prove that.</p>
          </div>
          <label className="acknowledgement"><input type="checkbox" checked={acknowledged} onChange={(event) => setAcknowledged(event.target.checked)} required /> I reviewed the consequence and evidence for this exact effect.</label>
          <button className={`button ${resolution === "abandoned" ? "danger" : ""}`} type="submit" disabled={!token || pending || !acknowledged || !effectKey}>
            {pending ? "Recording…" : resolution === "confirmed" ? "Confirm receipt and resume" : "Confirm abandonment"}
          </button>
          <p className="muted small">Unchanged retries reuse the same Idempotency-Key.</p>
        </form>
      )}
      <ErrorMessage error={error} title="Reconciliation" />
      {notice && <p className="success" role="status">{notice}</p>}
    </article>
  );
}

export function RecoveryConsole() {
  const { token } = useToken();
  const [runs, setRuns] = useState<RunView[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<unknown>(null);

  const load = useCallback(async () => {
    if (!token) {
      setRuns([]);
      return;
    }
    setLoading(true);
    try {
      const summaries = await listRuns();
      const details = await Promise.all(summaries.map((summary) => getRun(summary.run_id)));
      setRuns(details.filter(needsRecovery));
      setError(null);
    } catch (loadError) {
      setError(loadError);
    } finally {
      setLoading(false);
    }
  }, [token]);

  useEffect(() => {
    void load();
    if (!token) return;
    const interval = window.setInterval(() => void load(), 5000);
    return () => window.clearInterval(interval);
  }, [load, token]);

  return (
    <section aria-labelledby="recovery-list-title">
      <div className="section-heading">
        <div><h2 id="recovery-list-title">Recovery queue</h2><p className="muted">Runs needing reconciliation, expired runs, and runs with compensation requirements. Refreshes every 5 seconds.</p></div>
        <button className="button secondary" type="button" onClick={() => void load()} disabled={!token || loading}>{loading ? "Refreshing…" : "Refresh"}</button>
      </div>
      {!token && <p className="empty panel">Save an operator bearer token to load the recovery queue.</p>}
      <ErrorMessage error={error} title="Recovery queue" />
      {token && !loading && runs.length === 0 && !error && <p className="empty panel">No runs currently need operator recovery.</p>}
      <div className="stack">{runs.map((run) => <RecoveryCard key={run.run_id} run={run} onResolved={load} />)}</div>
    </section>
  );
}
