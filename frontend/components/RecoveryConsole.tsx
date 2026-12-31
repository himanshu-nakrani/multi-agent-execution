"use client";

import Link from "next/link";
import { useCallback, useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { getRun, listRuns, newIdempotencyKey, reconcile } from "@/lib/api";
import type { RunView } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { ErrorMessage } from "./ErrorMessage";
import { CompensationList } from "./CompensationList";

function needsRecovery(run: RunView): boolean {
  return run.status === "needs_reconciliation" || run.status === "expired" ||
    run.compensation_required.length > 0 || run.effects.some((effect) => effect.status === "uncertain");
}

function RecoveryCard({ run, onResolved, stale }: { run: RunView; onResolved: () => Promise<void>; stale: boolean }) {
  const candidates = run.effects.filter((effect) => effect.status === "uncertain");
  const [effectKey, setEffectKey] = useState(candidates[0]?.effect_key ?? "");
  const activeEffectKey = candidates.some((effect) => effect.effect_key === effectKey)
    ? effectKey
    : candidates[0]?.effect_key ?? "";

  useEffect(() => {
    if (effectKey !== activeEffectKey) setEffectKey(activeEffectKey);
  }, [activeEffectKey, effectKey]);

  return (
    <article className="panel recovery-card">
      <div className="section-heading">
        <div><h2><Link href={`/runs/${encodeURIComponent(run.run_id)}`}>{run.run_id}</Link></h2><p className="muted">{run.workflow_id} @ {run.workflow_revision}</p></div>
        <span className={`status status-${run.status.replace(/[^a-z0-9_-]/gi, "-")}`}>{run.status}</span>
      </div>
      {run.compensation_required.length > 0 && (
        <div className="warning-message"><strong>Compensation may be required.</strong><CompensationList entries={run.compensation_required} /></div>
      )}
      {candidates.length === 0 ? (
        <p className="empty">No uncertain effect was returned. Inspect the run for expired-approval or compensation details; no reconciliation action is available here.</p>
      ) : (
        <RecoveryForm
          key={`${run.run_id}:${activeEffectKey}`}
          run={run}
          candidates={candidates}
          effectKey={activeEffectKey}
          onEffectKeyChange={setEffectKey}
          onResolved={onResolved}
          stale={stale}
        />
      )}
    </article>
  );
}

function RecoveryForm({
  run,
  candidates,
  effectKey,
  onEffectKeyChange,
  onResolved,
  stale,
}: {
  run: RunView;
  candidates: RunView["effects"];
  effectKey: string;
  onEffectKeyChange: (effectKey: string) => void;
  onResolved: () => Promise<void>;
  stale: boolean;
}) {
  const { token } = useToken();
  const [resolution, setResolution] = useState<"confirmed" | "abandoned">("confirmed");
  const [evidence, setEvidence] = useState("");
  const [reason, setReason] = useState("");
  const [acknowledged, setAcknowledged] = useState(false);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [notice, setNotice] = useState("");
  const keyRef = useRef<{ fingerprint: string; value: string } | null>(null);
  const selectedEffect = candidates.find((effect) => effect.effect_key === effectKey) ?? candidates[0];
  const summaryId = `effect-summary-${run.run_id}`;
  const consequenceId = `consequence-${run.run_id}`;

  useEffect(() => {
    if (stale) {
      setAcknowledged(false);
      setNotice("");
    } else {
      setError(null);
    }
  }, [stale]);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (stale) {
      setError(new Error("Refresh the recovery queue successfully before submitting this snapshot"));
      return;
    }
    if (!token || !effectKey || !acknowledged || pending) return;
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
    <>
      <form onSubmit={submit} className="stack">
        <div className="field">
          <label htmlFor={`effect-${run.run_id}`}>Effect to reconcile</label>
          <select id={`effect-${run.run_id}`} value={effectKey} onChange={(event) => onEffectKeyChange(event.target.value)} aria-describedby={summaryId}>
            {candidates.map((effect) => <option key={effect.effect_key} value={effect.effect_key}>{effect.node_id ?? "node"} · {effect.operation ?? "operation"} · {effect.effect_key}</option>)}
          </select>
        </div>
        <dl className="effect-summary" id={summaryId}>
          <div><dt>Node</dt><dd>{selectedEffect?.node_id ?? "—"}</dd></div>
          <div><dt>Destination</dt><dd>{selectedEffect?.destination ?? "—"}</dd></div>
          <div><dt>Operation</dt><dd>{selectedEffect?.operation ?? "—"}</dd></div>
          <div><dt>Status</dt><dd>{selectedEffect?.status ?? "—"}</dd></div>
          <div><dt>Effect key</dt><dd><code>{selectedEffect?.effect_key ?? effectKey}</code></dd></div>
          <div><dt>Receipt</dt><dd><code>{selectedEffect?.receipt_ref || "—"}</code></dd></div>
        </dl>
        <fieldset className="resolution-picker">
          <legend>Operator resolution</legend>
          <label><input type="radio" name={`resolution-${run.run_id}`} value="confirmed" checked={resolution === "confirmed"} onChange={() => { setResolution("confirmed"); setAcknowledged(false); setError(null); setNotice(""); }} /> Confirm original receipt</label>
          <label><input type="radio" name={`resolution-${run.run_id}`} value="abandoned" checked={resolution === "abandoned"} onChange={() => { setResolution("abandoned"); setAcknowledged(false); setError(null); setNotice(""); }} /> Abandon effect</label>
        </fieldset>
        {resolution === "confirmed" ? (
          <div className="field"><label htmlFor={`evidence-${run.run_id}`}>Destination evidence</label><textarea id={`evidence-${run.run_id}`} value={evidence} onChange={(event) => { setEvidence(event.target.value); setAcknowledged(false); setError(null); setNotice(""); }} rows={3} required placeholder="Receipt reference, query result, or other proof" /></div>
        ) : (
          <div className="field"><label htmlFor={`reason-${run.run_id}`}>Abandonment reason</label><textarea id={`reason-${run.run_id}`} value={reason} onChange={(event) => { setReason(event.target.value); setAcknowledged(false); setError(null); setNotice(""); }} rows={3} required placeholder="Why the effect must not be resumed" /></div>
        )}
        <div className={`consequence ${resolution === "abandoned" ? "warning" : ""}`} id={consequenceId}>
          <h3>Before you {resolution === "confirmed" ? "confirm receipt" : "abandon effect"}: consequences</h3>
          {resolution === "confirmed" ? (
            <p>This records that the <strong>original</strong> external effect completed and resumes the run when allowed. It does not prove the destination by itself and must not be used to justify a second write. Your evidence and actor identity are recorded.</p>
          ) : (
            <p>This marks the effect abandoned and prevents dependent execution from treating it as confirmed. It does <strong>not</strong> delete or roll back a remote side effect; any completed effect may still require explicit manual compensation.</p>
          )}
          <p>Local effect-key uniqueness cannot guarantee exactly one remote write. Only destination deduplication or a queryable receipt can prove that.</p>
        </div>
        <label className="acknowledgement"><input type="checkbox" checked={acknowledged} onChange={(event) => setAcknowledged(event.target.checked)} aria-describedby={`${summaryId} ${consequenceId}`} required /> I reviewed the consequence and evidence for this exact effect.</label>
        <button className={`button ${resolution === "abandoned" ? "danger" : ""}`} type="submit" disabled={!token || pending || !acknowledged || !effectKey || stale}>
          {stale ? "Refresh required" : pending ? "Recording…" : resolution === "confirmed" ? "Confirm receipt and resume" : "Confirm abandonment"}
        </button>
        <p className="muted small">Unchanged retries reuse the same Idempotency-Key.</p>
      </form>
      <ErrorMessage error={error} title="Reconciliation" />
      {notice && <p className="success" role="status">{notice}</p>}
    </>
  );
}

export function RecoveryConsole() {
  const { token, loaded } = useToken();
  const [runs, setRuns] = useState<RunView[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [stale, setStale] = useState(false);
  const [lastSuccess, setLastSuccess] = useState<Date | null>(null);
  const generationRef = useRef(0);
  const abortRef = useRef<AbortController | null>(null);
  const inFlightRef = useRef(false);
  const staleWarningRef = useRef<HTMLParagraphElement | null>(null);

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
      const pageSize = 100;
      const recovered: RunView[] = [];
      const seen = new Set<string>();
      let offset = 0;

      while (isCurrent()) {
        const summaries = await listRuns({ offset, limit: pageSize, signal: controller.signal });
        if (!isCurrent()) return;
        const details = await Promise.all(
          summaries.map((summary) => getRun(summary.run_id, controller.signal)),
        );
        if (!isCurrent()) return;

        for (const run of details) {
          if (seen.has(run.run_id)) continue;
          seen.add(run.run_id);
          if (needsRecovery(run)) recovered.push(run);
        }
        if (summaries.length < pageSize) break;
        offset += summaries.length;
      }

      if (!isCurrent()) return;
      setRuns(recovered);
      setError(null);
      setStale(false);
      setLastSuccess(new Date());
    } catch (loadError) {
      if (isCurrent()) {
        setError(loadError);
        setStale(true);
      }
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
    setStale(false);
    setLastSuccess(null);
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

  useEffect(() => {
    if (stale) staleWarningRef.current?.focus();
  }, [stale]);

  return (
    <section aria-labelledby="recovery-list-title">
      <div className="section-heading">
        <div><h2 id="recovery-list-title">Recovery queue</h2><p className="muted">Runs needing reconciliation, expired runs, and runs with compensation requirements. Refreshes every 5 seconds.</p>{lastSuccess && <p className="muted small">Last successful refresh: <time dateTime={lastSuccess.toISOString()}>{lastSuccess.toLocaleTimeString()}</time></p>}</div>
        <button className="button secondary" type="button" onClick={() => void load()} disabled={!loaded || !token || loading}>{loading ? "Refreshing…" : "Refresh"}</button>
      </div>
      {!loaded && <p className="empty panel" role="status">Restoring browser token…</p>}
      {loaded && !token && <p className="empty panel">Save an operator bearer token to load the recovery queue.</p>}
      <ErrorMessage error={error} title="Recovery queue" />
      {stale && runs.length > 0 && <p ref={staleWarningRef} tabIndex={-1} className="warning-message">The queue could not be refreshed. These cards are a stale snapshot; reconciliation is disabled until a refresh succeeds.</p>}
      {loaded && token && !loading && runs.length === 0 && !error && <p className="empty panel">No runs currently need operator recovery.</p>}
      <div className="stack">{runs.map((run) => <RecoveryCard key={run.run_id} run={run} onResolved={load} stale={stale} />)}</div>
    </section>
  );
}
