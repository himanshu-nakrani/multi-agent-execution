"use client";

import Link from "next/link";
import { useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { createRun, newIdempotencyKey } from "@/lib/api";
import { parseJsonObject } from "@/lib/json";
import type { JsonObject, RunAccepted } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { ErrorMessage } from "./ErrorMessage";
import { JsonField } from "./JsonField";

interface KeyState {
  fingerprint: string;
  value: string;
}

export function RunLauncher() {
  const { token } = useToken();
  const [workflowId, setWorkflowId] = useState("");
  const [revision, setRevision] = useState("1");
  const [inputsText, setInputsText] = useState('{\n  "topic": "durable execution"\n}');
  const [error, setError] = useState<unknown>(null);
  const [accepted, setAccepted] = useState<RunAccepted | null>(null);
  const [pending, setPending] = useState(false);
  const keyRef = useRef<KeyState | null>(null);
  const generationRef = useRef(0);

  useEffect(() => {
    generationRef.current += 1;
    keyRef.current = null;
    setAccepted(null);
    setError(null);
    setPending(false);
    return () => {
      generationRef.current += 1;
    };
  }, [token]);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const generation = generationRef.current;
    const isCurrent = () => generationRef.current === generation;
    setError(null);
    setAccepted(null);
    let inputs: JsonObject;
    const parsedRevision = Number(revision);
    if (!workflowId.trim() || !Number.isInteger(parsedRevision) || parsedRevision < 1) {
      setError(new Error("Enter a workflow ID and a positive integer revision"));
      return;
    }
    try {
      inputs = parseJsonObject(inputsText);
    } catch (parseError) {
      setError(parseError);
      return;
    }

    const run = { workflow_id: workflowId.trim(), revision: parsedRevision, inputs };
    const fingerprint = JSON.stringify(run);
    let key = keyRef.current;
    if (key?.fingerprint !== fingerprint) {
      key = { fingerprint, value: newIdempotencyKey() };
      keyRef.current = key;
    }
    const idempotencyKey = key.value;
    setPending(true);
    try {
      const result = await createRun(run, idempotencyKey);
      if (!isCurrent()) return;
      setAccepted(result);
      keyRef.current = null;
    } catch (launchError) {
      if (isCurrent()) setError(launchError);
    } finally {
      if (isCurrent()) setPending(false);
    }
  }

  return (
    <section className="panel" aria-labelledby="launch-title">
      <h2 id="launch-title">Launch a pinned run</h2>
      <p className="muted">Agent revisions and policies are resolved and pinned by the control plane at launch.</p>
      <form onSubmit={submit} className="stack">
        <div className="field">
          <label htmlFor="launch-workflow-id">Workflow ID</label>
          <input id="launch-workflow-id" value={workflowId} onChange={(event) => setWorkflowId(event.target.value)} required />
        </div>
        <div className="field">
          <label htmlFor="launch-revision">Revision</label>
          <input id="launch-revision" type="number" min="1" step="1" value={revision} onChange={(event) => setRevision(event.target.value)} required />
        </div>
        <JsonField id="launch-inputs" label="Inputs JSON" value={inputsText} onChange={setInputsText} rows={8} />
        <button className="button" type="submit" disabled={!token || pending}>
          {pending ? "Launching…" : "Launch run"}
        </button>
        <p className="muted small">Retries of an unchanged submission reuse its Idempotency-Key.</p>
        <ErrorMessage error={error} title="Run launch" />
        {accepted && (
          <div className="success" role="status">
            <p>Run <Link href={`/runs/${encodeURIComponent(accepted.run_id)}`}>{accepted.run_id}</Link> is <strong>{accepted.status}</strong>.</p>
            <details>
              <summary>Pinned agents and policies</summary>
              <pre>{JSON.stringify(accepted.pinned, null, 2)}</pre>
            </details>
          </div>
        )}
      </form>
    </section>
  );
}
