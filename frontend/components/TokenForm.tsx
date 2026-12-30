"use client";

import { useEffect, useState } from "react";
import type { FormEvent } from "react";
import { API_BASE } from "@/lib/api";
import { useToken } from "./TokenProvider";

const DEMO_TOKENS = [
  "demo-author-a",
  "demo-operator-a",
  "demo-reviewer-a",
  "demo-author-b",
  "demo-operator-b",
  "demo-reviewer-b",
];

export function TokenForm() {
  const { token, loaded, saveToken, clearToken } = useToken();
  const [draft, setDraft] = useState("");
  const [error, setError] = useState("");

  useEffect(() => setDraft(token), [token]);

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const value = draft.trim();
    if (!value) {
      setError("Enter a demo bearer token");
      return;
    }
    saveToken(value);
    setError("");
  }

  return (
    <div className="token-panel">
      <form onSubmit={submit} className="token-form">
        <label htmlFor="demo-token">Demo bearer token</label>
        <div className="token-row">
          <input
            id="demo-token"
            type="password"
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
            autoComplete="off"
            spellCheck={false}
            placeholder="demo-author-a"
            aria-describedby="token-help"
          />
          <button type="submit" className="button secondary">Save token</button>
          {token && <button type="button" className="button quiet" onClick={clearToken}>Clear</button>}
        </div>
      </form>
      <div id="token-help" className="token-help">
        <span role="status">
          {!loaded ? "Loading browser token…" : token ? "Token loaded from this browser only." : "Token required for API requests."}
        </span>{" "}
        API: <code>{API_BASE}</code>
      </div>
      <label className="demo-picker">
        Fill a demo identity{" "}
        <select value="" onChange={(event) => event.target.value && setDraft(event.target.value)}>
          <option value="">Choose token…</option>
          {DEMO_TOKENS.map((demoToken) => <option key={demoToken} value={demoToken}>{demoToken}</option>)}
        </select>
      </label>
      {error && <p className="inline-error" role="alert">{error}</p>}
    </div>
  );
}
