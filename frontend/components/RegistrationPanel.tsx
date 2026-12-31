"use client";

import { useEffect, useRef, useState } from "react";
import type { FormEvent } from "react";
import { registerAgent, registerWorkflow } from "@/lib/api";
import { parseJsonObject } from "@/lib/json";
import type { AgentReceipt, WorkflowReceipt } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { ErrorMessage } from "./ErrorMessage";
import { JsonField } from "./JsonField";

const AGENT_EXAMPLE = JSON.stringify({
  id: "researcher",
  revision: 1,
  input_schema: {
    type: "object",
    properties: { topic: { type: "string" } },
    required: ["topic"],
  },
  output_schema: {
    type: "object",
    properties: { findings: { type: "string" } },
    required: ["findings"],
  },
  tool_allowlist: ["mcp:search"],
  resource_limits: {
    estimated_cost_usd: 0.01,
    max_wall_clock_s: 60,
    model: "mock",
    tokens_in: 100,
    tokens_out: 100,
  },
  model_policy: {},
}, null, 2);

const WORKFLOW_EXAMPLE = JSON.stringify({
  name: "research-review",
  nodes: [
    { id: "research", agent: "researcher@1", tools: ["mcp:search"] },
    { id: "review", type: "approval", depends_on: ["research"] },
  ],
  limits: { max_cost_usd: 2.5, max_wall_clock_s: 90000 },
}, null, 2);

export function RegistrationPanel() {
  const { token } = useToken();
  const [agentText, setAgentText] = useState(AGENT_EXAMPLE);
  const [workflowText, setWorkflowText] = useState(WORKFLOW_EXAMPLE);
  const [agentError, setAgentError] = useState<unknown>(null);
  const [workflowError, setWorkflowError] = useState<unknown>(null);
  const [agentReceipt, setAgentReceipt] = useState<AgentReceipt | null>(null);
  const [workflowReceipt, setWorkflowReceipt] = useState<WorkflowReceipt | null>(null);
  const [pending, setPending] = useState<"agent" | "workflow" | null>(null);
  const generationRef = useRef(0);

  useEffect(() => {
    generationRef.current += 1;
    setAgentError(null);
    setWorkflowError(null);
    setAgentReceipt(null);
    setWorkflowReceipt(null);
    setPending(null);
    return () => {
      generationRef.current += 1;
    };
  }, [token]);

  async function submitAgent(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const generation = generationRef.current;
    const isCurrent = () => generationRef.current === generation;
    setAgentError(null);
    setAgentReceipt(null);
    let registration;
    try {
      registration = parseJsonObject(agentText);
    } catch (error) {
      setAgentError(error);
      return;
    }
    setPending("agent");
    try {
      const receipt = await registerAgent(registration);
      if (isCurrent()) setAgentReceipt(receipt);
    } catch (error) {
      if (isCurrent()) setAgentError(error);
    } finally {
      if (isCurrent()) setPending(null);
    }
  }

  async function submitWorkflow(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const generation = generationRef.current;
    const isCurrent = () => generationRef.current === generation;
    setWorkflowError(null);
    setWorkflowReceipt(null);
    let registration;
    try {
      registration = parseJsonObject(workflowText);
    } catch (error) {
      setWorkflowError(error);
      return;
    }
    setPending("workflow");
    try {
      const receipt = await registerWorkflow(registration);
      if (isCurrent()) setWorkflowReceipt(receipt);
    } catch (error) {
      if (isCurrent()) setWorkflowError(error);
    } finally {
      if (isCurrent()) setPending(null);
    }
  }

  return (
    <section className="panel registration-panel" aria-labelledby="registration-title">
      <h2 id="registration-title">Register immutable definitions</h2>
      <p className="muted">The API validates schemas, graph edges, tools, and limits. Registration errors appear below each document.</p>
      <div className="registration-grid">
        <form onSubmit={submitAgent} className="stack">
          <h3>Agent JSON</h3>
          <JsonField
            id="agent-registration"
            label="Agent definition"
            value={agentText}
            onChange={setAgentText}
            rows={20}
            hint="Schemas are JSON Schema. Tools must be allowlisted."
          />
          <button className="button" disabled={!token || pending !== null} type="submit">
            {pending === "agent" ? "Registering…" : "Register agent"}
          </button>
          <ErrorMessage error={agentError} title="Agent registration" />
          {agentReceipt && (
            <p className="success" role="status">
              Registered <code>{agentReceipt.id}</code> revision <strong>{agentReceipt.revision}</strong>. This revision is immutable.
            </p>
          )}
        </form>
        <form onSubmit={submitWorkflow} className="stack">
          <h3>Workflow JSON</h3>
          <JsonField
            id="workflow-registration"
            label="Workflow definition"
            value={workflowText}
            onChange={setWorkflowText}
            rows={20}
            hint="Use agent@revision references and explicit depends_on edges."
          />
          <button className="button" disabled={!token || pending !== null} type="submit">
            {pending === "workflow" ? "Validating…" : "Validate & register workflow"}
          </button>
          <ErrorMessage error={workflowError} title="Workflow validation" />
          {workflowReceipt && (
            <div className="success" role="status">
              <p>Registered <code>{workflowReceipt.id}</code> revision <strong>{workflowReceipt.revision}</strong>.</p>
              <small>Graph hash: <code>{workflowReceipt.graph_hash}</code></small>
            </div>
          )}
        </form>
      </div>
    </section>
  );
}
