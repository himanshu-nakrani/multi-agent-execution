import { beforeEach, describe, expect, it, vi } from "vitest";
import { ApiError, readToken, registerAgent, registerWorkflow } from "@/lib/api";
import type * as ApiModule from "@/lib/api";
import type { AgentReceipt, WorkflowReceipt } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { RegistrationPanel } from "./RegistrationPanel";
import {
  click,
  flush,
  renderWithToken,
  setValue,
  submit,
  waitFor,
} from "../test/react";
import { deferred } from "../test/helpers";

vi.mock("@/lib/api", async (importOriginal) => {
  const actual = await importOriginal<typeof ApiModule>();
  return {
    ...actual,
    registerAgent: vi.fn(),
    registerWorkflow: vi.fn(),
  };
});

const registerAgentMock = vi.mocked(registerAgent);
const registerWorkflowMock = vi.mocked(registerWorkflow);

type RegistrationKind = "agent" | "workflow";

const agentReceipt: AgentReceipt = { id: "researcher", revision: 3 };
const workflowReceipt: WorkflowReceipt = {
  id: "research-review",
  revision: 2,
  graph_hash: "hash-1",
};

function TokenSwitch() {
  const { saveToken } = useToken();
  return (
    <button id="switch-token" type="button" onClick={() => saveToken("second-token")}>
      Switch token
    </button>
  );
}

function renderPanel() {
  return renderWithToken(
    <>
      <TokenSwitch />
      <RegistrationPanel />
    </>,
    "first-token",
  );
}

function registrationForm(container: HTMLElement, kind: RegistrationKind): HTMLFormElement {
  return container.querySelectorAll<HTMLFormElement>("form")[kind === "agent" ? 0 : 1];
}

function registrationButton(container: HTMLElement, kind: RegistrationKind): HTMLButtonElement {
  return registrationForm(container, kind).querySelector<HTMLButtonElement>(
    'button[type="submit"]',
  )!;
}

function setRegistration(container: HTMLElement, kind: RegistrationKind, text: string) {
  setValue(
    container.querySelector<HTMLTextAreaElement>(`#${kind}-registration`)!,
    text,
  );
}

beforeEach(() => {
  registerAgentMock.mockReset();
  registerWorkflowMock.mockReset();
  window.localStorage.clear();
});

describe("P0 registration identity and duplicate suppression", () => {
  it("suppresses duplicate and concurrent registrations while one is pending", async () => {
    const pending = deferred<AgentReceipt>();
    registerAgentMock.mockReturnValue(pending.promise);
    const { container } = renderPanel();

    await submit(registrationForm(container, "agent"));

    expect(registrationButton(container, "agent").disabled).toBe(true);
    expect(registrationButton(container, "workflow").disabled).toBe(true);
    click(registrationButton(container, "agent"));
    click(registrationButton(container, "workflow"));
    expect(registerAgentMock).toHaveBeenCalledTimes(1);
    expect(registerWorkflowMock).not.toHaveBeenCalled();

    pending.resolve(agentReceipt);
    await flush();
    expect(registrationButton(container, "agent").disabled).toBe(false);
    expect(registrationButton(container, "workflow").disabled).toBe(false);
    expect(
      registrationForm(container, "agent").querySelector('[role="status"]')?.textContent,
    ).toContain("researcher");
  });

  it("clears agent and workflow receipts when the token changes", async () => {
    registerAgentMock.mockResolvedValue(agentReceipt);
    registerWorkflowMock.mockResolvedValue(workflowReceipt);
    const { container } = renderPanel();
    await submit(registrationForm(container, "agent"));
    await submit(registrationForm(container, "workflow"));
    await waitFor(() => {
      expect(
        registrationForm(container, "agent").querySelector('[role="status"]'),
      ).not.toBeNull();
      expect(
        registrationForm(container, "workflow").querySelector('[role="status"]'),
      ).not.toBeNull();
    });

    click(container.querySelector("#switch-token")!);

    expect(registrationForm(container, "agent").querySelector('[role="status"]')).toBeNull();
    expect(registrationForm(container, "workflow").querySelector('[role="status"]')).toBeNull();
    expect(registrationForm(container, "agent").querySelector('[role="alert"]')).toBeNull();
    expect(registrationForm(container, "workflow").querySelector('[role="alert"]')).toBeNull();
    expect(readToken()).toBe("second-token");
  });

  it("isolates a late agent receipt from a new workflow pending under the next token", async () => {
    const staleAgent = deferred<AgentReceipt>();
    const currentWorkflow = deferred<WorkflowReceipt>();
    registerAgentMock.mockReturnValueOnce(staleAgent.promise);
    registerWorkflowMock.mockReturnValueOnce(currentWorkflow.promise);
    const { container } = renderPanel();
    await submit(registrationForm(container, "agent"));

    click(container.querySelector("#switch-token")!);
    await submit(registrationForm(container, "workflow"));
    expect(registrationButton(container, "workflow").disabled).toBe(true);

    staleAgent.resolve({ id: "stale-agent", revision: 99 });
    await flush();

    expect(registrationForm(container, "agent").querySelector('[role="status"]')).toBeNull();
    expect(registrationForm(container, "agent").querySelector('[role="alert"]')).toBeNull();
    expect(registrationButton(container, "workflow").disabled).toBe(true);
    expect(registrationButton(container, "workflow").textContent).toBe("Validating…");

    currentWorkflow.resolve({ ...workflowReceipt, id: "current-workflow" });
    await flush();
    await waitFor(() =>
      expect(
        registrationForm(container, "workflow").querySelector('[role="status"]')?.textContent,
      ).toContain("current-workflow"),
    );
    expect(container.textContent).not.toContain("stale-agent");
  });

  it("isolates a late workflow error from a new agent pending under the next token", async () => {
    const staleWorkflow = deferred<WorkflowReceipt>();
    const currentAgent = deferred<AgentReceipt>();
    registerWorkflowMock.mockReturnValueOnce(staleWorkflow.promise);
    registerAgentMock.mockReturnValueOnce(currentAgent.promise);
    const { container } = renderPanel();
    await submit(registrationForm(container, "workflow"));

    click(container.querySelector("#switch-token")!);
    await submit(registrationForm(container, "agent"));
    expect(registrationButton(container, "agent").disabled).toBe(true);

    staleWorkflow.reject(new Error("stale workflow failure"));
    await flush();

    expect(registrationForm(container, "workflow").querySelector('[role="alert"]')).toBeNull();
    expect(registrationForm(container, "workflow").querySelector('[role="status"]')).toBeNull();
    expect(registrationButton(container, "agent").disabled).toBe(true);
    expect(registrationButton(container, "agent").textContent).toBe("Registering…");

    currentAgent.resolve({ ...agentReceipt, id: "current-agent" });
    await flush();
    await waitFor(() =>
      expect(
        registrationForm(container, "agent").querySelector('[role="status"]')?.textContent,
      ).toContain("current-agent"),
    );
    expect(container.textContent).not.toContain("stale workflow failure");
  });
});

describe("P1 registration validation", () => {
  it.each([
    { kind: "agent" as const, label: "malformed agent JSON", text: '{"id":' },
    {
      kind: "agent" as const,
      label: "non-object agent JSON",
      text: "[]",
      message: "Expected a JSON object, not an array, string, number, or null",
    },
    { kind: "workflow" as const, label: "malformed workflow JSON", text: '{"name":' },
    {
      kind: "workflow" as const,
      label: "non-object workflow JSON",
      text: "null",
      message: "Expected a JSON object, not an array, string, number, or null",
    },
  ])("rejects $label without calling either API", async ({ kind, text, message }) => {
    const { container } = renderPanel();
    setRegistration(container, kind, text);

    await submit(registrationForm(container, kind));

    const alert = registrationForm(container, kind).querySelector('[role="alert"]');
    expect(alert).not.toBeNull();
    if (message) expect(alert?.textContent).toContain(message);
    expect(registerAgentMock).not.toHaveBeenCalled();
    expect(registerWorkflowMock).not.toHaveBeenCalled();
    expect(registrationButton(container, kind).disabled).toBe(false);
  });
});

describe("P1 registration receipts and errors", () => {
  it("registers an agent object and displays its immutable revision receipt", async () => {
    const registration = { id: "researcher", revision: 3, input_schema: { type: "object" } };
    registerAgentMock.mockResolvedValue(agentReceipt);
    const { container } = renderPanel();
    setRegistration(container, "agent", JSON.stringify(registration));

    await submit(registrationForm(container, "agent"));

    expect(registerAgentMock).toHaveBeenCalledWith(registration);
    expect(registerWorkflowMock).not.toHaveBeenCalled();
    const status = registrationForm(container, "agent").querySelector('[role="status"]');
    expect(status?.textContent).toContain("researcher");
    expect(status?.textContent).toContain("3");
    expect(status?.textContent).toContain("immutable");
  });

  it("registers a workflow object and displays its revision and graph hash", async () => {
    const registration = { name: "research-review", nodes: [{ id: "research" }] };
    registerWorkflowMock.mockResolvedValue(workflowReceipt);
    const { container } = renderPanel();
    setRegistration(container, "workflow", JSON.stringify(registration));

    await submit(registrationForm(container, "workflow"));

    expect(registerWorkflowMock).toHaveBeenCalledWith(registration);
    expect(registerAgentMock).not.toHaveBeenCalled();
    const status = registrationForm(container, "workflow").querySelector('[role="status"]');
    expect(status?.textContent).toContain("research-review");
    expect(status?.textContent).toContain("2");
    expect(status?.textContent).toContain("hash-1");
  });

  it("shows an agent API error in the agent form without a success receipt", async () => {
    registerAgentMock.mockRejectedValue(
      new ApiError(409, "revision_conflict", "Agent revision already exists", {
        id: "researcher",
      }),
    );
    const { container } = renderPanel();

    await submit(registrationForm(container, "agent"));

    const form = registrationForm(container, "agent");
    expect(form.querySelector('[role="alert"]')?.textContent).toContain(
      "Agent registration · revision_conflict",
    );
    expect(form.querySelector('[role="alert"]')?.textContent).toContain(
      "Agent revision already exists",
    );
    expect(form.querySelector('[role="alert"]')?.textContent).toContain("HTTP 409");
    expect(form.querySelector('[role="status"]')).toBeNull();
  });

  it("shows a workflow API error in the workflow form without a success receipt", async () => {
    registerWorkflowMock.mockRejectedValue(
      new ApiError(400, "invalid_graph", "Workflow graph is invalid"),
    );
    const { container } = renderPanel();

    await submit(registrationForm(container, "workflow"));

    const form = registrationForm(container, "workflow");
    expect(form.querySelector('[role="alert"]')?.textContent).toContain(
      "Workflow validation · invalid_graph",
    );
    expect(form.querySelector('[role="alert"]')?.textContent).toContain(
      "Workflow graph is invalid",
    );
    expect(form.querySelector('[role="alert"]')?.textContent).toContain("HTTP 400");
    expect(form.querySelector('[role="status"]')).toBeNull();
  });
});
