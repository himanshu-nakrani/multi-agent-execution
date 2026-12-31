import { beforeEach, describe, expect, it, vi } from "vitest";
import { createRun, newIdempotencyKey, readToken } from "@/lib/api";
import type * as ApiModule from "@/lib/api";
import type { RunAccepted } from "@/lib/types";
import { useToken } from "./TokenProvider";
import { RunLauncher } from "./RunLauncher";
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
    createRun: vi.fn(),
    newIdempotencyKey: vi.fn(),
  };
});

const createRunMock = vi.mocked(createRun);
const newIdempotencyKeyMock = vi.mocked(newIdempotencyKey);
let keySequence = 0;

function accepted(runId: string): RunAccepted {
  return { run_id: runId, status: "running", pinned: { revision: 2 } };
}

function TokenSwitch() {
  const { saveToken } = useToken();
  return (
    <button id="switch-token" type="button" onClick={() => saveToken("second-token")}>
      Switch token
    </button>
  );
}

function renderLauncher() {
  return renderWithToken(
    <>
      <TokenSwitch />
      <RunLauncher />
    </>,
    "first-token",
  );
}

function launchForm(container: HTMLElement): HTMLFormElement {
  return container.querySelector<HTMLFormElement>("form")!;
}

function launchButton(container: HTMLElement): HTMLButtonElement {
  return launchForm(container).querySelector<HTMLButtonElement>('button[type="submit"]')!;
}

function prepareValidLaunch(
  container: HTMLElement,
  overrides: { workflowId?: string; revision?: string; inputs?: string } = {},
) {
  setValue(
    container.querySelector<HTMLInputElement>("#launch-workflow-id")!,
    overrides.workflowId ?? "  workflow-1  ",
  );
  setValue(
    container.querySelector<HTMLInputElement>("#launch-revision")!,
    overrides.revision ?? "2",
  );
  setValue(
    container.querySelector<HTMLTextAreaElement>("#launch-inputs")!,
    overrides.inputs ?? '{"topic":"durable execution"}',
  );
}

beforeEach(() => {
  createRunMock.mockReset();
  newIdempotencyKeyMock.mockReset();
  keySequence = 0;
  newIdempotencyKeyMock.mockImplementation(() => `key-${++keySequence}`);
  window.localStorage.clear();
});

describe("P0 launch identity and duplicate suppression", () => {
  it("reuses the idempotency key when an unchanged failed launch is retried", async () => {
    createRunMock.mockRejectedValue(new Error("launch failed"));
    const { container } = renderLauncher();
    prepareValidLaunch(container);

    await submit(launchForm(container));
    await waitFor(() =>
      expect(launchForm(container).querySelector('[role="alert"]')?.textContent).toContain(
        "launch failed",
      ),
    );
    await submit(launchForm(container));

    await waitFor(() => expect(createRunMock).toHaveBeenCalledTimes(2));
    expect(createRunMock.mock.calls.map((call) => call[1])).toEqual(["key-1", "key-1"]);
    expect(newIdempotencyKeyMock).toHaveBeenCalledTimes(1);
  });

  it("uses a new idempotency key when a failed launch payload changes", async () => {
    createRunMock.mockRejectedValue(new Error("launch failed"));
    const { container } = renderLauncher();
    prepareValidLaunch(container);

    await submit(launchForm(container));
    setValue(
      container.querySelector<HTMLTextAreaElement>("#launch-inputs")!,
      '{"topic":"changed"}',
    );
    await submit(launchForm(container));

    await waitFor(() => expect(createRunMock).toHaveBeenCalledTimes(2));
    expect(createRunMock.mock.calls.map((call) => call[1])).toEqual(["key-1", "key-2"]);
    expect(newIdempotencyKeyMock).toHaveBeenCalledTimes(2);
  });

  it("suppresses duplicate submission while a launch is pending", async () => {
    const pending = deferred<RunAccepted>();
    createRunMock.mockReturnValue(pending.promise);
    const { container } = renderLauncher();
    prepareValidLaunch(container);

    await submit(launchForm(container));

    expect(launchButton(container).disabled).toBe(true);
    expect(launchButton(container).textContent).toBe("Launching…");
    click(launchButton(container));
    expect(createRunMock).toHaveBeenCalledTimes(1);

    pending.resolve(accepted("run-1"));
    await flush();
    expect(launchButton(container).disabled).toBe(false);
    expect(launchForm(container).querySelector('[role="status"]')?.textContent).toContain(
      "run-1",
    );
  });

  it("clears an accepted receipt when the token changes", async () => {
    createRunMock.mockResolvedValue(accepted("run-1"));
    const { container } = renderLauncher();
    prepareValidLaunch(container);
    await submit(launchForm(container));
    await waitFor(() =>
      expect(launchForm(container).querySelector('[role="status"]')?.textContent).toContain(
        "run-1",
      ),
    );

    click(container.querySelector("#switch-token")!);

    expect(launchForm(container).querySelector('[role="status"]')).toBeNull();
    expect(launchForm(container).querySelector('[role="alert"]')).toBeNull();
    expect(readToken()).toBe("second-token");
    expect(launchButton(container).disabled).toBe(false);
  });

  it("ignores a late response from the previous token without clearing the new pending launch", async () => {
    const stale = deferred<RunAccepted>();
    const current = deferred<RunAccepted>();
    createRunMock.mockReturnValueOnce(stale.promise).mockReturnValueOnce(current.promise);
    const { container } = renderLauncher();
    prepareValidLaunch(container);
    await submit(launchForm(container));

    click(container.querySelector("#switch-token")!);
    await submit(launchForm(container));
    expect(createRunMock).toHaveBeenCalledTimes(2);
    expect(launchButton(container).disabled).toBe(true);

    stale.resolve(accepted("stale-run"));
    await flush();

    expect(launchForm(container).querySelector('[role="status"]')).toBeNull();
    expect(launchForm(container).querySelector('[role="alert"]')).toBeNull();
    expect(launchButton(container).disabled).toBe(true);
    expect(launchButton(container).textContent).toBe("Launching…");

    current.resolve(accepted("current-run"));
    await flush();
    await waitFor(() =>
      expect(launchForm(container).querySelector('[role="status"]')?.textContent).toContain(
        "current-run",
      ),
    );
    expect(launchForm(container).textContent).not.toContain("stale-run");
    expect(createRunMock.mock.calls.map((call) => call[1])).toEqual(["key-1", "key-2"]);
  });
});

describe("P1 launch validation and submission", () => {
  it("rejects a blank workflow ID before creating a key or calling the API", async () => {
    const { container } = renderLauncher();
    prepareValidLaunch(container, { workflowId: "  \t  " });

    await submit(launchForm(container));

    expect(launchForm(container).querySelector('[role="alert"]')?.textContent).toContain(
      "Enter a workflow ID and a positive integer revision",
    );
    expect(createRunMock).not.toHaveBeenCalled();
    expect(newIdempotencyKeyMock).not.toHaveBeenCalled();
  });

  it.each(["0", "1.5", "NaN"])("rejects invalid revision %s", async (revision) => {
    const { container } = renderLauncher();
    prepareValidLaunch(container, { revision });

    await submit(launchForm(container));

    expect(launchForm(container).querySelector('[role="alert"]')?.textContent).toContain(
      "Enter a workflow ID and a positive integer revision",
    );
    expect(createRunMock).not.toHaveBeenCalled();
    expect(newIdempotencyKeyMock).not.toHaveBeenCalled();
  });

  it("rejects non-object inputs JSON before calling the API", async () => {
    const { container } = renderLauncher();
    prepareValidLaunch(container, { inputs: "[]" });

    await submit(launchForm(container));

    expect(launchForm(container).querySelector('[role="alert"]')?.textContent).toContain(
      "Expected a JSON object, not an array, string, number, or null",
    );
    expect(createRunMock).not.toHaveBeenCalled();
    expect(newIdempotencyKeyMock).not.toHaveBeenCalled();
  });

  it("launches with a trimmed workflow ID and displays the accepted receipt", async () => {
    createRunMock.mockResolvedValue(accepted("run-1"));
    const { container } = renderLauncher();
    prepareValidLaunch(container, {
      workflowId: "  workflow-1  ",
      revision: "3",
      inputs: '{"message":"héllo 🌍"}',
    });

    await submit(launchForm(container));

    await waitFor(() => expect(createRunMock).toHaveBeenCalledTimes(1));
    expect(createRunMock).toHaveBeenCalledWith(
      {
        workflow_id: "workflow-1",
        revision: 3,
        inputs: { message: "héllo 🌍" },
      },
      "key-1",
    );
    const status = launchForm(container).querySelector('[role="status"]');
    expect(status?.textContent).toContain("run-1");
    expect(status?.textContent).toContain("running");
    expect(status?.querySelector("a")?.getAttribute("href")).toBe("/runs/run-1");
  });
});
