import { act } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RecoveryConsole } from "@/components/RecoveryConsole";
import { useToken } from "@/components/TokenProvider";
import { getRun, listRuns, newIdempotencyKey, reconcile } from "@/lib/api";
import type { RunView } from "@/lib/types";
import { runView, uncertainEffect } from "@/test/fixtures";
import { deferred } from "@/test/helpers";
import { click, flush, renderWithToken, setValue, submit, waitFor as waitForShared } from "@/test/react";

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<Record<string, unknown>>()),
  listRuns: vi.fn(),
  getRun: vi.fn(),
  reconcile: vi.fn(),
  newIdempotencyKey: vi.fn(),
}));

const listRunsMock = vi.mocked(listRuns);
const getRunMock = vi.mocked(getRun);
const reconcileMock = vi.mocked(reconcile);
const newIdempotencyKeyMock = vi.mocked(newIdempotencyKey);

async function waitFor(assertion: () => void) {
  await flush();
  await waitForShared(assertion);
  await flush();
}

beforeEach(() => {
  window.localStorage.clear();
  listRunsMock.mockReset().mockResolvedValue([]);
  getRunMock.mockReset();
  reconcileMock.mockReset().mockResolvedValue({});
  newIdempotencyKeyMock.mockReset().mockReturnValue("key-1");
});

function element<T extends Element>(container: ParentNode, selector: string): T {
  const result = container.querySelector<T>(selector);
  if (!result) throw new Error(`Missing element: ${selector}`);
  return result;
}

function acknowledgement(container: ParentNode): HTMLInputElement {
  return element<HTMLInputElement>(container, ".acknowledgement input");
}

function submitButton(container: ParentNode): HTMLButtonElement {
  return element<HTMLButtonElement>(container, 'button[type="submit"]');
}

function recoveryRun(overrides: Parameters<typeof runView>[0] = {}): RunView {
  return runView({
    status: "needs_reconciliation",
    effects: [uncertainEffect({ receipt_ref: "receipt-1" })],
    ...overrides,
  });
}

async function renderRun(run: RunView): Promise<HTMLElement> {
  listRunsMock.mockResolvedValue([run]);
  getRunMock.mockResolvedValue(run);
  const { container } = renderWithToken(<RecoveryConsole />);
  await waitFor(() => expect(container.querySelector(".recovery-card")).not.toBeNull());
  return container;
}

async function enterConfirmation(container: ParentNode, evidence = "receipt-1") {
  setValue(element<HTMLTextAreaElement>(container, "#evidence-run-1"), evidence);
  click(acknowledgement(container));
  expect(acknowledgement(container).checked).toBe(true);
}

function TokenControls() {
  const { saveToken, clearToken } = useToken();
  return (
    <>
      <button id="switch-token" type="button" onClick={() => saveToken("token-b")}>
        Switch token
      </button>
      <button id="clear-token" type="button" onClick={clearToken}>
        Clear token
      </button>
    </>
  );
}

function renderWithTokenControls() {
  return renderWithToken(
    <>
      <TokenControls />
      <RecoveryConsole />
    </>,
    "token-a",
  );
}

describe("P0 recovery operator safety", () => {
  it("disables a stale snapshot, focuses its warning, clears acknowledgement, and blocks mutation", async () => {
    const container = await renderRun(recoveryRun());
    await enterConfirmation(container);
    expect(submitButton(container).disabled).toBe(false);
    listRunsMock.mockRejectedValueOnce(new Error("refresh unavailable"));

    click(element<HTMLButtonElement>(container, "button.secondary"));

    await waitFor(() => {
      expect(container.querySelector(".warning-message")?.textContent).toContain(
        "These cards are a stale snapshot",
      );
    });
    const warning = element<HTMLElement>(container, ".warning-message");
    expect(document.activeElement).toBe(warning);
    expect(acknowledgement(container).checked).toBe(false);
    expect(submitButton(container).disabled).toBe(true);
    expect(submitButton(container).textContent).toBe("Refresh required");

    await submit(element<HTMLFormElement>(container, "form"));

    expect(reconcileMock).not.toHaveBeenCalled();
    expect(container.textContent).toContain(
      "Refresh the recovery queue successfully before submitting this snapshot",
    );
  });

  it("reconciles the newly selected effect rather than the previously displayed effect", async () => {
    const run = recoveryRun({
      effects: [
        uncertainEffect({ effect_key: "effect-1", receipt_ref: "receipt-1" }),
        uncertainEffect({
          effect_key: "effect-2",
          node_id: "publish-2",
          destination: "destination-2",
          operation: "operation-2",
          receipt_ref: "receipt-2",
        }),
      ],
    });
    const container = await renderRun(run);
    setValue(element<HTMLSelectElement>(container, "#effect-run-1"), "effect-2");
    await enterConfirmation(container, "  proof-for-effect-2  ");
    listRunsMock.mockResolvedValue([]);

    await submit(element<HTMLFormElement>(container, "form"));

    await waitFor(() => expect(reconcileMock).toHaveBeenCalledOnce());
    expect(reconcileMock).toHaveBeenCalledWith(
      "run-1",
      {
        effect_key: "effect-2",
        resolution: "confirmed",
        evidence: "proof-for-effect-2",
        reason: null,
      },
      "key-1",
    );
  });

  it("suppresses duplicate mutation while reconciliation is pending", async () => {
    const request = deferred<unknown>();
    reconcileMock.mockReturnValue(request.promise);
    const container = await renderRun(recoveryRun());
    await enterConfirmation(container);
    listRunsMock.mockResolvedValue([]);
    const form = element<HTMLFormElement>(container, "form");

    await submit(form);
    await waitFor(() => expect(submitButton(container).disabled).toBe(true));
    expect(submitButton(container).textContent).toBe("Recording…");
    await submit(form);

    expect(reconcileMock).toHaveBeenCalledOnce();
    expect(newIdempotencyKeyMock).toHaveBeenCalledOnce();

    await act(async () => {
      request.resolve({ recorded: true });
      await request.promise;
    });
    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(2));
    expect(reconcileMock).toHaveBeenCalledOnce();
  });

  it("reuses the idempotency key for an unchanged retry", async () => {
    reconcileMock.mockRejectedValue(new Error("ambiguous reconciliation"));
    const container = await renderRun(recoveryRun());
    await enterConfirmation(container, "receipt-1");
    const form = element<HTMLFormElement>(container, "form");

    await submit(form);
    await waitFor(() => expect(container.textContent).toContain("ambiguous reconciliation"));
    await waitFor(() => expect(submitButton(container).disabled).toBe(false));
    await submit(form);

    await waitFor(() => expect(reconcileMock).toHaveBeenCalledTimes(2));
    expect(newIdempotencyKeyMock).toHaveBeenCalledOnce();
    expect(reconcileMock.mock.calls[0][2]).toBe("key-1");
    expect(reconcileMock.mock.calls[1][2]).toBe("key-1");
    expect(reconcileMock.mock.calls[1][1]).toEqual(reconcileMock.mock.calls[0][1]);
  });

  it("generates a new idempotency key when the operation changes", async () => {
    reconcileMock.mockRejectedValue(new Error("ambiguous reconciliation"));
    newIdempotencyKeyMock.mockReturnValueOnce("key-1").mockReturnValueOnce("key-2");
    const container = await renderRun(recoveryRun());
    await enterConfirmation(container, "receipt-1");
    const form = element<HTMLFormElement>(container, "form");
    await submit(form);
    await waitFor(() => expect(reconcileMock).toHaveBeenCalledOnce());

    setValue(element<HTMLTextAreaElement>(container, "#evidence-run-1"), "receipt-2");
    click(acknowledgement(container));
    await submit(form);

    await waitFor(() => expect(reconcileMock).toHaveBeenCalledTimes(2));
    expect(newIdempotencyKeyMock).toHaveBeenCalledTimes(2);
    expect(reconcileMock.mock.calls[0][2]).toBe("key-1");
    expect(reconcileMock.mock.calls[1][2]).toBe("key-2");
    expect(reconcileMock.mock.calls[1][1]).toMatchObject({ evidence: "receipt-2" });
  });

  it("clears the previous token's cards as soon as the token changes", async () => {
    const oldRun = recoveryRun({ run_id: "run-1" });
    listRunsMock.mockResolvedValue([oldRun]);
    getRunMock.mockResolvedValue(oldRun);
    const { container } = renderWithTokenControls();
    await waitFor(() => expect(container.querySelector(".recovery-card")).not.toBeNull());
    const nextPage = deferred<RunView[]>();
    listRunsMock.mockReturnValue(nextPage.promise);

    click(element<HTMLButtonElement>(container, "#switch-token"));

    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(2));
    expect(container.querySelector(".recovery-card")).toBeNull();
    expect(container.textContent).not.toContain("receipt-1");

    await act(async () => {
      nextPage.resolve([]);
      await nextPage.promise;
    });
    await flush();
    expect(container.querySelector(".recovery-card")).toBeNull();
  });

  it("suppresses a late run-detail response from the previous token", async () => {
    const oldRun = recoveryRun({ run_id: "old-run" });
    const newRun = recoveryRun({ run_id: "new-run" });
    const oldDetails = deferred<RunView>();
    listRunsMock.mockResolvedValueOnce([oldRun]);
    getRunMock.mockReturnValueOnce(oldDetails.promise);
    const { container } = renderWithTokenControls();
    await waitFor(() => expect(getRunMock).toHaveBeenCalledWith("old-run", expect.any(AbortSignal)));
    listRunsMock.mockResolvedValue([newRun]);
    getRunMock.mockImplementation((runId) => Promise.resolve(runId === "new-run" ? newRun : oldRun));

    click(element<HTMLButtonElement>(container, "#switch-token"));
    await waitFor(() => expect(container.textContent).toContain("new-run"));

    await act(async () => {
      oldDetails.resolve(oldRun);
      await oldDetails.promise;
    });
    await flush();

    expect(container.textContent).toContain("new-run");
    expect(container.querySelector(".recovery-card")?.textContent).not.toContain("old-run");
    expect(getRunMock).toHaveBeenCalledTimes(2);
  });

  // BUG-013: the unmounted form's old onResolved callback reloads the prior token's queue.
  it.fails("suppresses a late reconciliation completion after a token switch", async () => {
    const run = recoveryRun();
    const request = deferred<unknown>();
    reconcileMock.mockReturnValue(request.promise);
    listRunsMock.mockResolvedValue([run]);
    getRunMock.mockResolvedValue(run);
    const { container } = renderWithTokenControls();
    await waitFor(() => expect(container.querySelector(".recovery-card")).not.toBeNull());
    await enterConfirmation(container);
    listRunsMock.mockResolvedValueOnce([]);
    await submit(element<HTMLFormElement>(container, "form"));
    click(element<HTMLButtonElement>(container, "#switch-token"));
    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(2));
    expect(container.querySelector(".recovery-card")).toBeNull();

    await act(async () => {
      request.resolve({ recorded: true });
      await request.promise;
    });
    await flush();

    expect(listRunsMock).toHaveBeenCalledTimes(2);
    expect(container.querySelector(".recovery-card")).toBeNull();
  });
});

describe("P1 recovery form and refresh contracts", () => {
  it("displays the exact selected effect, destination, operation, key, and receipt", async () => {
    const run = recoveryRun({
      effects: [
        uncertainEffect({
          effect_key: "effect-1",
          node_id: "node-1",
          destination: "destination-1",
          operation: "operation-1",
          receipt_ref: "receipt-1",
        }),
        uncertainEffect({
          effect_key: "effect-2",
          node_id: "node-2",
          destination: "destination-2",
          operation: "operation-2",
          receipt_ref: "receipt-2",
        }),
      ],
    });
    const container = await renderRun(run);
    const summaryRows = () =>
      Array.from(container.querySelectorAll(".effect-summary > div")).map((row) => [
        row.querySelector("dt")?.textContent,
        row.querySelector("dd")?.textContent,
      ]);

    expect(summaryRows()).toEqual([
      ["Node", "node-1"],
      ["Destination", "destination-1"],
      ["Operation", "operation-1"],
      ["Status", "uncertain"],
      ["Effect key", "effect-1"],
      ["Receipt", "receipt-1"],
    ]);

    setValue(element<HTMLSelectElement>(container, "#effect-run-1"), "effect-2");

    expect(summaryRows()).toEqual([
      ["Node", "node-2"],
      ["Destination", "destination-2"],
      ["Operation", "operation-2"],
      ["Status", "uncertain"],
      ["Effect key", "effect-2"],
      ["Receipt", "receipt-2"],
    ]);
  });

  it("requires nonblank evidence before confirming the original effect", async () => {
    const container = await renderRun(recoveryRun());
    setValue(element<HTMLTextAreaElement>(container, "#evidence-run-1"), "   ");
    click(acknowledgement(container));

    await submit(element<HTMLFormElement>(container, "form"));

    expect(container.textContent).toContain(
      "Evidence is required to confirm the original external effect",
    );
    expect(reconcileMock).not.toHaveBeenCalled();
    expect(newIdempotencyKeyMock).not.toHaveBeenCalled();
  });

  it("requires a nonblank reason before abandoning the effect", async () => {
    const container = await renderRun(recoveryRun());
    click(element<HTMLInputElement>(container, 'input[value="abandoned"]'));
    setValue(element<HTMLTextAreaElement>(container, "#reason-run-1"), "   ");
    click(acknowledgement(container));

    await submit(element<HTMLFormElement>(container, "form"));

    expect(container.textContent).toContain("A reason is required to abandon the external effect");
    expect(reconcileMock).not.toHaveBeenCalled();
    expect(newIdempotencyKeyMock).not.toHaveBeenCalled();
  });

  it("submits the exact trimmed abandonment operation", async () => {
    const container = await renderRun(recoveryRun());
    click(element<HTMLInputElement>(container, 'input[value="abandoned"]'));
    setValue(
      element<HTMLTextAreaElement>(container, "#reason-run-1"),
      "  destination cannot be queried  ",
    );
    click(acknowledgement(container));
    listRunsMock.mockResolvedValue([]);

    await submit(element<HTMLFormElement>(container, "form"));

    await waitFor(() => expect(reconcileMock).toHaveBeenCalledOnce());
    expect(reconcileMock).toHaveBeenCalledWith(
      "run-1",
      {
        effect_key: "effect-1",
        resolution: "abandoned",
        evidence: null,
        reason: "destination cannot be queried",
      },
      "key-1",
    );
  });

  it("clears acknowledgement when evidence changes", async () => {
    const container = await renderRun(recoveryRun());
    await enterConfirmation(container, "receipt-1");

    setValue(element<HTMLTextAreaElement>(container, "#evidence-run-1"), "receipt-2");

    expect(acknowledgement(container).checked).toBe(false);
    expect(submitButton(container).disabled).toBe(true);
  });

  it("clears acknowledgement when the resolution changes", async () => {
    const container = await renderRun(recoveryRun());
    await enterConfirmation(container);

    click(element<HTMLInputElement>(container, 'input[value="abandoned"]'));

    expect(acknowledgement(container).checked).toBe(false);
    expect(submitButton(container).disabled).toBe(true);
    expect(container.querySelector("#reason-run-1")).not.toBeNull();
    expect(container.querySelector("#evidence-run-1")).toBeNull();
  });

  it("recovers from a failed refresh after a successful refresh", async () => {
    const run = recoveryRun();
    const container = await renderRun(run);
    await enterConfirmation(container);
    listRunsMock.mockRejectedValueOnce(new Error("refresh unavailable"));
    click(element<HTMLButtonElement>(container, "button.secondary"));
    await waitFor(() => expect(container.querySelector(".warning-message")).not.toBeNull());
    expect(acknowledgement(container).checked).toBe(false);
    listRunsMock.mockResolvedValueOnce([run]);

    click(element<HTMLButtonElement>(container, "button.secondary"));

    await waitFor(() => expect(container.querySelector(".warning-message")).toBeNull());
    expect(container.textContent).not.toContain("refresh unavailable");
    expect(acknowledgement(container).checked).toBe(false);
    expect(submitButton(container).disabled).toBe(true);
    click(acknowledgement(container));
    expect(submitButton(container).disabled).toBe(false);
    expect(submitButton(container).textContent).toBe("Confirm receipt and resume");
  });

  it("displays all compensation details when no reconciliation action is available", async () => {
    const run = recoveryRun({
      status: "expired",
      effects: [],
      compensation_required: [
        {
          effect_key: "compensation-effect-1",
          node_id: "publish-node",
          destination: "primary-destination",
          operation: "publish",
          receipt_ref: "compensation-receipt-1",
          reason: "Remote write may have completed",
        },
      ],
    });

    const container = await renderRun(run);

    expect(container.textContent).toContain("Compensation may be required.");
    const compensation = element<HTMLElement>(container, ".compensation-item");
    expect(compensation.textContent).toContain("publish-node");
    expect(compensation.textContent).toContain("primary-destination");
    expect(compensation.textContent).toContain("publish");
    expect(compensation.textContent).toContain("compensation-effect-1");
    expect(compensation.textContent).toContain("compensation-receipt-1");
    expect(compensation.textContent).toContain("Remote write may have completed");
    expect(container.querySelector("form")).toBeNull();
    expect(container.textContent).toContain("no reconciliation action is available here");
  });
});
