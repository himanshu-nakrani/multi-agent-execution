import { act } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { RunInspector } from "@/components/RunInspector";
import { useToken } from "@/components/TokenProvider";
import {
  cancelRun,
  decide,
  getRun,
  listAllEvents,
  newIdempotencyKey,
} from "@/lib/api";
import type {
  CancellationResponse,
  CompensationRequiredView,
  EventView,
  RunView,
} from "@/lib/types";
import { runView } from "../test/fixtures";
import { deferred, event } from "../test/helpers";
import {
  click,
  flush,
  renderWithToken,
  setValue,
  submit,
  waitFor as sharedWaitFor,
} from "../test/react";

vi.mock("@/lib/api", async (importOriginal) => {
  const actual = await importOriginal<Record<string, unknown>>();
  return {
    ...actual,
    cancelRun: vi.fn(),
    decide: vi.fn(),
    getRun: vi.fn(),
    listAllEvents: vi.fn(),
    newIdempotencyKey: vi.fn(),
  };
});

const cancelRunMock = vi.mocked(cancelRun);
const decideMock = vi.mocked(decide);
const getRunMock = vi.mocked(getRun);
const listAllEventsMock = vi.mocked(listAllEvents);
const newIdempotencyKeyMock = vi.mocked(newIdempotencyKey);

async function waitFor(assertion: () => void) {
  await sharedWaitFor(async () => {
    await flush();
    assertion();
  });
}

function compensation(effectKey: string): CompensationRequiredView {
  return {
    effect_key: effectKey,
    node_id: "publish",
    destination: "mock-outbox",
    operation: "publish",
    receipt_ref: `receipt-${effectKey}`,
    reason: "The remote effect completed before cancellation",
  };
}

function cancellation(
  overrides: Partial<CancellationResponse> = {},
): CancellationResponse {
  return {
    run_id: "run-1",
    status: "cancelled",
    cancel_requested: true,
    completed_effects: [],
    compensation_required: [],
    ...overrides,
  };
}

function waitingRun(): RunView {
  return runView({
    status: "waiting_for_approval",
    artifact_revision: "rev-exact",
    approval_expires_at: "2026-01-02T00:00:00Z",
  });
}

function eventFixtures(): EventView[] {
  return [
    event(2, {
      event_id: "event-beta",
      type: "node.finished",
      trace_id: "trace-beta",
    }),
    event(1, {
      event_id: "event-alpha",
      type: "run.started",
      trace_id: "trace-alpha",
    }),
    event(3, {
      event_id: "event-gamma",
      type: "run.finished",
      trace_id: "trace-gamma",
    }),
  ];
}

function requiredElement<T extends Element>(
  container: ParentNode,
  selector: string,
): T {
  const element = container.querySelector<T>(selector);
  if (!element) throw new Error(`Missing element: ${selector}`);
  return element;
}

function findButton(container: ParentNode, name: string): HTMLButtonElement | undefined {
  return [...container.querySelectorAll("button")].find(
    (candidate) => candidate.textContent?.replace(/\s+/g, " ").trim() === name,
  );
}

function button(container: ParentNode, name: string): HTMLButtonElement {
  const element = findButton(container, name);
  if (!element) throw new Error(`Missing button: ${name}`);
  return element;
}

function alerts(container: ParentNode): string[] {
  return [...container.querySelectorAll('[role="alert"]')].map(
    (element) => element.textContent ?? "",
  );
}

function timelineItems(container: ParentNode): HTMLLIElement[] {
  return [...container.querySelectorAll<HTMLLIElement>("ol.timeline > li")];
}

function timelineHeadings(container: ParentNode): Array<string | undefined> {
  return timelineItems(container).map(
    (item) => item.querySelector(".event-heading strong")?.textContent ?? undefined,
  );
}

async function renderLoaded() {
  const view = renderWithToken(<RunInspector runId="run-1" />);
  await waitFor(() => {
    expect(getRunMock).toHaveBeenCalled();
    expect(listAllEventsMock).toHaveBeenCalled();
    expect(button(view.container, "Refresh").disabled).toBe(false);
  });
  return view;
}

async function renderDecision() {
  getRunMock.mockResolvedValue(waitingRun());
  const view = await renderLoaded();
  const input = requiredElement<HTMLInputElement>(view.container, "#artifact-revision");
  await waitFor(() => expect(input.value).toBe("rev-exact"));
  return { ...view, input };
}

function TokenControls() {
  const { saveToken } = useToken();
  return (
    <button type="button" onClick={() => saveToken("token-b")}>
      Switch token
    </button>
  );
}

function renderWithTokenControls() {
  return renderWithToken(
    <>
      <RunInspector runId="run-1" />
      <TokenControls />
    </>,
  );
}

beforeEach(() => {
  window.localStorage.clear();
  getRunMock.mockReset().mockResolvedValue(runView());
  listAllEventsMock.mockReset().mockResolvedValue([]);
  decideMock.mockReset().mockResolvedValue({ accepted: true });
  cancelRunMock.mockReset().mockResolvedValue(cancellation());
  let keyOrdinal = 0;
  newIdempotencyKeyMock.mockReset().mockImplementation(() => `key-${++keyOrdinal}`);
});

describe("P0 decision and cancellation identity", () => {
  it("rejects a blank artifact revision without creating a decision or key", async () => {
    const { container, input } = await renderDecision();
    setValue(input, "  \t  ");

    await submit(requiredElement<HTMLFormElement>(container, "form.decision-form"));

    await waitFor(() => {
      expect(alerts(container).join(" ")).toContain(
        "Enter the exact artifact revision before deciding",
      );
    });
    expect(decideMock).not.toHaveBeenCalled();
    expect(newIdempotencyKeyMock).not.toHaveBeenCalled();
  });

  it("submits the trimmed exact artifact revision and approval payload", async () => {
    const { container, input } = await renderDecision();
    setValue(input, "  rev-exact  ");

    await submit(requiredElement<HTMLFormElement>(container, "form.decision-form"));

    await waitFor(() => {
      expect(container.textContent).toContain(
        "Approval submitted for artifact rev-exact.",
      );
    });
    expect(decideMock).toHaveBeenCalledOnce();
    expect(decideMock).toHaveBeenCalledWith(
      "run-1",
      { artifact_revision: "rev-exact", decision: "approve" },
      "key-1",
    );
    expect(newIdempotencyKeyMock).toHaveBeenCalledOnce();
  });

  it("reuses a decision key only for the same run, revision, and decision fingerprint", async () => {
    decideMock.mockRejectedValue(new Error("decision failed"));
    const { container, input } = await renderDecision();
    const form = requiredElement<HTMLFormElement>(container, "form.decision-form");

    await submit(form);
    await waitFor(() => {
      expect(decideMock).toHaveBeenCalledTimes(1);
      expect(button(container, "Approve exact revision").disabled).toBe(false);
    });
    await submit(form);
    await waitFor(() => {
      expect(decideMock).toHaveBeenCalledTimes(2);
      expect(button(container, "Approve exact revision").disabled).toBe(false);
    });

    setValue(input, "rev-next");
    await submit(form);
    await waitFor(() => {
      expect(decideMock).toHaveBeenCalledTimes(3);
      expect(button(container, "Approve exact revision").disabled).toBe(false);
    });
    click(button(container, "Reject exact revision"));
    await waitFor(() => {
      expect(decideMock).toHaveBeenCalledTimes(4);
      expect(button(container, "Reject exact revision").disabled).toBe(false);
    });

    expect(decideMock.mock.calls.map((call) => call[2])).toEqual([
      "key-1",
      "key-1",
      "key-2",
      "key-3",
    ]);
    expect(decideMock.mock.calls[3][1]).toEqual({
      artifact_revision: "rev-next",
      decision: "reject",
    });
    expect(newIdempotencyKeyMock).toHaveBeenCalledTimes(3);
  });

  it("disables both decision controls while a decision is pending", async () => {
    const pending = deferred<unknown>();
    decideMock.mockReturnValue(pending.promise);
    const { container } = await renderDecision();

    await submit(requiredElement<HTMLFormElement>(container, "form.decision-form"));

    await waitFor(() => expect(decideMock).toHaveBeenCalledOnce());
    expect(button(container, "Approve exact revision").disabled).toBe(true);
    expect(button(container, "Reject exact revision").disabled).toBe(true);

    await act(async () => {
      pending.resolve({ accepted: true });
      await pending.promise;
    });
    await waitFor(() => {
      expect(button(container, "Approve exact revision").disabled).toBe(false);
      expect(button(container, "Reject exact revision").disabled).toBe(false);
    });
    expect(decideMock).toHaveBeenCalledOnce();
  });

  it("confirms cancellation with its run key and renders one compensation list", async () => {
    getRunMock.mockResolvedValue(
      runView({ compensation_required: [compensation("effect-from-run")] }),
    );
    cancelRunMock.mockResolvedValue(
      cancellation({
        compensation_required: [compensation("effect-from-cancellation")],
      }),
    );
    const { container } = await renderLoaded();
    const dialog = requiredElement<HTMLDialogElement>(container, "dialog");

    click(button(container, "Cancel run"));
    click(button(container, "Confirm cancellation"));

    await waitFor(() => {
      expect(container.querySelector("#cancellation-result-title")?.textContent).toBe(
        "Cancellation result",
      );
      expect(dialog.open).toBe(false);
    });
    expect(cancelRunMock).toHaveBeenCalledOnce();
    expect(cancelRunMock).toHaveBeenCalledWith("run-1", "key-1");
    expect(newIdempotencyKeyMock).toHaveBeenCalledOnce();
    expect(container.querySelectorAll(".compensation-list")).toHaveLength(1);
    expect(container.querySelectorAll(".compensation-item")).toHaveLength(1);
    expect(container.querySelector(".compensation-list")?.textContent).toContain(
      "effect-from-cancellation",
    );
    expect(container.querySelector(".compensation-list")?.textContent).not.toContain(
      "effect-from-run",
    );
    expect(container.querySelector("#compensation-title")).toBeNull();
    expect(container.querySelector('[aria-labelledby="cancellation-result-title"]')?.textContent).toContain(
      "Cancellation requested: yes",
    );
  });

  it("reuses the cancellation key when a failed confirmation is retried", async () => {
    cancelRunMock
      .mockRejectedValueOnce(new Error("cancellation failed"))
      .mockResolvedValueOnce(cancellation());
    const { container } = await renderLoaded();
    const dialog = requiredElement<HTMLDialogElement>(container, "dialog");

    click(button(container, "Cancel run"));
    click(button(container, "Confirm cancellation"));
    await waitFor(() => {
      expect(alerts(container).join(" ")).toContain("cancellation failed");
      expect(dialog.open).toBe(false);
    });

    click(button(container, "Cancel run"));
    click(button(container, "Confirm cancellation"));
    await waitFor(() => {
      expect(container.textContent).toContain("Cancellation submitted.");
      expect(dialog.open).toBe(false);
    });

    expect(cancelRunMock).toHaveBeenCalledTimes(2);
    expect(cancelRunMock.mock.calls.map((call) => call[1])).toEqual(["key-1", "key-1"]);
    expect(newIdempotencyKeyMock).toHaveBeenCalledOnce();
  });
});

describe("P0 active cancellation dialog", () => {
  it("opens modally with focus on the safe Keep run active action", async () => {
    const { container } = await renderLoaded();
    const dialog = requiredElement<HTMLDialogElement>(container, "dialog");

    click(button(container, "Cancel run"));

    expect(dialog.open).toBe(true);
    expect(document.activeElement).toBe(button(container, "Keep run active"));
    expect(cancelRunMock).not.toHaveBeenCalled();
  });

  it("dismisses through Keep run active without requesting cancellation", async () => {
    const { container } = await renderLoaded();
    const dialog = requiredElement<HTMLDialogElement>(container, "dialog");
    click(button(container, "Cancel run"));

    click(button(container, "Keep run active"));

    expect(dialog.open).toBe(false);
    expect(cancelRunMock).not.toHaveBeenCalled();
    expect(newIdempotencyKeyMock).not.toHaveBeenCalled();
  });

  it("does not prevent native Escape dismissal while cancellation is idle", async () => {
    const { container } = await renderLoaded();
    const dialog = requiredElement<HTMLDialogElement>(container, "dialog");
    click(button(container, "Cancel run"));
    const cancelEvent = new Event("cancel", { cancelable: true });

    act(() => {
      dialog.dispatchEvent(cancelEvent);
    });

    expect(cancelEvent.defaultPrevented).toBe(false);
    expect(cancelRunMock).not.toHaveBeenCalled();
  });

  it("blocks safe dismissal, duplicate confirmation, and Escape while pending", async () => {
    const pending = deferred<CancellationResponse>();
    cancelRunMock.mockReturnValue(pending.promise);
    const { container } = await renderLoaded();
    const dialog = requiredElement<HTMLDialogElement>(container, "dialog");
    click(button(container, "Cancel run"));

    click(button(container, "Confirm cancellation"));

    await waitFor(() => expect(cancelRunMock).toHaveBeenCalledOnce());
    const keepButton = button(container, "Keep run active");
    const confirmButton = button(dialog, "Cancelling…");
    expect(keepButton.disabled).toBe(true);
    expect(confirmButton.disabled).toBe(true);
    expect(dialog.getAttribute("aria-busy")).toBe("true");
    expect(requiredElement<HTMLButtonElement>(container, ".header-actions .danger").disabled).toBe(true);

    click(keepButton);
    const cancelEvent = new Event("cancel", { cancelable: true });
    act(() => {
      dialog.dispatchEvent(cancelEvent);
    });
    expect(cancelEvent.defaultPrevented).toBe(true);
    expect(dialog.open).toBe(true);
    expect(cancelRunMock).toHaveBeenCalledOnce();

    await act(async () => {
      pending.resolve(cancellation());
      await pending.promise;
    });
    await waitFor(() => expect(dialog.open).toBe(false));
    expect(dialog.getAttribute("aria-busy")).toBe("false");
  });
});

describe("P0 token and late-response identity", () => {
  it("aborts and suppresses late run and event responses after a token switch", async () => {
    const firstRun = deferred<RunView>();
    const firstEvents = deferred<EventView[]>();
    getRunMock
      .mockReturnValueOnce(firstRun.promise)
      .mockResolvedValueOnce(runView({ workflow_id: "workflow-b" }));
    listAllEventsMock
      .mockReturnValueOnce(firstEvents.promise)
      .mockResolvedValueOnce([]);
    const { container } = renderWithTokenControls();
    await waitFor(() => {
      expect(getRunMock).toHaveBeenCalledOnce();
      expect(listAllEventsMock).toHaveBeenCalledOnce();
    });
    const firstSignal = getRunMock.mock.calls[0][1];

    click(button(container, "Switch token"));

    await waitFor(() => {
      expect(getRunMock).toHaveBeenCalledTimes(2);
      expect(container.textContent).toContain("workflow-b @ 1");
    });
    expect(firstSignal?.aborted).toBe(true);

    await act(async () => {
      firstRun.resolve(runView({ workflow_id: "workflow-a-stale" }));
      firstEvents.resolve([event(99, { event_id: "event-stale" })]);
      await Promise.all([firstRun.promise, firstEvents.promise]);
    });
    await flush();

    expect(container.textContent).toContain("workflow-b @ 1");
    expect(container.textContent).not.toContain("workflow-a-stale");
    expect(container.textContent).not.toContain("event-stale");
    expect(getRunMock).toHaveBeenCalledTimes(2);
    expect(listAllEventsMock).toHaveBeenCalledTimes(2);
  });

  it("suppresses a late decision success after a token switch", async () => {
    const pending = deferred<unknown>();
    decideMock.mockReturnValue(pending.promise);
    getRunMock
      .mockResolvedValueOnce(waitingRun())
      .mockResolvedValueOnce(runView({ workflow_id: "workflow-b" }));
    const { container } = renderWithTokenControls();
    await waitFor(() => {
      expect(requiredElement<HTMLInputElement>(container, "#artifact-revision").value).toBe(
        "rev-exact",
      );
    });

    await submit(requiredElement<HTMLFormElement>(container, "form.decision-form"));
    await waitFor(() => expect(decideMock).toHaveBeenCalledOnce());
    click(button(container, "Switch token"));
    await waitFor(() => {
      expect(getRunMock).toHaveBeenCalledTimes(2);
      expect(container.textContent).toContain("workflow-b @ 1");
    });

    await act(async () => {
      pending.resolve({ accepted: true });
      await pending.promise;
    });
    await flush();

    expect(container.textContent).not.toContain("Approval submitted");
    expect(container.querySelector(".success")).toBeNull();
    expect(getRunMock).toHaveBeenCalledTimes(2);
    expect(decideMock).toHaveBeenCalledOnce();
  });

  it("suppresses a late cancellation result and compensation after a token switch", async () => {
    const pending = deferred<CancellationResponse>();
    cancelRunMock.mockReturnValue(pending.promise);
    getRunMock
      .mockResolvedValueOnce(runView({ workflow_id: "workflow-a" }))
      .mockResolvedValueOnce(runView({ workflow_id: "workflow-b" }));
    const { container } = renderWithTokenControls();
    await waitFor(() => expect(findButton(container, "Cancel run")).toBeDefined());
    const dialog = requiredElement<HTMLDialogElement>(container, "dialog");

    click(button(container, "Cancel run"));
    click(button(container, "Confirm cancellation"));
    await waitFor(() => expect(cancelRunMock).toHaveBeenCalledOnce());
    click(button(container, "Switch token"));
    await waitFor(() => {
      expect(getRunMock).toHaveBeenCalledTimes(2);
      expect(container.textContent).toContain("workflow-b @ 1");
      expect(dialog.open).toBe(false);
    });

    await act(async () => {
      pending.resolve(
        cancellation({ compensation_required: [compensation("effect-stale")] }),
      );
      await pending.promise;
    });
    await flush();

    expect(container.querySelector("#cancellation-result-title")).toBeNull();
    expect(container.querySelector(".compensation-list")).toBeNull();
    expect(container.textContent).not.toContain("Cancellation submitted");
    expect(container.textContent).not.toContain("effect-stale");
    expect(getRunMock).toHaveBeenCalledTimes(2);
    expect(cancelRunMock).toHaveBeenCalledOnce();
  });
});

describe("P1 independent run and event loading", () => {
  it("keeps event refreshes independent when the run read fails", async () => {
    getRunMock
      .mockResolvedValueOnce(runView())
      .mockRejectedValueOnce(new Error("run read failed"));
    listAllEventsMock
      .mockResolvedValueOnce([event(1)])
      .mockResolvedValueOnce([event(2)]);
    const { container } = await renderLoaded();
    expect(timelineHeadings(container)).toEqual(["#1 test.event"]);

    click(button(container, "Refresh"));

    await waitFor(() => {
      expect(alerts(container).join(" ")).toContain("run read failed");
      expect(timelineHeadings(container)).toEqual(["#1 test.event", "#2 test.event"]);
    });
    expect(alerts(container).join(" ")).toContain("Run inspection");
    expect(alerts(container).join(" ")).not.toContain("Event timeline");
    expect(getRunMock).toHaveBeenCalledTimes(2);
    expect(listAllEventsMock).toHaveBeenCalledTimes(2);
  });

  it("keeps the run and cached events visible when only the event read fails", async () => {
    getRunMock
      .mockResolvedValueOnce(runView())
      .mockResolvedValueOnce(runView({ workflow_revision: 2 }));
    listAllEventsMock
      .mockResolvedValueOnce([event(1)])
      .mockRejectedValueOnce(new Error("event read failed"));
    const { container } = await renderLoaded();

    click(button(container, "Refresh"));

    await waitFor(() => {
      expect(alerts(container).join(" ")).toContain("event read failed");
    });
    expect(container.textContent).toContain("workflow-1 @ 2");
    expect(timelineHeadings(container)).toEqual(["#1 test.event"]);
    expect(alerts(container).join(" ")).toContain("Event timeline");
    expect(alerts(container).join(" ")).not.toContain("Run inspection");
  });

  it("merges incremental events by sequence with replacement, dedup, sorting, and a cursor", async () => {
    listAllEventsMock
      .mockResolvedValueOnce([
        event(2, { event_id: "event-2-old", type: "test.old" }),
        event(1, { event_id: "event-1", type: "test.first" }),
      ])
      .mockResolvedValueOnce([
        event(3, { event_id: "event-3", type: "test.last" }),
        event(2, { event_id: "event-2-new", type: "test.new" }),
      ]);
    const { container } = await renderLoaded();
    expect(timelineHeadings(container)).toEqual(["#1 test.first", "#2 test.old"]);

    click(button(container, "Refresh"));

    await waitFor(() => {
      expect(timelineHeadings(container)).toEqual([
        "#1 test.first",
        "#2 test.new",
        "#3 test.last",
      ]);
    });
    expect(container.textContent).not.toContain("event-2-old");
    expect(container.textContent).toContain("event-2-new");
    expect(listAllEventsMock).toHaveBeenCalledTimes(2);
    expect(listAllEventsMock.mock.calls[0][1]?.afterSeq).toBeUndefined();
    expect(listAllEventsMock.mock.calls[1][1]?.afterSeq).toBe(2);
    expect(listAllEventsMock.mock.calls[1][1]?.signal).toBeInstanceOf(AbortSignal);
  });
});

describe("P1 event filters", () => {
  it.each([
    ["type", "RUN.STARTED", "#1 run.started"],
    ["event ID", "EVENT-BETA", "#2 node.finished"],
    ["trace ID", "  TRACE-GAMMA  ", "#3 run.finished"],
  ])("filters case-insensitively by %s", async (_field, query, heading) => {
    listAllEventsMock.mockResolvedValue(eventFixtures());
    const { container } = await renderLoaded();
    const search = requiredElement<HTMLInputElement>(container, "#event-search");

    setValue(search, query);

    await waitFor(() => expect(timelineHeadings(container)).toEqual([heading]));
    expect(container.querySelector(".timeline-count")?.textContent).toContain(
      "Showing 1 of 3 events",
    );
  });

  it("composes search and type filters and clears both", async () => {
    listAllEventsMock.mockResolvedValue(eventFixtures());
    const { container } = await renderLoaded();
    const search = requiredElement<HTMLInputElement>(container, "#event-search");
    const type = requiredElement<HTMLSelectElement>(container, "#event-type-filter");

    setValue(type, "run.started");
    await waitFor(() => expect(timelineHeadings(container)).toEqual(["#1 run.started"]));
    setValue(search, "trace-beta");
    await waitFor(() => {
      expect(timelineItems(container)).toHaveLength(0);
      expect(container.textContent).toContain("No events match the current filters.");
    });
    expect(container.querySelector(".timeline-count")?.textContent).toContain(
      "Showing 0 of 3 events",
    );

    click(button(container, "Clear filters"));

    expect(timelineItems(container)).toHaveLength(3);
    expect(search.value).toBe("");
    expect(type.value).toBe("all");
    expect(button(container, "Clear filters").disabled).toBe(true);
  });
});

describe("P1 cancellation control visibility", () => {
  it.each(["succeeded", "failed", "cancelled", "expired", "rejected", "abandoned"])(
    "hides Cancel run for terminal status %s",
    async (status) => {
      getRunMock.mockResolvedValue(runView({ status }));
      const { container } = await renderLoaded();

      expect(container.querySelector(".header-actions .status")?.textContent).toBe(status);
      expect(findButton(container, "Cancel run")).toBeUndefined();
      expect(cancelRunMock).not.toHaveBeenCalled();
    },
  );

  it("hides Cancel run when an active run already has cancellation requested", async () => {
    getRunMock.mockResolvedValue(runView({ status: "running", cancel_requested: true }));
    const { container } = await renderLoaded();

    expect(container.querySelector(".header-actions .status")?.textContent).toBe("running");
    expect(findButton(container, "Cancel run")).toBeUndefined();
    expect(cancelRunMock).not.toHaveBeenCalled();
  });
});

describe("P1 durable detail rendering", () => {
  it("renders attempt leases, artifact references, errors, timing, and input manifests", async () => {
    getRunMock.mockResolvedValue(
      runView({
        nodes: [
          {
            id: "work",
            state: "failed",
            attempts: 2,
            output_ref: "artifact:///output-2",
            output_hash: "hash-2",
            error_class: "model_failed",
            input_manifest: { topic: "héllo 🌍" },
            attempt_history: [
              {
                ordinal: 1,
                lease_id: "lease-1",
                status: "succeeded",
                input_ref: "artifact:///input-1",
                output_ref: "artifact:///output-1",
                output_hash: "hash-1",
                started_at: "2026-01-01T00:00:00Z",
                finished_at: "2026-01-01T00:01:00Z",
              },
              {
                ordinal: 2,
                lease_id: "lease-2",
                status: "failed",
                error_class: "model_failed",
                started_at: "2026-01-01T00:02:00Z",
                finished_at: null,
              },
            ],
          },
        ],
      }),
    );

    const { container } = await renderLoaded();
    const cards = container.querySelectorAll(".attempt-card");

    expect(cards).toHaveLength(2);
    expect(cards[0].textContent).toContain("work");
    expect(cards[0].textContent).toContain("Attempt 1");
    expect(cards[1].textContent).toContain("model_failed");
    const details = cards[0].querySelector("details");
    expect(details?.textContent).toContain("lease-1");
    expect(details?.textContent).toContain("artifact:///input-1");
    expect(details?.textContent).toContain("artifact:///output-1");
    expect(details?.textContent).toContain("hash-1");
    expect(details?.querySelector('time[dateTime="2026-01-01T00:00:00Z"]')).not.toBeNull();
    expect(container.querySelector(".detail-grid pre")?.textContent).toContain("héllo 🌍");

    click(cards[0].querySelector("summary")!);
    expect(details?.open).toBe(true);
  });

  it("renders effect evidence labels and approval audit fields", async () => {
    getRunMock.mockResolvedValue(
      runView({
        effects: [
          {
            effect_key: "effect-reconciled",
            node_id: "publish",
            status: "reconciled",
            destination: "mock-outbox",
            operation: "publish",
            receipt_ref: "receipt-1",
            evidence: "proof-1",
          },
          {
            effect_key: "effect-abandoned",
            node_id: "publish",
            status: "abandoned",
            destination: "mock-outbox",
            operation: "publish",
            receipt_ref: null,
            evidence: "no write occurred",
          },
          {
            effect_key: "effect-uncertain",
            node_id: "publish",
            status: "uncertain",
            destination: "mock-outbox",
            operation: "publish",
            receipt_ref: null,
            evidence: "outcome unknown",
          },
        ],
        approvals: [
          {
            artifact_revision: "rev-1",
            actor: "reviewer-a",
            role: "reviewer",
            decision: "approve",
            accepted: true,
            decided_at: "2026-01-01T00:00:00Z",
            expires_at: "2026-01-02T00:00:00Z",
          },
          {
            artifact_revision: "rev-old",
            actor: "reviewer-b",
            role: "reviewer",
            decision: "reject",
            accepted: false,
            reason: "stale_artifact_revision",
          },
        ],
      }),
    );

    const { container } = await renderLoaded();
    const text = container.textContent ?? "";

    expect(text).toContain("Confirmation evidence");
    expect(text).toContain("proof-1");
    expect(text).toContain("Abandonment reason");
    expect(text).toContain("no write occurred");
    expect(text).toContain("Evidence");
    expect(text).toContain("outcome unknown");
    expect(text).toContain("reviewer-a");
    expect(text).toContain("reviewer-b");
    expect(text).toContain("Accepted");
    expect(text).toContain("Rejected");
    expect(text).toContain("stale_artifact_revision");
  });

  it("renders independent compensation details and the recovery link", async () => {
    getRunMock.mockResolvedValue(
      runView({ compensation_required: [compensation("effect-1")] }),
    );

    const { container } = await renderLoaded();

    expect(container.querySelector("#compensation-title")?.textContent).toBe(
      "Explicit compensation required",
    );
    expect(container.querySelectorAll(".compensation-list")).toHaveLength(1);
    expect(container.querySelector(".compensation-item")?.textContent).toContain("effect-1");
    expect(container.querySelector(".recovery-link")?.getAttribute("href")).toBe("/recovery");
  });
});
