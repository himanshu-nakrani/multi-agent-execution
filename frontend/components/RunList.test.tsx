import { act } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { listRuns } from "@/lib/api";
import type * as ApiModule from "@/lib/api";
import type { RunSummary } from "@/lib/types";
import { runSummary } from "../test/fixtures";
import { deferred } from "../test/helpers";
import type { Deferred } from "../test/helpers";
import { click, flush, renderWithToken, setValue, waitFor } from "../test/react";
import { RunList } from "./RunList";
import { useToken } from "./TokenProvider";

vi.mock("@/lib/api", async (importOriginal) => {
  const actual = await importOriginal<typeof ApiModule>();
  return { ...actual, listRuns: vi.fn() };
});

const listRunsMock = vi.mocked(listRuns);

beforeEach(() => {
  listRunsMock.mockReset();
  window.localStorage.clear();
});

function queueList(): Deferred<RunSummary[]> {
  const request = deferred<RunSummary[]>();
  listRunsMock.mockReturnValueOnce(request.promise);
  return request;
}

async function resolveList(request: Deferred<RunSummary[]>, runs: RunSummary[]) {
  await act(async () => {
    request.resolve(runs);
    await request.promise;
  });
}

async function renderList() {
  const view = renderWithToken(<RunList />);
  await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(1));
  return view;
}

async function renderLoadedRuns(runs: RunSummary[]) {
  const request = queueList();
  const view = await renderList();
  await resolveList(request, runs);
  await waitFor(() => expect(rowIds(view.container)).toHaveLength(runs.length));
  return view;
}

function required<T extends Element>(element: T | null): T {
  if (!element) throw new Error("Expected element to exist");
  return element;
}

function rowIds(container: HTMLElement): string[] {
  return Array.from(container.querySelectorAll("tbody tr")).map(
    (row) => row.querySelector("td code")?.textContent ?? "",
  );
}

function summaryChips(container: HTMLElement): string[] {
  return Array.from(container.querySelectorAll(".run-summary .summary-chip")).map(
    (chip) => chip.textContent?.replace(/\s+/g, " ").trim() ?? "",
  );
}

function searchInput(container: HTMLElement): HTMLInputElement {
  return required(container.querySelector<HTMLInputElement>("#run-search"));
}

function statusSelect(container: HTMLElement): HTMLSelectElement {
  return required(container.querySelector<HTMLSelectElement>("#run-status-filter"));
}

function refreshButton(container: HTMLElement): HTMLButtonElement {
  return required(container.querySelector<HTMLButtonElement>(".section-heading button"));
}

function buttonWithText(container: HTMLElement, text: string): HTMLButtonElement {
  const button = Array.from(container.querySelectorAll("button")).find(
    (candidate) => candidate.textContent?.trim() === text,
  );
  if (!button) throw new Error(`Expected button with text: ${text}`);
  return button;
}

function firstPage(): RunSummary[] {
  return Array.from({ length: 25 }, (_, index) =>
    runSummary({ run_id: `run-${String(index).padStart(2, "0")}` }),
  );
}

function TokenControls() {
  const { clearToken, saveToken } = useToken();
  return (
    <>
      <button type="button" onClick={() => saveToken("token-b")}>
        Use token B
      </button>
      <button type="button" onClick={clearToken}>
        Clear token
      </button>
    </>
  );
}

function renderTokenHarness() {
  return renderWithToken(
    <>
      <TokenControls />
      <RunList />
    </>,
    "token-a",
  );
}

async function advancePollingTime(milliseconds: number) {
  await act(async () => {
    vi.advanceTimersByTime(milliseconds);
    await Promise.resolve();
  });
}

describe("P1 RunList request states", () => {
  it("shows a loading status while the first page is pending", async () => {
    const request = queueList();
    const { container } = await renderList();

    expect(required(container.querySelector("[role='status']")).textContent).toBe("Loading runs…");
    expect(refreshButton(container).disabled).toBe(true);
    expect(refreshButton(container).textContent).toBe("Refreshing…");

    await resolveList(request, []);
    await waitFor(() => expect(container.querySelector("[role='status']")).toBeNull());
  });

  it("shows the empty-identity guidance when no runs are returned", async () => {
    const request = queueList();
    const { container } = await renderList();

    await resolveList(request, []);

    await waitFor(() =>
      expect(container.textContent).toContain(
        "No runs returned for this identity. Register a workflow and launch the first run below.",
      ),
    );
    expect(container.querySelector(".run-summary")).toBeNull();
    expect(refreshButton(container).disabled).toBe(false);
  });

  it("shows the request error instead of the empty state", async () => {
    const request = queueList();
    const { container } = await renderList();

    await act(async () => {
      request.reject(new Error("Control plane unavailable"));
      await request.promise.catch(() => undefined);
    });

    await waitFor(() => expect(container.querySelector("[role='alert']")).not.toBeNull());
    expect(required(container.querySelector("[role='alert']")).textContent).toContain("Run list");
    expect(required(container.querySelector("[role='alert']")).textContent).toContain(
      "Control plane unavailable",
    );
    expect(container.textContent).not.toContain("No runs returned for this identity");
    expect(refreshButton(container).disabled).toBe(false);
  });
});

describe("P1 RunList filtering", () => {
  it.each([
    { field: "run", query: "  RUN-ALPHA  ", visible: "run-alpha" },
    { field: "workflow", query: "WORKFLOW-BETA", visible: "run-beta" },
    { field: "parent", query: "parent-alpha", visible: "run-alpha" },
  ])("searches by $field ID without case sensitivity", async ({ query, visible }) => {
    const runs = [
      runSummary({
        run_id: "run-alpha",
        workflow_id: "workflow-alpha",
        parent_run_id: "parent-alpha",
      }),
      runSummary({
        run_id: "run-beta",
        workflow_id: "workflow-beta",
        parent_run_id: "parent-beta",
      }),
    ];
    const { container } = await renderLoadedRuns(runs);

    setValue(searchInput(container), query);

    expect(rowIds(container)).toEqual([visible]);
    expect(summaryChips(container)).toEqual(["2 loaded", "0 need attention", "1 shown"]);
  });

  it("filters rows by an exact status", async () => {
    const { container } = await renderLoadedRuns([
      runSummary({ run_id: "run-running", status: "running" }),
      runSummary({ run_id: "run-failed", status: "failed" }),
      runSummary({ run_id: "run-succeeded", status: "succeeded" }),
    ]);

    setValue(statusSelect(container), "failed");

    expect(rowIds(container)).toEqual(["run-failed"]);
    expect(summaryChips(container)).toEqual(["3 loaded", "1 need attention", "1 shown"]);
  });

  it("filters to all attention states and reports loaded and shown counts", async () => {
    const { container } = await renderLoadedRuns([
      runSummary({ run_id: "run-running", status: "running" }),
      runSummary({ run_id: "run-succeeded", status: "succeeded" }),
      runSummary({ run_id: "run-waiting", status: "waiting_for_approval" }),
      runSummary({ run_id: "run-reconciliation", status: "needs_reconciliation" }),
      runSummary({ run_id: "run-expired", status: "expired" }),
      runSummary({ run_id: "run-failed", status: "failed" }),
    ]);

    expect(summaryChips(container)).toEqual(["6 loaded", "4 need attention", "6 shown"]);

    setValue(statusSelect(container), "attention");

    expect(rowIds(container)).toEqual([
      "run-waiting",
      "run-reconciliation",
      "run-expired",
      "run-failed",
    ]);
    expect(summaryChips(container)).toEqual(["6 loaded", "4 need attention", "4 shown"]);
  });

  it("shows a no-match message and a zero shown count", async () => {
    const { container } = await renderLoadedRuns([
      runSummary({ run_id: "run-alpha" }),
      runSummary({ run_id: "run-beta" }),
    ]);

    setValue(searchInput(container), "does-not-exist");

    expect(rowIds(container)).toEqual([]);
    expect(container.textContent).toContain("No runs match the current filters.");
    expect(summaryChips(container)).toEqual(["2 loaded", "0 need attention", "0 shown"]);
    expect(buttonWithText(container, "Clear filters").disabled).toBe(false);
  });

  it("clears both search and status filters", async () => {
    const { container } = await renderLoadedRuns([
      runSummary({ run_id: "run-alpha", status: "running" }),
      runSummary({ run_id: "run-beta", status: "failed" }),
    ]);
    setValue(searchInput(container), "run-alpha");
    setValue(statusSelect(container), "failed");
    expect(rowIds(container)).toEqual([]);

    click(buttonWithText(container, "Clear filters"));

    expect(searchInput(container).value).toBe("");
    expect(statusSelect(container).value).toBe("all");
    expect(rowIds(container)).toEqual(["run-alpha", "run-beta"]);
    expect(summaryChips(container)).toEqual(["2 loaded", "1 need attention", "2 shown"]);
    expect(buttonWithText(container, "Clear filters").disabled).toBe(true);
  });
});

describe("P1 RunList inspection and pagination", () => {
  it("renders an accessible inspect link with an encoded run ID", async () => {
    const runId = "run/α 1";
    const { container } = await renderLoadedRuns([runSummary({ run_id: runId })]);

    const link = required(
      container.querySelector<HTMLAnchorElement>(`a[aria-label="Inspect run ${runId}"]`),
    );

    expect(link.textContent).toBe("Inspect");
    expect(link.getAttribute("aria-label")).toBe(`Inspect run ${runId}`);
    expect(link.getAttribute("href")).toBe(`/runs/${encodeURIComponent(runId)}`);
  });

  it("loads 25 first-page runs, deduplicates older runs, and shows the end state", async () => {
    const first = queueList();
    const { container } = await renderList();
    expect(listRunsMock).toHaveBeenNthCalledWith(1, {
      offset: 0,
      limit: 25,
      signal: expect.any(AbortSignal),
    });

    await resolveList(first, firstPage());
    expect(rowIds(container)).toHaveLength(25);
    expect(summaryChips(container)).toEqual(["25 loaded", "0 need attention", "25 shown"]);
    expect(buttonWithText(container, "Load older runs").disabled).toBe(false);
    expect(container.textContent).not.toContain("End of loaded run history.");

    const older = queueList();
    click(buttonWithText(container, "Load older runs"));
    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(2));
    expect(listRunsMock).toHaveBeenNthCalledWith(2, {
      offset: 25,
      limit: 25,
      signal: expect.any(AbortSignal),
    });
    expect(buttonWithText(container, "Loading older runs…").disabled).toBe(true);

    await resolveList(older, [
      runSummary({ run_id: "run-24" }),
      runSummary({ run_id: "run-25", status: "succeeded" }),
    ]);

    expect(rowIds(container)).toHaveLength(26);
    expect(rowIds(container).filter((runId) => runId === "run-24")).toHaveLength(1);
    expect(rowIds(container)).toContain("run-25");
    expect(summaryChips(container)).toEqual(["26 loaded", "0 need attention", "26 shown"]);
    expect(container.textContent).toContain("End of loaded run history.");
    expect(container.textContent).toContain(
      "Automatic refresh is paused while older pages are loaded.",
    );
    expect(buttonWithText(container, "Refresh latest")).toBeDefined();
    expect(container.querySelector(".pagination-actions")).toBeNull();
  });

  it("refresh latest replaces expanded history with the newest page", async () => {
    const first = queueList();
    const { container } = await renderList();
    await resolveList(first, firstPage());
    expect(rowIds(container)).toHaveLength(25);

    const older = queueList();
    click(buttonWithText(container, "Load older runs"));
    await resolveList(older, [runSummary({ run_id: "run-25" })]);
    expect(rowIds(container)).toHaveLength(26);

    const latest = queueList();
    click(buttonWithText(container, "Refresh latest"));
    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(3));
    expect(listRunsMock).toHaveBeenNthCalledWith(3, {
      offset: 0,
      limit: 25,
      signal: expect.any(AbortSignal),
    });
    expect(refreshButton(container).disabled).toBe(true);
    expect(refreshButton(container).textContent).toBe("Refreshing…");

    await resolveList(latest, [runSummary({ run_id: "run-latest" })]);

    expect(rowIds(container)).toEqual(["run-latest"]);
    expect(summaryChips(container)).toEqual(["1 loaded", "0 need attention", "1 shown"]);
    expect(container.textContent).not.toContain("Automatic refresh is paused");
    expect(container.textContent).not.toContain("End of loaded run history.");
    expect(refreshButton(container).textContent).toBe("Refresh");
    expect(refreshButton(container).disabled).toBe(false);
  });
});

describe("P1 RunList automatic polling", () => {
  it("polls the latest page every five seconds while collapsed", async () => {
    vi.useFakeTimers();
    const first = queueList();
    const { container } = renderWithToken(<RunList />);
    await flush();
    expect(listRunsMock).toHaveBeenCalledTimes(1);
    await resolveList(first, [runSummary({ run_id: "run-initial" })]);
    expect(rowIds(container)).toEqual(["run-initial"]);
    listRunsMock.mockClear();

    await advancePollingTime(4999);
    expect(listRunsMock).not.toHaveBeenCalled();

    const second = queueList();
    await advancePollingTime(1);
    expect(listRunsMock).toHaveBeenCalledTimes(1);
    expect(listRunsMock).toHaveBeenCalledWith({
      offset: 0,
      limit: 25,
      signal: expect.any(AbortSignal),
    });

    await resolveList(second, [runSummary({ run_id: "run-polled" })]);
    expect(rowIds(container)).toEqual(["run-polled"]);
  });

  it("pauses automatic polling while older pages are expanded", async () => {
    vi.useFakeTimers();
    const first = queueList();
    const { container } = renderWithToken(<RunList />);
    await flush();
    expect(listRunsMock).toHaveBeenCalledTimes(1);
    await resolveList(first, firstPage());
    expect(rowIds(container)).toHaveLength(25);

    const older = queueList();
    click(buttonWithText(container, "Load older runs"));
    expect(listRunsMock).toHaveBeenCalledTimes(2);
    await resolveList(older, [runSummary({ run_id: "run-25" })]);
    expect(rowIds(container)).toHaveLength(26);
    expect(container.textContent).toContain("Automatic refresh is paused");
    listRunsMock.mockClear();
    queueList();

    await advancePollingTime(20000);

    expect(listRunsMock).not.toHaveBeenCalled();
    expect(rowIds(container)).toHaveLength(26);
  });
});

describe("P1 RunList token identity changes", () => {
  it("clears loaded rows and filters when the token changes", async () => {
    const first = queueList();
    const { container } = renderTokenHarness();
    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(1));
    await resolveList(first, [runSummary({ run_id: "run-a", status: "running" })]);
    await waitFor(() => expect(rowIds(container)).toEqual(["run-a"]));
    setValue(searchInput(container), "run-a");
    setValue(statusSelect(container), "running");

    const second = queueList();
    click(buttonWithText(container, "Use token B"));

    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(2));
    expect(window.localStorage.getItem("multi-agent-execution.demo-token")).toBe("token-b");
    expect(rowIds(container)).toEqual([]);
    expect(container.querySelector(".run-summary")).toBeNull();
    expect(container.querySelector("#run-search")).toBeNull();
    expect(container.textContent).toContain("Loading runs…");

    await resolveList(second, [runSummary({ run_id: "run-b" })]);
    await waitFor(() => expect(rowIds(container)).toEqual(["run-b"]));
    expect(searchInput(container).value).toBe("");
    expect(statusSelect(container).value).toBe("all");
  });

  it("aborts the previous token request and suppresses its late response", async () => {
    const first = queueList();
    const { container } = renderTokenHarness();
    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(1));
    const firstSignal = listRunsMock.mock.calls[0][0]?.signal;

    const second = queueList();
    click(buttonWithText(container, "Use token B"));
    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(2));
    expect(firstSignal?.aborted).toBe(true);

    await resolveList(first, [runSummary({ run_id: "run-a" })]);
    await flush();
    expect(rowIds(container)).toEqual([]);
    expect(container.textContent).toContain("Loading runs…");
    expect(container.textContent).not.toContain("run-a");

    await resolveList(second, [runSummary({ run_id: "run-b" })]);
    await waitFor(() => expect(rowIds(container)).toEqual(["run-b"]));
    expect(container.textContent).not.toContain("run-a");
    expect(container.querySelector("[role='alert']")).toBeNull();
  });

  it("clears run state without another request when the token is cleared", async () => {
    const first = queueList();
    const { container } = renderTokenHarness();
    await waitFor(() => expect(listRunsMock).toHaveBeenCalledTimes(1));
    await resolveList(first, [runSummary({ run_id: "run-a" })]);
    await waitFor(() => expect(rowIds(container)).toEqual(["run-a"]));

    click(buttonWithText(container, "Clear token"));

    await waitFor(() => expect(container.textContent).toContain("Save a bearer token to list runs."));
    expect(rowIds(container)).toEqual([]);
    expect(container.querySelector(".run-summary")).toBeNull();
    expect(listRunsMock).toHaveBeenCalledTimes(1);
    expect(window.localStorage.getItem("multi-agent-execution.demo-token")).toBeNull();
  });
});
