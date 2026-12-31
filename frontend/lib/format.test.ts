import { describe, expect, it } from "vitest";
import { formatStatus, formatTimestamp } from "@/lib/format";

describe("P1 formatTimestamp", () => {
  it.each([null, undefined, ""])("renders missing timestamp %j as an em dash", (value) => {
    expect(formatTimestamp(value)).toBe("—");
  });

  it("formats a valid ISO timestamp using the runtime locale", () => {
    const value = "2025-01-02T03:04:05Z";

    expect(formatTimestamp(value)).toBe(new Date(value).toLocaleString());
  });

  it("preserves an invalid timestamp so the source value remains visible", () => {
    expect(formatTimestamp("not-a-timestamp")).toBe("not-a-timestamp");
  });
});

describe("P1 formatStatus", () => {
  it("replaces every underscore with a space", () => {
    expect(formatStatus("waiting_for_approval")).toBe("waiting for approval");
  });

  it("leaves other status characters and casing unchanged", () => {
    expect(formatStatus("Needs-reconciliation now")).toBe("Needs-reconciliation now");
  });

  it("returns an empty status unchanged", () => {
    expect(formatStatus("")).toBe("");
  });
});
