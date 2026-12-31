import { beforeEach, describe, expect, it, vi } from "vitest";
import { readToken, storeToken } from "@/lib/api";
import { TokenProvider, useToken } from "./TokenProvider";
import { click, render, renderWithToken } from "../test/react";

function TokenProbe() {
  const { token, loaded, saveToken, clearToken } = useToken();
  return (
    <div>
      <output id="token-state">{loaded ? token || "empty" : "loading"}</output>
      <button id="save-token" type="button" onClick={() => saveToken("saved-token")}>
        Save
      </button>
      <button id="clear-token" type="button" onClick={clearToken}>
        Clear
      </button>
    </div>
  );
}

function tokenState(container: HTMLElement): string {
  return container.querySelector("#token-state")?.textContent ?? "";
}

beforeEach(() => {
  window.localStorage.clear();
});

describe("P0 browser identity", () => {
  it("restores the stored token into context after mounting", () => {
    storeToken("stored-token");

    const { container } = render(
      <TokenProvider>
        <TokenProbe />
      </TokenProvider>,
    );

    expect(tokenState(container)).toBe("stored-token");
    expect(readToken()).toBe("stored-token");
  });

  it("saves a token to both context and browser storage", () => {
    const { container } = renderWithToken(<TokenProbe />, "initial-token");

    click(container.querySelector("#save-token")!);

    expect(tokenState(container)).toBe("saved-token");
    expect(readToken()).toBe("saved-token");
  });

  it("clears a token from both context and browser storage", () => {
    const { container } = renderWithToken(<TokenProbe />, "initial-token");

    click(container.querySelector("#clear-token")!);

    expect(tokenState(container)).toBe("empty");
    expect(readToken()).toBe("");
  });
});

describe("P1 context boundary", () => {
  it("rejects useToken outside TokenProvider", () => {
    vi.spyOn(console, "error").mockImplementation(() => undefined);

    expect(() => render(<TokenProbe />)).toThrow(
      "useToken must be used inside TokenProvider",
    );
  });
});
