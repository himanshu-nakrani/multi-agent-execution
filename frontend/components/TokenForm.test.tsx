import { beforeEach, describe, expect, it } from "vitest";
import { readToken } from "@/lib/api";
import { TokenForm } from "./TokenForm";
import { renderWithToken, setValue, submit } from "../test/react";

function tokenInput(container: HTMLElement): HTMLInputElement {
  return container.querySelector<HTMLInputElement>("#demo-token")!;
}

function tokenForm(container: HTMLElement): HTMLFormElement {
  return container.querySelector<HTMLFormElement>("form")!;
}

beforeEach(() => {
  window.localStorage.clear();
});

describe("P1 token form validation", () => {
  it("trims a token before saving it", async () => {
    const { container } = renderWithToken(<TokenForm />, "");
    setValue(tokenInput(container), "  demo-author-a  ");

    await submit(tokenForm(container));

    expect(readToken()).toBe("demo-author-a");
    expect(tokenInput(container).value).toBe("demo-author-a");
    expect(container.querySelector('[role="alert"]')).toBeNull();
  });

  it.each(["", "  \t  "])("rejects a blank token %j without saving it", async (draft) => {
    const { container } = renderWithToken(<TokenForm />, "");
    setValue(tokenInput(container), draft);

    await submit(tokenForm(container));

    expect(container.querySelector('[role="alert"]')?.textContent).toBe(
      "Enter a demo bearer token",
    );
    expect(readToken()).toBe("");
  });
});
