import { act } from "react";
import type { ReactElement } from "react";
import { createRoot } from "react-dom/client";
import type { Root } from "react-dom/client";
import { afterEach, vi } from "vitest";
import { TokenProvider } from "@/components/TokenProvider";
import { removeStoredToken, storeToken } from "@/lib/api";

const mounted: Array<{ root: Root; container: HTMLDivElement }> = [];

export function render(element: ReactElement) {
  const container = document.createElement("div");
  document.body.appendChild(container);
  const root = createRoot(container);
  mounted.push({ root, container });
  act(() => root.render(element));
  return { container, root };
}

export function renderWithToken(element: ReactElement, token = "test-token") {
  if (token) storeToken(token);
  else removeStoredToken();
  return render(<TokenProvider>{element}</TokenProvider>);
}

export function click(element: Element) {
  act(() => {
    element.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true }));
  });
}

export function setValue(
  element: HTMLInputElement | HTMLTextAreaElement | HTMLSelectElement,
  value: string,
) {
  const prototype =
    element instanceof HTMLTextAreaElement
      ? HTMLTextAreaElement.prototype
      : element instanceof HTMLSelectElement
        ? HTMLSelectElement.prototype
        : HTMLInputElement.prototype;
  const setter = Object.getOwnPropertyDescriptor(prototype, "value")?.set;
  act(() => {
    setter?.call(element, value);
    element.dispatchEvent(new Event("input", { bubbles: true }));
    element.dispatchEvent(new Event("change", { bubbles: true }));
  });
}

export async function submit(form: HTMLFormElement) {
  await act(async () => {
    form.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
    await Promise.resolve();
  });
}

export async function flush() {
  await act(async () => {
    await Promise.resolve();
  });
}

export async function waitFor(assertion: () => void, timeout = 1500) {
  await vi.waitFor(assertion, { timeout, interval: 10 });
}

afterEach(() => {
  while (mounted.length > 0) {
    const current = mounted.pop();
    if (!current) break;
    act(() => current.root.unmount());
    current.container.remove();
  }
});
