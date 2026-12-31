import { beforeEach, describe, expect, it, vi } from "vitest";
import { NavLinks } from "./NavLinks";
import { render } from "../test/react";

const navigation = vi.hoisted(() => ({ pathname: "/" }));

vi.mock("next/navigation", () => ({
  usePathname: () => navigation.pathname,
}));

beforeEach(() => {
  navigation.pathname = "/";
});

function currentPage(container: HTMLElement, href: string): string | null {
  return container.querySelector(`a[href="${href}"]`)?.getAttribute("aria-current") ?? null;
}

describe("P1 active navigation", () => {
  it.each(["/", "/runs/run-1"])("marks Control plane current for %s", (pathname) => {
    navigation.pathname = pathname;

    const { container } = render(<NavLinks />);

    expect(currentPage(container, "/")).toBe("page");
    expect(currentPage(container, "/recovery")).toBeNull();
  });

  it("marks Recovery console current on the recovery route", () => {
    navigation.pathname = "/recovery";

    const { container } = render(<NavLinks />);

    expect(currentPage(container, "/")).toBeNull();
    expect(currentPage(container, "/recovery")).toBe("page");
  });

  it("leaves both links uncurrent on an unrelated route", () => {
    navigation.pathname = "/settings";

    const { container } = render(<NavLinks />);

    expect(currentPage(container, "/")).toBeNull();
    expect(currentPage(container, "/recovery")).toBeNull();
  });
});
