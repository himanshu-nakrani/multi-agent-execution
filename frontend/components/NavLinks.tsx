"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

const LINKS = [
  { href: "/", label: "Control plane" },
  { href: "/recovery", label: "Recovery console" },
];

export function NavLinks() {
  const pathname = usePathname();
  return (
    <nav aria-label="Main navigation">
      {LINKS.map((link) => {
        const active = link.href === "/"
          ? pathname === "/" || pathname.startsWith("/runs/")
          : pathname.startsWith(link.href);
        return <Link key={link.href} href={link.href} aria-current={active ? "page" : undefined}>{link.label}</Link>;
      })}
    </nav>
  );
}
