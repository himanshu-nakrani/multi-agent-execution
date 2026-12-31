import type { Metadata } from "next";
import Link from "next/link";
import type { ReactNode } from "react";
import { TokenForm } from "@/components/TokenForm";
import { TokenProvider } from "@/components/TokenProvider";
import { NavLinks } from "@/components/NavLinks";
import "./globals.css";

export const metadata: Metadata = {
  title: "Multi-Agent Execution Console",
  description: "Register durable workflows, inspect runs, and reconcile external effects.",
};

export default function RootLayout({ children }: Readonly<{ children: ReactNode }>) {
  return (
    <html lang="en">
      <body>
        <TokenProvider>
          <a className="skip-link" href="#main-content">Skip to main content</a>
          <header className="site-header">
            <div className="header-inner">
              <div>
                <Link className="brand" href="/">Durable execution</Link>
                <NavLinks />
              </div>
              <TokenForm />
            </div>
          </header>
          <main className="container" id="main-content" tabIndex={-1}>{children}</main>
        </TokenProvider>
      </body>
    </html>
  );
}
