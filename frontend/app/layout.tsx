import type { Metadata } from "next";
import Link from "next/link";
import type { ReactNode } from "react";
import { TokenForm } from "@/components/TokenForm";
import { TokenProvider } from "@/components/TokenProvider";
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
          <header className="site-header">
            <div className="header-inner">
              <div>
                <Link className="brand" href="/">Durable execution</Link>
                <nav aria-label="Main navigation">
                  <Link href="/">Control plane</Link>
                  <Link href="/recovery">Recovery console</Link>
                </nav>
              </div>
              <TokenForm />
            </div>
          </header>
          <main className="container">{children}</main>
        </TokenProvider>
      </body>
    </html>
  );
}
