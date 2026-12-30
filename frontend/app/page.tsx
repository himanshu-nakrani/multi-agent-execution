import { RegistrationPanel } from "@/components/RegistrationPanel";
import { RunLauncher } from "@/components/RunLauncher";
import { RunList } from "@/components/RunList";

export default function HomePage() {
  return (
    <>
      <div className="page-heading">
        <p className="eyebrow">Control plane</p>
        <h1>Versioned agents. Durable runs. Explicit recovery.</h1>
        <p>
          Register immutable definitions, pin a workflow revision at launch, and inspect the
          authoritative event projection. Identity and roles come only from your bearer token.
        </p>
      </div>
      <div className="control-grid">
        <RegistrationPanel />
        <RunLauncher />
      </div>
      <RunList />
    </>
  );
}
