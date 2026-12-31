import { RegistrationPanel } from "@/components/RegistrationPanel";
import { RunLauncher } from "@/components/RunLauncher";
import { RunList } from "@/components/RunList";

export default function HomePage() {
  return (
    <>
      <div className="page-heading">
        <p className="eyebrow">Operations console</p>
        <h1>Monitor durable workflow runs.</h1>
        <p>
          Track execution, inspect exact artifacts and attempts, and resolve ambiguous external
          effects. Registration and launch tools remain available below the run queue.
        </p>
        <div className="page-actions">
          <a className="button secondary" href="#runs">View runs</a>
          <a className="button" href="#setup">Register &amp; launch</a>
        </div>
      </div>
      <RunList />
      <div className="control-grid setup-section" id="setup">
        <RegistrationPanel />
        <RunLauncher />
      </div>
    </>
  );
}
