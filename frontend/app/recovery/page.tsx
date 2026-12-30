import { RecoveryConsole } from "@/components/RecoveryConsole";

export default function RecoveryPage() {
  return (
    <>
      <div className="page-heading">
        <p className="eyebrow">Operator recovery</p>
        <h1>Resolve uncertainty without repeating an effect.</h1>
        <p>
          Review uncertain external effects, expired approvals, and compensation requirements.
          Confirmation records your decision; it never assumes a remote rollback or a second write.
        </p>
      </div>
      <RecoveryConsole />
    </>
  );
}
