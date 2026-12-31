import type { CompensationRequiredView } from "@/lib/types";

function text(value: unknown): string {
  return value === undefined || value === null || value === "" ? "—" : String(value);
}

export function CompensationList({ entries }: { entries: CompensationRequiredView[] }) {
  return (
    <ul className="compensation-list">
      {entries.map((entry) => (
        <li className="compensation-item" key={entry.effect_key}>
          <dl>
            <dt>Node</dt><dd>{text(entry.node_id)}</dd>
            <dt>Destination</dt><dd>{text(entry.destination)}</dd>
            <dt>Operation</dt><dd>{text(entry.operation)}</dd>
            <dt>Effect key</dt><dd><code>{entry.effect_key}</code></dd>
            <dt>Receipt</dt><dd><code>{text(entry.receipt_ref)}</code></dd>
            <dt>Reason</dt><dd><code>{entry.reason}</code></dd>
          </dl>
        </li>
      ))}
    </ul>
  );
}
