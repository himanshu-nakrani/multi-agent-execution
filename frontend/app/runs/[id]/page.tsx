import { RunInspector } from "@/components/RunInspector";

export default async function RunPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  return <RunInspector runId={id} />;
}
