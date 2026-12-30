import { ApiError } from "@/lib/api";

function stringify(value: unknown): string {
  if (typeof value === "string") return value;
  try {
    return JSON.stringify(value, null, 2);
  } catch {
    return String(value);
  }
}

export function ErrorMessage({ error, title = "Request failed" }: { error: unknown; title?: string }) {
  if (!error) return null;
  const apiError = error instanceof ApiError ? error : null;
  const message = apiError?.message ?? (error instanceof Error ? error.message : stringify(error));
  const details = apiError?.details;

  return (
    <div className="error-message" role="alert">
      <strong>{title}{apiError ? ` · ${apiError.code}` : ""}</strong>
      <p>{message}</p>
      {apiError && apiError.status > 0 && <small>HTTP {apiError.status}</small>}
      {details !== undefined && details !== null && <pre>{stringify(details)}</pre>}
    </div>
  );
}
