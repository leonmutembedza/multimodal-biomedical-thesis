import { apiUrl } from "./pipeline-types";

async function request(path: string, body?: unknown) {
  const response = await fetch(apiUrl("/api/ml/" + path), body === undefined ? {cache: "no-store"} : {
    method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body),
  });
  if (!response.ok) {
    const detail = await response.json().catch(() => null);
    throw new Error(detail?.error || `AI/ML request failed (${response.status})`);
  }
  return response;
}

export async function ml<T>(path: string, body?: unknown): Promise<T> {
  return (await request(path, body)).json();
}

export async function downloadFile(runId: string, filename: string) {
  const response = await request(`runs/${encodeURIComponent(runId)}/files/${encodeURIComponent(filename)}`);
  const link = document.createElement("a");
  link.href = URL.createObjectURL(await response.blob());
  link.download = filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 30000);
}
