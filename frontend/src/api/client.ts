const BASE = '/api/v1';

async function request<T>(path: string, options?: RequestInit): Promise<T> {
  const res = await fetch(BASE + path, {
    headers: { 'Content-Type': 'application/json' },
    ...options,
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ error: res.statusText }));
    throw new Error((err as { error?: string }).error ?? res.statusText);
  }
  return res.json() as Promise<T>;
}

export const api = {
  listDags: () => request<unknown[]>('/dags'),
  getDag: (id: string) => request<unknown>(`/dags/${id}`),
  getDagGraph: (id: string, runId?: string) =>
    request<unknown>(`/dags/${id}/graph${runId ? `?run_id=${runId}` : ''}`),
  triggerRun: (id: string, conf?: Record<string, unknown>) =>
    request<unknown>(`/dags/${id}/trigger`, { method: 'POST', body: JSON.stringify(conf ?? {}) }),
  pauseDag: (id: string) => request<unknown>(`/dags/${id}/pause`, { method: 'POST' }),
  unpauseDag: (id: string) => request<unknown>(`/dags/${id}/unpause`, { method: 'POST' }),
  listRuns: (dagId: string, limit = 50) =>
    request<unknown[]>(`/dags/${dagId}/runs?limit=${limit}`),
  getRun: (dagId: string, runId: string) =>
    request<unknown>(`/dags/${dagId}/runs/${runId}`),
  getTaskInstance: (dagId: string, runId: string, taskId: string) =>
    request<unknown>(`/dags/${dagId}/runs/${runId}/tasks/${taskId}`),
  getTaskLogs: (dagId: string, runId: string, taskId: string) =>
    request<string[]>(`/dags/${dagId}/runs/${runId}/tasks/${taskId}/logs`),
  markTask: (dagId: string, runId: string, taskId: string, state: string) =>
    request<unknown>(`/dags/${dagId}/runs/${runId}/tasks/${taskId}/mark`, {
      method: 'POST',
      body: JSON.stringify({ state }),
    }),
  listWorkers: () => request<unknown[]>('/workers'),
  listPools: () => request<Record<string, unknown>>('/pools'),
  getMetrics: () => request<unknown>('/metrics'),
  listDeadLetter: () => request<unknown[]>('/deadletter'),
  clearRun: (dagId: string, runId: string) =>
    request<unknown>(`/dags/${dagId}/runs/${runId}/clear`, { method: 'POST' }),
  clearTask: (dagId: string, runId: string, taskId: string) =>
    request<unknown>(`/dags/${dagId}/runs/${runId}/tasks/${taskId}/clear`, { method: 'POST' }),
  replayDeadLetter: (key: string) =>
    request<unknown>(`/deadletter/${encodeURIComponent(key)}/replay`, { method: 'POST' }),
  listScenarios: () => request<string[]>('/scenarios'),
  runScenario: (name: string) =>
    request<unknown>(`/scenarios/${name}/run`, { method: 'POST' }),
};
