import { useWorkers } from '../api/queries';
import { formatRelativeTime } from '../lib/format';

export function WorkerFleet() {
  const { data: workers = [] } = useWorkers();
  const workerList = workers as any[];

  return (
    <div data-testid="worker-fleet" className="p-4">
      <h2 className="text-sm font-medium text-slate-400 uppercase tracking-wider mb-3">Worker Fleet</h2>
      {workerList.length === 0 && (
        <div className="text-slate-500 text-sm">
          No workers registered. Start with: make run-worker WORKER_ID=w1 CAPACITY=4
        </div>
      )}
      <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-3">
        {workerList.map((w) => (
          <div key={w.worker_id} className="bg-slate-800 rounded-lg p-3 border border-slate-700">
            <div className="flex items-center justify-between mb-2">
              <span className="font-mono text-sm text-slate-200">{w.worker_id}</span>
              <span className={`text-xs px-1.5 py-0.5 rounded ${workerStateClass(w.state)}`}>
                {w.state}
              </span>
            </div>
            <div className="text-xs text-slate-400 space-y-1">
              <div>Capacity: {w.active_tasks}/{w.capacity}</div>
              {w.hostname && <div>Host: {w.hostname}</div>}
              {w.last_heartbeat && (
                <div className={heartbeatColor(w.last_heartbeat)}>
                  Heartbeat: {formatRelativeTime(w.last_heartbeat)}
                </div>
              )}
            </div>
            {w.capacity > 0 && (
              <div className="mt-2 bg-slate-700 rounded-full h-1.5">
                <div
                  className="bg-emerald-500 h-1.5 rounded-full transition-all"
                  style={{ width: `${(w.active_tasks / w.capacity) * 100}%` }}
                />
              </div>
            )}
          </div>
        ))}
      </div>
    </div>
  );
}

function workerStateClass(s: string): string {
  switch (s) {
    case 'online': return 'bg-green-900 text-green-300';
    case 'busy': return 'bg-amber-900 text-amber-300';
    case 'draining': return 'bg-indigo-900 text-indigo-300';
    case 'offline': return 'bg-red-900 text-red-300';
    default: return 'bg-slate-700 text-slate-400';
  }
}

function heartbeatColor(ts: string): string {
  const age = Date.now() - new Date(ts).getTime();
  if (age < 5000) return 'text-green-400';
  if (age < 15000) return 'text-amber-400';
  return 'text-red-400';
}
