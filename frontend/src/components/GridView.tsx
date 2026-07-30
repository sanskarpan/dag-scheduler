import { useMemo } from 'react';
import { useQueries } from '@tanstack/react-query';
import { api } from '../api/client';
import type { TaskInstance, TaskState } from '../api/types';
import { STATE_HEX } from '../lib/format';

interface Props {
  dagId: string;
  topoOrder: string[];
  runs: any[];
  onCellClick: (runId: string, taskId: string) => void;
  onRunClick: (runId: string) => void;
  selectedRun?: string;
}

export function GridView({ dagId, topoOrder, runs, onCellClick, onRunClick, selectedRun }: Props) {
  const sortedRuns = useMemo(() => [...runs].sort((a, b) =>
    new Date(a.LogicalDate).getTime() - new Date(b.LogicalDate).getTime()
  ), [runs]);

  // Bug 30: polling every 2s for ALL N runs creates N concurrent requests per
  // interval.  Terminal runs can't change state, so only poll active ones.
  const activeStates = new Set(['running', 'queued']);
  const runQueries = useQueries({
    queries: sortedRuns.map((run) => ({
      queryKey: ['runWithTasks', dagId, run.RunID],
      queryFn: () => api.getRun(dagId, run.RunID),
      refetchInterval: activeStates.has(run.State) ? 2000 : false,
      staleTime: activeStates.has(run.State) ? 0 : Infinity,
    })),
  });

  const taskStatesByRun = useMemo(() => {
    const result: Record<string, Record<string, TaskState>> = {};
    runQueries.forEach((q, i) => {
      const runId = sortedRuns[i]?.RunID;
      if (!runId) return;
      const tasks = (q.data as any)?.tasks ?? [];
      result[runId] = Object.fromEntries(
        tasks.map((t: TaskInstance) => [t.TaskID, t.State as TaskState])
      );
    });
    return result;
  }, [runQueries, sortedRuns]);

  return (
    <div className="overflow-auto h-full">
      <table className="border-collapse text-xs">
        <thead>
          <tr>
            <th className="sticky left-0 z-10 bg-slate-900 border-r border-slate-700 px-3 py-2 text-slate-400 font-mono text-left min-w-[140px]">
              Task
            </th>
            {sortedRuns.map((run) => (
              <th
                key={run.RunID}
                onClick={() => onRunClick(run.RunID)}
                className={`border-l border-slate-700 px-2 py-1 text-center cursor-pointer hover:bg-slate-800 min-w-[60px] ${
                  selectedRun === run.RunID ? 'bg-sky-900/50' : ''
                }`}
              >
                <div className="font-mono text-slate-400 text-[10px] truncate max-w-[56px]" title={run.RunID}>
                  {run.RunID.replace('scheduled__', '').replace('manual__', 'M').substring(0, 8)}
                </div>
                <div className={`inline-block mt-0.5 px-1 rounded text-[9px] ${runStateClass(run.State)}`}>
                  {run.State}
                </div>
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {topoOrder.map((taskId) => (
            <tr key={taskId} className="hover:bg-slate-800/30">
              <td className="sticky left-0 z-10 bg-slate-900 border-r border-t border-slate-700 px-3 py-1.5 font-mono text-slate-300 text-xs">
                {taskId}
              </td>
              {sortedRuns.map((run) => {
                const s = (taskStatesByRun[run.RunID]?.[taskId] ?? 'none') as TaskState;
                return (
                  <td
                    key={run.RunID}
                    onClick={() => onCellClick(run.RunID, taskId)}
                    className="border-t border-l border-slate-700 cursor-pointer p-0"
                    title={s}
                  >
                    <div
                      className="mx-auto my-1 rounded transition-colors"
                      style={{
                        width: 28, height: 28,
                        backgroundColor: STATE_HEX[s] ?? '#475569',
                        opacity: s === 'none' ? 0.2 : 1,
                      }}
                    />
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function runStateClass(s: string): string {
  switch (s) {
    case 'success': return 'bg-green-900 text-green-300';
    case 'failed': return 'bg-red-900 text-red-300';
    case 'running': return 'bg-emerald-900 text-emerald-300';
    default: return 'bg-slate-700 text-slate-300';
  }
}
