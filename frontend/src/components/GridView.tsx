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

const RUN_STATE_COLORS: Record<string, { color: string; bg: string }> = {
  success: { color: '#52be80', bg: 'rgba(38,166,65,0.15)' },
  failed:  { color: '#f1948a', bg: 'rgba(217,63,76,0.15)' },
  running: { color: '#00cfff', bg: 'rgba(0,207,255,0.12)' },
  queued:  { color: '#bb8fce', bg: 'rgba(110,64,201,0.15)' },
};

export function GridView({ dagId, topoOrder, runs, onCellClick, onRunClick, selectedRun }: Props) {
  const sortedRuns = useMemo(() => [...runs].sort((a, b) =>
    new Date(a.LogicalDate).getTime() - new Date(b.LogicalDate).getTime()
  ), [runs]);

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
    <div style={{ overflow: 'auto', height: '100%', background: 'var(--color-bg-base)' }}>
      <table style={{ borderCollapse: 'collapse', fontSize: 11 }}>
        <thead>
          <tr>
            <th style={{
              position: 'sticky', left: 0, zIndex: 10,
              background: 'var(--color-bg-surface)',
              borderRight: '1px solid var(--color-border)',
              borderBottom: '1px solid var(--color-border)',
              padding: '8px 14px', color: 'var(--color-text-muted)',
              fontFamily: 'var(--font-mono)', fontWeight: 500,
              textAlign: 'left', minWidth: 160, fontSize: 10,
              textTransform: 'uppercase', letterSpacing: '0.06em',
            }}>
              Task
            </th>
            {sortedRuns.map((run) => {
              const sc = RUN_STATE_COLORS[run.State] ?? { color: 'var(--color-text-muted)', bg: 'transparent' };
              const isSelected = selectedRun === run.RunID;
              return (
                <th
                  key={run.RunID}
                  onClick={() => onRunClick(run.RunID)}
                  style={{
                    borderLeft: '1px solid var(--color-border)',
                    borderBottom: `2px solid ${isSelected ? 'var(--color-accent)' : 'var(--color-border)'}`,
                    padding: '5px 6px', textAlign: 'center', cursor: 'pointer',
                    minWidth: 62, background: isSelected ? 'rgba(0,207,255,0.04)' : 'var(--color-bg-surface)',
                    transition: 'all 0.1s',
                  }}
                >
                  <div style={{ fontFamily: 'var(--font-mono)', color: 'var(--color-text-muted)', fontSize: 9.5, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', maxWidth: 56, margin: '0 auto' }} title={run.RunID}>
                    {run.RunID.replace('scheduled__', '').replace('manual__', 'M').substring(0, 8)}
                  </div>
                  <div style={{ display: 'inline-block', marginTop: 3, padding: '1px 5px', borderRadius: 3, fontSize: 9, fontFamily: 'var(--font-mono)', color: sc.color, background: sc.bg, textTransform: 'uppercase', letterSpacing: '0.04em' }}>
                    {run.State}
                  </div>
                </th>
              );
            })}
          </tr>
        </thead>
        <tbody>
          {topoOrder.map((taskId, rowIdx) => (
            <tr key={taskId}>
              <td style={{
                position: 'sticky', left: 0, zIndex: 10,
                background: rowIdx % 2 === 0 ? 'var(--color-bg-base)' : 'var(--color-bg-surface)',
                borderRight: '1px solid var(--color-border)',
                borderTop: '1px solid var(--color-border)',
                padding: '6px 14px', fontFamily: 'var(--font-mono)',
                color: 'var(--color-text-secondary)', fontSize: 11, whiteSpace: 'nowrap',
              }}>
                {taskId}
              </td>
              {sortedRuns.map((run) => {
                const s = (taskStatesByRun[run.RunID]?.[taskId] ?? 'none') as TaskState;
                const hex = STATE_HEX[s] ?? '#2a3a4e';
                return (
                  <td
                    key={run.RunID}
                    onClick={() => onCellClick(run.RunID, taskId)}
                    title={`${taskId}: ${s}`}
                    style={{
                      borderTop: '1px solid var(--color-border)',
                      borderLeft: '1px solid var(--color-border)',
                      cursor: 'pointer', padding: 0, textAlign: 'center',
                      background: rowIdx % 2 === 0 ? 'var(--color-bg-base)' : 'var(--color-bg-surface)',
                    }}
                  >
                    <div style={{
                      margin: '5px auto',
                      width: 24, height: 24,
                      borderRadius: 3,
                      background: s === 'none' ? 'transparent' : hex,
                      border: s === 'none' ? '1px solid var(--color-border)' : 'none',
                      opacity: s === 'none' ? 0.3 : 0.85,
                      transition: 'opacity 0.15s',
                    }} />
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
