import { useEffect, useRef, useState } from 'react';
import { useTaskInstance } from '../api/queries';
import { useEventStore } from '../store/events';
import { formatDuration, formatRelativeTime, STATE_HEX } from '../lib/format';
import type { TriggerTrace, TaskInstance } from '../api/types';
import { LogViewer } from './LogViewer';
import { useQueryClient } from '@tanstack/react-query';
import { api } from '../api/client';
import { toast } from './Toast';

interface Props {
  dagId: string;
  runId: string;
  taskId: string;
  onClose: () => void;
}

export function TaskDrawer({ dagId, runId, taskId, onClose }: Props) {
  const { data: ti, isLoading } = useTaskInstance(dagId, runId, taskId);
  const taskInstance = ti as TaskInstance | undefined;
  const trace = useEventStore((s) => s.triggerTraces[`${dagId}:${runId}:${taskId}`]);
  const drawerRef = useRef<HTMLDivElement>(null);
  const [showLogs, setShowLogs] = useState(false);
  const [actionBusy, setActionBusy] = useState(false);
  const qc = useQueryClient();

  useEffect(() => {
    function onKey(e: KeyboardEvent) {
      if (e.key === 'Escape') onClose();
    }
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [onClose]);

  async function doAction(label: string, fn: () => Promise<unknown>) {
    setActionBusy(true);
    try {
      await fn();
      qc.invalidateQueries({ queryKey: ['taskInstance', dagId, runId, taskId] });
      qc.invalidateQueries({ queryKey: ['runWithTasks', dagId, runId] });
      toast(`${label} succeeded`, 'success');
    } catch (e) {
      toast(`${label} failed: ${e instanceof Error ? e.message : String(e)}`, 'error');
    } finally {
      setActionBusy(false);
    }
  }

  return (
    <div data-testid="task-drawer" className="fixed inset-0 z-50 flex justify-end">
      <div className="absolute inset-0 bg-black/50" onClick={onClose} />
      <div
        ref={drawerRef}
        className="relative w-96 bg-slate-900 border-l border-slate-700 flex flex-col overflow-y-auto shadow-2xl"
      >
        {/* Header */}
        <div className="flex items-center justify-between px-4 py-3 border-b border-slate-700 sticky top-0 bg-slate-900 z-10">
          <div>
            <div className="text-xs text-slate-500 font-mono">{dagId} / {runId}</div>
            <div className="font-mono font-bold text-slate-100">{taskId}</div>
          </div>
          <button onClick={onClose} className="text-slate-400 hover:text-white text-xl leading-none">&times;</button>
        </div>

        {isLoading && <div className="p-4 text-slate-400">Loading...</div>}

        {taskInstance && (
          <div className="flex-1 p-4 space-y-4">
            {/* State badge */}
            <div className="flex items-center gap-2">
              <div
                className="w-3 h-3 rounded-full flex-shrink-0"
                style={{ backgroundColor: STATE_HEX[taskInstance.State] ?? '#475569' }}
              />
              <span className="font-mono text-sm text-slate-100">{taskInstance.State}</span>
              {taskInstance.Reason && (
                <span className="text-xs text-slate-400 truncate">— {taskInstance.Reason}</span>
              )}
            </div>

            {/* Timings */}
            <Section title="Timings">
              {taskInstance.QueuedAt && <Row label="Queued" value={formatRelativeTime(taskInstance.QueuedAt)} />}
              {taskInstance.StartedAt && <Row label="Started" value={formatRelativeTime(taskInstance.StartedAt)} />}
              {taskInstance.EndedAt && <Row label="Ended" value={formatRelativeTime(taskInstance.EndedAt)} />}
              {taskInstance.Duration > 0 && <Row label="Duration" value={formatDuration(taskInstance.Duration)} />}
              {taskInstance.TryNumber > 0 && (
                <Row label="Try" value={`${taskInstance.TryNumber} / ${taskInstance.MaxRetries}`} />
              )}
            </Section>

            {/* Config */}
            <Section title="Config">
              <Row label="Operator" value={taskInstance.Operator} />
              <Row label="Pool" value={taskInstance.Pool} />
              <Row label="Priority" value={String(taskInstance.Priority)} />
            </Section>

            {/* Trigger rule trace */}
            {trace && <TriggerTracePanel trace={trace} />}

            {/* Actions */}
            <Section title="Actions">
              <div className="flex flex-wrap gap-2">
                <button
                  onClick={() => setShowLogs((v) => !v)}
                  className="px-3 py-1.5 text-xs bg-slate-700 hover:bg-slate-600 rounded transition-colors text-slate-200"
                >
                  {showLogs ? 'Hide Logs' : 'View Logs'}
                </button>
                <button
                  disabled={actionBusy}
                  onClick={() => doAction('Clear Task', () => api.clearTask(dagId, runId, taskId))}
                  className="px-3 py-1.5 text-xs bg-amber-800 hover:bg-amber-700 disabled:opacity-50 rounded transition-colors text-amber-100"
                >
                  Clear Task
                </button>
                <button
                  disabled={actionBusy}
                  onClick={() => doAction('Mark Success', () => api.markTask(dagId, runId, taskId, 'success'))}
                  className="px-3 py-1.5 text-xs bg-green-800 hover:bg-green-700 disabled:opacity-50 rounded transition-colors text-green-100"
                >
                  Mark Success
                </button>
                <button
                  disabled={actionBusy}
                  onClick={() => doAction('Mark Failed', () => api.markTask(dagId, runId, taskId, 'failed'))}
                  className="px-3 py-1.5 text-xs bg-red-800 hover:bg-red-700 disabled:opacity-50 rounded transition-colors text-red-100"
                >
                  Mark Failed
                </button>
              </div>
            </Section>
            {showLogs && (
              <div className="h-48 border border-slate-700 rounded overflow-hidden">
                <LogViewer
                  dagId={dagId}
                  runId={runId}
                  taskId={taskId}
                  follow={taskInstance?.State === 'running'}
                />
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}

function Section({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <div>
      <div className="text-xs font-medium text-slate-500 uppercase tracking-wider mb-2">{title}</div>
      <div className="space-y-1">{children}</div>
    </div>
  );
}

function Row({ label, value }: { label: string; value: string }) {
  return (
    <div className="flex justify-between text-xs">
      <span className="text-slate-400">{label}</span>
      <span className="text-slate-200 font-mono">{value}</span>
    </div>
  );
}

function TriggerTracePanel({ trace }: { trace: TriggerTrace }) {
  return (
    <div className="bg-slate-800 rounded p-3 text-xs font-mono space-y-1">
      <div className="text-slate-400 uppercase text-[10px] tracking-wider mb-2">Trigger Rule Trace</div>
      <div><span className="text-slate-500">rule:</span> <span className="text-sky-300">{trace.rule}</span></div>
      <div>
        <span className="text-slate-500">decision:</span>{' '}
        <span className={decisionColor(trace.decision)}>{trace.decision}</span>
      </div>
      <div className="mt-2 text-slate-500">counts:</div>
      {Object.entries(trace.counts).map(([k, v]) => (
        <div key={k} className="pl-2">
          <span className="text-slate-500">{k}:</span> <span className="text-slate-200">{String(v)}</span>
        </div>
      ))}
    </div>
  );
}

function decisionColor(d: string): string {
  switch (d) {
    case 'run': return 'text-green-400';
    case 'skip': return 'text-pink-400';
    case 'upstream_failed': return 'text-orange-400';
    default: return 'text-slate-400';
  }
}
