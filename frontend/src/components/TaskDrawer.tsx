import { useEffect, useRef, useState } from 'react';
import { useTaskInstance } from '../api/queries';
import { useEventStore } from '../store/events';
import { formatDuration, formatRelativeTime, STATE_HEX } from '../lib/format';
import type { TriggerTrace, TaskInstance } from '../api/types';
import { LogViewer } from './LogViewer';
import { useQueryClient } from '@tanstack/react-query';
import { api } from '../api/client';
import { toast } from './Toast';
import { X, TerminalSquare, RefreshCw, CheckCircle, XCircle } from 'lucide-react';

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
    function onKey(e: KeyboardEvent) { if (e.key === 'Escape') onClose(); }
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

  const stateColor = taskInstance ? (STATE_HEX[taskInstance.State] ?? '#2a3a4e') : '#2a3a4e';

  return (
    <div data-testid="task-drawer" style={{ position: 'fixed', inset: 0, zIndex: 50, display: 'flex', justifyContent: 'flex-end' }}>
      <div onClick={onClose} style={{ position: 'absolute', inset: 0, background: 'rgba(0,0,0,0.65)', backdropFilter: 'blur(2px)' }} />
      <div
        ref={drawerRef}
        className="drawer-enter"
        style={{
          position: 'relative', width: 400,
          background: 'var(--color-bg-surface)',
          borderLeft: '1px solid var(--color-border)',
          display: 'flex', flexDirection: 'column', overflow: 'hidden',
          boxShadow: '-24px 0 80px rgba(0,0,0,0.6)',
        }}
      >
        {/* Header */}
        <div style={{
          padding: '14px 16px', borderBottom: '1px solid var(--color-border)',
          display: 'flex', alignItems: 'flex-start', justifyContent: 'space-between',
          background: 'var(--color-bg-elevated)', flexShrink: 0,
        }}>
          <div style={{ minWidth: 0, flex: 1, marginRight: 8 }}>
            <div style={{ fontSize: 10, color: 'var(--color-text-muted)', fontFamily: 'var(--font-mono)', marginBottom: 5, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              {dagId} / {runId.replace(/^(scheduled__|manual__)/, '').substring(0, 14)}
            </div>
            <div style={{ fontFamily: 'var(--font-mono)', fontSize: 15, fontWeight: 700, color: 'var(--color-text-primary)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
              {taskId}
            </div>
            {taskInstance && (
              <div style={{ display: 'flex', alignItems: 'center', gap: 6, marginTop: 7 }}>
                <div style={{ width: 8, height: 8, borderRadius: '50%', background: stateColor, flexShrink: 0 }} />
                <span style={{ fontFamily: 'var(--font-mono)', fontSize: 11, color: stateColor }}>
                  {taskInstance.State.replace(/_/g, ' ')}
                </span>
                {taskInstance.Reason && (
                  <span style={{ fontSize: 10.5, color: 'var(--color-text-muted)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                    — {taskInstance.Reason}
                  </span>
                )}
              </div>
            )}
          </div>
          <button
            onClick={onClose}
            style={{ background: 'none', border: 'none', cursor: 'pointer', color: 'var(--color-text-muted)', padding: 4, borderRadius: 4, display: 'flex', alignItems: 'center', flexShrink: 0 }}
          >
            <X size={15} />
          </button>
        </div>

        {/* Body */}
        <div style={{ flex: 1, overflowY: 'auto', minHeight: 0 }}>
          {isLoading && (
            <div style={{ padding: 20, fontSize: 12, color: 'var(--color-text-muted)' }}>Loading...</div>
          )}
          {taskInstance && (
            <div style={{ padding: 16 }}>
              <Section title="Timing">
                {taskInstance.QueuedAt && <Row label="Queued" value={formatRelativeTime(taskInstance.QueuedAt)} />}
                {taskInstance.StartedAt && <Row label="Started" value={formatRelativeTime(taskInstance.StartedAt)} />}
                {taskInstance.EndedAt && <Row label="Ended" value={formatRelativeTime(taskInstance.EndedAt)} />}
                {taskInstance.Duration > 0 && <Row label="Duration" value={formatDuration(taskInstance.Duration)} />}
                {taskInstance.TryNumber > 0 && <Row label="Attempt" value={`${taskInstance.TryNumber} / ${taskInstance.MaxRetries}`} />}
              </Section>

              <Section title="Config">
                <Row label="Operator" value={taskInstance.Operator} />
                <Row label="Pool" value={taskInstance.Pool} />
                <Row label="Priority" value={String(taskInstance.Priority)} />
                {taskInstance.WorkerID && <Row label="Worker" value={taskInstance.WorkerID} />}
              </Section>

              {trace && <TriggerTraceSection trace={trace} />}

              <div style={{ marginTop: 16 }}>
                <div style={{ fontSize: 10, fontWeight: 600, color: 'var(--color-text-muted)', textTransform: 'uppercase', letterSpacing: '0.1em', marginBottom: 10 }}>
                  Actions
                </div>
                <div style={{ display: 'flex', flexWrap: 'wrap', gap: 6 }}>
                  <ActionBtn icon={<TerminalSquare size={11} />} label={showLogs ? 'Hide Logs' : 'Logs'} onClick={() => setShowLogs((v) => !v)} active={showLogs} />
                  <ActionBtn icon={<RefreshCw size={11} />} label="Clear" onClick={() => doAction('Clear Task', () => api.clearTask(dagId, runId, taskId))} disabled={actionBusy} variant="warn" />
                  <ActionBtn icon={<CheckCircle size={11} />} label="Success" onClick={() => doAction('Mark Success', () => api.markTask(dagId, runId, taskId, 'success'))} disabled={actionBusy} variant="success" />
                  <ActionBtn icon={<XCircle size={11} />} label="Failed" onClick={() => doAction('Mark Failed', () => api.markTask(dagId, runId, taskId, 'failed'))} disabled={actionBusy} variant="danger" />
                </div>
              </div>

              {showLogs && (
                <div style={{ marginTop: 14, height: 220, border: '1px solid var(--color-border)', borderRadius: 4, overflow: 'hidden' }}>
                  <LogViewer dagId={dagId} runId={runId} taskId={taskId} follow={taskInstance?.State === 'running'} />
                </div>
              )}
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

function Section({ title, children }: { title: string; children: React.ReactNode }) {
  return (
    <div style={{ marginBottom: 14 }}>
      <div style={{ fontSize: 10, fontWeight: 600, color: 'var(--color-text-muted)', textTransform: 'uppercase', letterSpacing: '0.1em', marginBottom: 7 }}>
        {title}
      </div>
      <div style={{ background: 'var(--color-bg-elevated)', borderRadius: 4, border: '1px solid var(--color-border)', overflow: 'hidden' }}>
        {children}
      </div>
    </div>
  );
}

function Row({ label, value }: { label: string; value: string }) {
  return (
    <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', padding: '6px 12px', borderBottom: '1px solid var(--color-border-muted)' }}>
      <span style={{ fontSize: 11, color: 'var(--color-text-muted)' }}>{label}</span>
      <span style={{ fontSize: 11, color: 'var(--color-text-primary)', fontFamily: 'var(--font-mono)' }}>{value}</span>
    </div>
  );
}

function TriggerTraceSection({ trace }: { trace: TriggerTrace }) {
  return (
    <div style={{ marginBottom: 14 }}>
      <div style={{ fontSize: 10, fontWeight: 600, color: 'var(--color-text-muted)', textTransform: 'uppercase', letterSpacing: '0.1em', marginBottom: 7 }}>
        Trigger Trace
      </div>
      <div style={{ background: 'var(--color-bg-elevated)', borderRadius: 4, border: '1px solid var(--color-border)', padding: '10px 12px', fontFamily: 'var(--font-mono)', fontSize: 11 }}>
        <div style={{ display: 'flex', gap: 10, marginBottom: 5 }}>
          <span style={{ color: 'var(--color-text-muted)' }}>rule</span>
          <span style={{ color: 'var(--color-accent)' }}>{trace.rule}</span>
        </div>
        <div style={{ display: 'flex', gap: 10, marginBottom: 10 }}>
          <span style={{ color: 'var(--color-text-muted)' }}>decision</span>
          <span style={{ color: decisionColor(trace.decision) }}>{trace.decision}</span>
        </div>
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 3 }}>
          {Object.entries(trace.counts).map(([k, v]) => (
            <div key={k} style={{ display: 'flex', justifyContent: 'space-between', padding: '3px 7px', background: 'rgba(255,255,255,0.025)', borderRadius: 3 }}>
              <span style={{ color: 'var(--color-text-muted)', fontSize: 10 }}>{k}</span>
              <span style={{ color: 'var(--color-text-primary)', fontSize: 10 }}>{String(v)}</span>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

function ActionBtn({ icon, label, onClick, disabled, variant, active }: {
  icon: React.ReactNode; label: string; onClick: () => void;
  disabled?: boolean; variant?: 'warn' | 'success' | 'danger'; active?: boolean;
}) {
  const colors: Record<string, { border: string; color: string; bg: string }> = {
    default: { border: 'var(--color-border)', color: 'var(--color-text-secondary)', bg: 'transparent' },
    active:  { border: 'var(--color-accent)', color: 'var(--color-accent)', bg: 'var(--color-accent-dim)' },
    warn:    { border: 'rgba(245,158,11,0.3)', color: '#f59e0b', bg: 'rgba(245,158,11,0.05)' },
    success: { border: 'rgba(38,166,65,0.4)', color: '#52be80', bg: 'rgba(38,166,65,0.06)' },
    danger:  { border: 'rgba(217,63,76,0.4)', color: '#f1948a', bg: 'rgba(217,63,76,0.06)' },
  };
  const c = active ? colors.active : colors[variant ?? 'default']!;
  return (
    <button
      onClick={onClick}
      disabled={disabled}
      style={{
        display: 'flex', alignItems: 'center', gap: 5, padding: '5px 10px',
        borderRadius: 4, border: `1px solid ${c.border}`, background: c.bg, color: c.color,
        fontSize: 11, fontFamily: 'var(--font-sans)', cursor: disabled ? 'not-allowed' : 'pointer',
        opacity: disabled ? 0.5 : 1, transition: 'all 0.12s',
      }}
    >
      {icon}{label}
    </button>
  );
}

function decisionColor(d: string): string {
  switch (d) {
    case 'run': return '#52be80';
    case 'skip': return '#bb8fce';
    case 'upstream_failed': return '#f0b27a';
    default: return 'var(--color-text-muted)';
  }
}
