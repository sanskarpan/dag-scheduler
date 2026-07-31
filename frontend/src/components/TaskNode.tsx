import { Handle, Position, type NodeProps } from '@xyflow/react';
import {
  Terminal, Globe, Code2, Eye, GitBranch, Circle, HelpCircle,
} from 'lucide-react';
import type { TaskNodeData } from '../api/types';
import { formatDuration } from '../lib/format';

const STATE_COLORS: Record<string, { border: string; text: string; dot: string; bg: string }> = {
  none:              { bg: '#0d1320', border: '#1e2a3a', text: '#6b7f96', dot: '#2a3a4e' },
  scheduled:         { bg: '#0d1a26', border: '#1a5276', text: '#5dade2', dot: '#1a5276' },
  queued:            { bg: '#130d20', border: '#4a235a', text: '#bb8fce', dot: '#4a235a' },
  running:           { bg: '#001e2e', border: '#00cfff', text: '#00cfff', dot: '#00cfff' },
  success:           { bg: '#0d1f14', border: '#1a6e30', text: '#52be80', dot: '#26a641' },
  failed:            { bg: '#200d0d', border: '#7b241c', text: '#f1948a', dot: '#d93f4c' },
  upstream_failed:   { bg: '#1f1508', border: '#873600', text: '#f0b27a', dot: '#db6d28' },
  skipped:           { bg: '#111820', border: '#2e4057', text: '#7f8c8d', dot: '#546e7a' },
  up_for_retry:      { bg: '#1f1a08', border: '#7d6608', text: '#f7dc6f', dot: '#d4ac0d' },
  up_for_reschedule: { bg: '#0d1f1e', border: '#148f77', text: '#76d7c4', dot: '#1abc9c' },
  deferred:          { bg: '#150d20', border: '#6c3483', text: '#c39bd3', dot: '#8e44ad' },
};

function OperatorIcon({ type }: { type: string }) {
  const sz = 12;
  switch (type) {
    case 'shell':   return <Terminal size={sz} />;
    case 'http':    return <Globe size={sz} />;
    case 'python':  return <Code2 size={sz} />;
    case 'sensor':  return <Eye size={sz} />;
    case 'branch':  return <GitBranch size={sz} />;
    case 'noop':    return <Circle size={sz} />;
    default:        return <HelpCircle size={sz} />;
  }
}

export function TaskNode({ data, selected }: NodeProps) {
  const d = data as TaskNodeData;
  const c = STATE_COLORS[d.state] ?? STATE_COLORS['none']!;
  const isRunning = d.state === 'running';

  return (
    <div
      style={{
        width: 188,
        background: c.bg,
        border: `1px solid ${c.border}`,
        borderRadius: 5,
        padding: '8px 10px',
        cursor: 'pointer',
        boxShadow: selected
          ? `0 0 0 1px var(--color-accent), 0 0 12px rgba(0,207,255,0.15)`
          : isRunning
            ? `0 0 8px rgba(0,207,255,0.2)`
            : 'none',
        transition: 'box-shadow 0.15s',
        position: 'relative',
        overflow: 'hidden',
      }}
    >
      {/* Running animated top stripe */}
      {isRunning && (
        <div style={{
          position: 'absolute', top: 0, left: 0, right: 0, height: 2,
          background: 'var(--color-accent)',
          animation: 'status-blink 1.4s ease-in-out infinite',
        }} />
      )}

      <Handle type="target" position={Position.Left} style={{ background: '#1e2a3a', border: '1px solid #2a3a4e', width: 8, height: 8, borderRadius: 2 }} />

      {/* Header: icon + task name */}
      <div style={{ display: 'flex', alignItems: 'center', gap: 6, marginBottom: 5 }}>
        <span style={{ color: c.text, flexShrink: 0, opacity: 0.8 }}>
          <OperatorIcon type={d.operator} />
        </span>
        <span style={{
          fontFamily: 'var(--font-mono)', fontSize: 11.5, fontWeight: 600,
          color: c.text, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', flex: 1,
        }}>
          {d.taskId}
        </span>
      </div>

      {/* State row */}
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 4 }}>
          <div style={{
            width: 6, height: 6, borderRadius: '50%', background: c.dot, flexShrink: 0,
            ...(isRunning ? { animation: 'status-blink 1.4s ease-in-out infinite' } : {}),
          }} />
          <span style={{ fontSize: 10, color: c.text, fontFamily: 'var(--font-mono)', opacity: 0.9 }}>
            {d.state.replace(/_/g, ' ')}
          </span>
        </div>
        <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
          {d.tryNumber > 0 && (
            <span style={{ fontSize: 9, color: '#d4ac0d', fontFamily: 'var(--font-mono)' }}>
              {d.tryNumber}/{d.maxRetries}
            </span>
          )}
          {d.duration != null && d.duration > 0 && (
            <span style={{ fontSize: 9, color: 'var(--color-text-muted)', fontFamily: 'var(--font-mono)' }}>
              {formatDuration(d.duration)}
            </span>
          )}
        </div>
      </div>

      {/* Trigger rule (non-default) */}
      {d.triggerRule && d.triggerRule !== 'all_success' && (
        <div style={{ marginTop: 4, fontSize: 9, color: 'var(--color-text-muted)', fontFamily: 'var(--font-mono)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
          {d.triggerRule}
        </div>
      )}

      <Handle type="source" position={Position.Right} style={{ background: '#1e2a3a', border: '1px solid #2a3a4e', width: 8, height: 8, borderRadius: 2 }} />
    </div>
  );
}
