import { useState } from 'react';
import { useRuns } from '../api/queries';
import type { RunState } from '../api/types';

interface Props {
  dagId: string;
  onSelect: (runId: string) => void;
  selected?: string;
}

const STATE_DOT: Record<RunState, string> = {
  queued:  '#6e40c9',
  running: '#00cfff',
  success: '#26a641',
  failed:  '#d93f4c',
};

export function RunHistory({ dagId, onSelect, selected }: Props) {
  const { data: runs = [] } = useRuns(dagId);
  const list = [...(runs as Record<string, unknown>[])].reverse();

  if (list.length === 0) {
    return (
      <div style={{ padding: '12px 14px', fontSize: 11, color: 'var(--color-text-muted)' }}>
        No runs yet
      </div>
    );
  }

  return (
    <div style={{ padding: '4px 8px' }}>
      {list.map((run) => (
        <RunItem
          key={run['RunID'] as string}
          run={run}
          selected={selected === (run['RunID'] as string)}
          onSelect={onSelect}
        />
      ))}
    </div>
  );
}

function RunItem({ run, selected, onSelect }: { run: Record<string, unknown>; selected: boolean; onSelect: (id: string) => void }) {
  const [hovered, setHovered] = useState(false);
  const runId = run['RunID'] as string;
  const state = run['State'] as RunState;
  const date = new Date(run['LogicalDate'] as string);
  const dot = STATE_DOT[state] ?? '#2a3a4e';
  const isRunning = state === 'running';

  const shortId = runId.replace(/^(scheduled__|manual__)/, '').substring(0, 10);

  return (
    <button
      data-testid="run-item"
      onClick={() => onSelect(runId)}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
      style={{
        display: 'block', width: '100%', textAlign: 'left',
        padding: '7px 10px', borderRadius: 4, border: 'none', cursor: 'pointer', marginBottom: 2,
        background: selected ? 'var(--color-accent-dim)' : hovered ? 'rgba(255,255,255,0.025)' : 'transparent',
        borderLeft: selected ? '2px solid var(--color-accent)' : `2px solid ${dot}`,
        transition: 'all 0.1s',
      }}
    >
      <div style={{ display: 'flex', alignItems: 'center', gap: 6, marginBottom: 2 }}>
        <div style={{
          width: 6, height: 6, borderRadius: '50%', background: dot, flexShrink: 0,
          ...(isRunning ? { animation: 'status-blink 1.4s ease-in-out infinite' } : {}),
        }} />
        <span style={{ fontFamily: 'var(--font-mono)', fontSize: 10.5, color: selected ? 'var(--color-accent)' : 'var(--color-text-primary)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', flex: 1 }}>
          {shortId}
        </span>
        <span style={{ fontSize: 9.5, fontFamily: 'var(--font-mono)', color: dot, flexShrink: 0, textTransform: 'uppercase', letterSpacing: '0.04em' }}>
          {state}
        </span>
      </div>
      <div style={{ fontSize: 10, color: 'var(--color-text-muted)', paddingLeft: 12 }}>
        {date.toLocaleDateString(undefined, { month: 'short', day: 'numeric' })} {date.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' })}
      </div>
    </button>
  );
}
