import { useState } from 'react';
import { useDags } from '../api/queries';
import { Circle } from 'lucide-react';

interface DagItem {
  dag_id: string;
  description?: string;
  schedule?: string;
  paused?: boolean;
}

interface Props {
  onSelect: (dagId: string) => void;
  selected?: string;
}

export function DagList({ onSelect, selected }: Props) {
  const { data: rawDags = [], isLoading } = useDags();
  const dags = rawDags as DagItem[];

  if (isLoading) {
    return (
      <div style={{ padding: '4px 8px' }}>
        {[1, 2, 3].map((i) => (
          <div key={i} style={{ height: 38, background: 'var(--color-bg-elevated)', borderRadius: 4, marginBottom: 3, opacity: 1 - i * 0.25 }} />
        ))}
      </div>
    );
  }

  return (
    <div data-testid="dag-list" style={{ padding: '4px 8px' }}>
      {dags.map((d) => (
        <DagEntry key={d.dag_id} dag={d} selected={selected === d.dag_id} onSelect={onSelect} />
      ))}
    </div>
  );
}

function DagEntry({ dag, selected, onSelect }: { dag: DagItem; selected: boolean; onSelect: (id: string) => void }) {
  const [hovered, setHovered] = useState(false);
  return (
    <button
      data-testid="dag-item"
      onClick={() => onSelect(dag.dag_id)}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
      style={{
        display: 'block', width: '100%', textAlign: 'left',
        padding: '7px 10px', borderRadius: 4, border: 'none', cursor: 'pointer', marginBottom: 2,
        background: selected ? 'var(--color-accent-dim)' : hovered ? 'rgba(255,255,255,0.025)' : 'transparent',
        borderLeft: selected ? '2px solid var(--color-accent)' : '2px solid transparent',
        transition: 'all 0.1s',
      }}
    >
      <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
        <Circle
          size={6}
          strokeWidth={0}
          style={{ flexShrink: 0, fill: dag.paused ? '#f59e0b' : '#26a641' }}
        />
        <span style={{
          fontFamily: 'var(--font-mono)', fontSize: 11.5, fontWeight: 500,
          color: selected ? 'var(--color-accent)' : 'var(--color-text-primary)',
          overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', flex: 1,
        }}>
          {dag.dag_id}
        </span>
      </div>
      {dag.description && (
        <div style={{ fontSize: 10.5, color: 'var(--color-text-muted)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap', paddingLeft: 12, marginTop: 2 }}>
          {dag.description}
        </div>
      )}
      {dag.schedule && (
        <div style={{ paddingLeft: 12, marginTop: 3 }}>
          <span style={{ fontSize: 9.5, fontFamily: 'var(--font-mono)', color: 'var(--color-text-muted)', background: 'var(--color-bg-elevated)', padding: '1px 5px', borderRadius: 2 }}>
            {dag.schedule}
          </span>
        </div>
      )}
    </button>
  );
}
