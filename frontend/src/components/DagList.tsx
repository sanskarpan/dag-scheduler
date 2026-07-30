import { useDags } from '../api/queries';
import { clsx } from 'clsx';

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

  if (isLoading) return <div className="text-slate-400 p-4">Loading...</div>;

  return (
    <div data-testid="dag-list" className="flex flex-col gap-1 p-2">
      {dags.map((d) => (
        <button
          key={d.dag_id}
          data-testid="dag-item"
          onClick={() => onSelect(d.dag_id)}
          className={clsx(
            'text-left px-3 py-2 rounded-lg text-sm transition-colors',
            selected === d.dag_id
              ? 'bg-sky-900 text-sky-100 border border-sky-600'
              : 'bg-slate-800 text-slate-300 hover:bg-slate-700',
          )}
        >
          <div className="font-mono font-medium">{d.dag_id}</div>
          {d.description && (
            <div className="text-xs text-slate-400 truncate mt-0.5">{d.description}</div>
          )}
          <div className="flex gap-2 mt-1">
            {d.schedule && (
              <span className="text-[10px] bg-slate-700 px-1.5 py-0.5 rounded font-mono">{d.schedule}</span>
            )}
            {d.paused && (
              <span className="text-[10px] bg-amber-900 text-amber-300 px-1.5 py-0.5 rounded">paused</span>
            )}
          </div>
        </button>
      ))}
    </div>
  );
}
