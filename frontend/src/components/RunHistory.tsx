import { useRuns } from '../api/queries';
import type { RunState } from '../api/types';

interface Props {
  dagId: string;
  onSelect: (runId: string) => void;
  selected?: string;
}

const RUN_STATE_COLORS: Record<RunState, string> = {
  queued: 'bg-indigo-900 text-indigo-300',
  running: 'bg-emerald-900 text-emerald-300',
  success: 'bg-green-900 text-green-300',
  failed: 'bg-red-900 text-red-300',
};

export function RunHistory({ dagId, onSelect, selected }: Props) {
  const { data: runs = [] } = useRuns(dagId);

  return (
    <div className="flex flex-col gap-1 p-2 flex-1 overflow-y-auto">
      {[...(runs as Record<string, unknown>[])].reverse().map((run) => (
        <button
          key={run['RunID'] as string}
          data-testid="run-item"
          onClick={() => onSelect(run['RunID'] as string)}
          className={`text-left px-3 py-2 rounded-lg text-xs transition-colors ${
            selected === (run['RunID'] as string)
              ? 'bg-sky-900 border border-sky-600'
              : 'bg-slate-800 hover:bg-slate-700'
          }`}
        >
          <div className="flex items-center justify-between gap-2">
            <span className="font-mono text-slate-300 truncate flex-1">{run['RunID'] as string}</span>
            <span className={`px-1.5 py-0.5 rounded text-[10px] flex-shrink-0 ${RUN_STATE_COLORS[run['State'] as RunState] ?? 'bg-slate-700 text-slate-300'}`}>
              {run['State'] as string}
            </span>
          </div>
          <div className="text-slate-500 mt-0.5">
            {new Date(run['LogicalDate'] as string).toLocaleString()}
          </div>
        </button>
      ))}
      {runs.length === 0 && (
        <div className="text-slate-500 text-xs p-2">No runs yet</div>
      )}
    </div>
  );
}
