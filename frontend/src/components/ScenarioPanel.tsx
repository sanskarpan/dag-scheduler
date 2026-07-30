import { useState } from 'react';
import { useScenarios, useMetrics, usePools, useDeadLetter } from '../api/queries';
import { api } from '../api/client';
import { useQueryClient } from '@tanstack/react-query';

export function ScenarioPanel() {
  const { data: scenarios = [] } = useScenarios();
  const { data: metrics } = useMetrics();
  const { data: pools } = usePools();
  const { data: deadLetter = [] } = useDeadLetter();
  const [selected, setSelected] = useState('');
  const [running, setRunning] = useState(false);
  const [lastResult, setLastResult] = useState<unknown>(null);
  const qc = useQueryClient();

  async function runScenario() {
    if (!selected || running) return;
    setRunning(true);
    try {
      const result = await api.runScenario(selected);
      setLastResult(result);
      qc.invalidateQueries({ queryKey: ['runs'] });
      qc.invalidateQueries({ queryKey: ['dags'] });
    } catch (e: unknown) {
      setLastResult({ error: e instanceof Error ? e.message : String(e) });
    } finally {
      setRunning(false);
    }
  }

  const scenarioList = scenarios as string[];
  const poolsData = pools as Record<string, { Used: number; Total: number }> | undefined;
  const deadLetterList = deadLetter as any[];
  const metricsData = metrics as Record<string, unknown> | undefined;

  return (
    <div data-testid="scenario-panel" className="p-4 space-y-6">
      {/* Scenario runner */}
      <div>
        <h2 className="text-sm font-medium text-slate-400 uppercase tracking-wider mb-3">Scenarios</h2>
        <div className="flex gap-2 flex-wrap mb-3">
          <select
            value={selected}
            onChange={(e) => setSelected(e.target.value)}
            className="bg-slate-800 border border-slate-700 text-slate-200 text-sm rounded px-3 py-1.5 flex-1 min-w-0"
          >
            <option value="">Select scenario...</option>
            {scenarioList.map((s) => (
              <option key={s} value={s}>{s.replace(/_/g, ' ')}</option>
            ))}
          </select>
          <button
            onClick={runScenario}
            disabled={!selected || running}
            className="px-4 py-1.5 bg-sky-700 hover:bg-sky-600 disabled:opacity-50 rounded text-sm text-white"
          >
            {running ? 'Running...' : '▶ Run'}
          </button>
        </div>
        {lastResult !== null && (
          <div className="bg-slate-800 rounded p-2 text-xs font-mono text-slate-300">
            {JSON.stringify(lastResult, null, 2)}
          </div>
        )}
      </div>

      {/* Metrics */}
      {metricsData && (
        <div>
          <h2 className="text-sm font-medium text-slate-400 uppercase tracking-wider mb-3">Metrics</h2>
          <div className="grid grid-cols-2 gap-2">
            {Object.entries(metricsData).filter(([k]) => k !== 'pools').map(([k, v]) => (
              <div key={k} className="bg-slate-800 rounded p-2">
                <div className="text-xs text-slate-500">{k.replace(/_/g, ' ')}</div>
                <div className="text-lg font-mono text-slate-200">{String(v)}</div>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Pools */}
      {poolsData && (
        <div>
          <h2 className="text-sm font-medium text-slate-400 uppercase tracking-wider mb-3">Pools</h2>
          <div className="space-y-2">
            {Object.entries(poolsData).map(([name, stats]) => (
              <div key={name}>
                <div className="flex justify-between text-xs text-slate-400 mb-1">
                  <span className="font-mono">{name}</span>
                  <span>{stats.Used}/{stats.Total} slots</span>
                </div>
                <div className="bg-slate-700 rounded-full h-2">
                  <div
                    className="bg-sky-500 h-2 rounded-full transition-all"
                    style={{ width: `${Math.min((stats.Used / stats.Total) * 100, 100)}%` }}
                  />
                </div>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Dead letter queue */}
      {deadLetterList.length > 0 && (
        <div>
          <h2 className="text-sm font-medium text-red-400 uppercase tracking-wider mb-3">
            Dead Letter Queue ({deadLetterList.length})
          </h2>
          <div className="space-y-1">
            {deadLetterList.map((e, i) => {
              const k = e.Key;
              const keyStr = k ? `${k.DagID}/${k.RunID}/${k.TaskID}/${k.TryNumber}` : '';
              return (
                <div key={i} className="bg-red-900/30 border border-red-800 rounded p-2 text-xs font-mono">
                  <div className="flex items-center justify-between gap-2">
                    <div>
                      <div className="text-red-300">{k?.TaskID ?? JSON.stringify(k)}</div>
                      <div className="text-red-400/70">{e.Reason}</div>
                    </div>
                    {keyStr && (
                      <button
                        onClick={async () => {
                          await api.replayDeadLetter(keyStr);
                          qc.invalidateQueries({ queryKey: ['deadletter'] });
                          qc.invalidateQueries({ queryKey: ['runs'] });
                        }}
                        className="px-2 py-1 bg-red-700 hover:bg-red-600 rounded text-red-100 text-[10px] flex-shrink-0"
                      >
                        Replay
                      </button>
                    )}
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}
