import { useState } from 'react';
import { useScenarios, useMetrics, usePools, useDeadLetter } from '../api/queries';
import { api } from '../api/client';
import { useQueryClient } from '@tanstack/react-query';
import { Play, AlertTriangle, RotateCcw } from 'lucide-react';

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
    <div data-testid="scenario-panel" style={{ padding: 20, height: '100%', overflow: 'auto', background: 'var(--color-bg-base)' }}>

      {/* Scenarios */}
      <SectionHeader title="Scenarios" />
      <div style={{ marginBottom: 20 }}>
        <div style={{ display: 'flex', gap: 8, marginBottom: 10 }}>
          <select
            value={selected}
            onChange={(e) => setSelected(e.target.value)}
            style={{
              flex: 1, minWidth: 0, padding: '7px 10px', borderRadius: 4,
              background: 'var(--color-bg-elevated)', border: '1px solid var(--color-border)',
              color: 'var(--color-text-primary)', fontSize: 12, fontFamily: 'var(--font-mono)',
              outline: 'none', appearance: 'none',
            }}
          >
            <option value="">Select scenario...</option>
            {scenarioList.map((s) => (
              <option key={s} value={s}>{s.replace(/_/g, ' ')}</option>
            ))}
          </select>
          <button
            onClick={runScenario}
            disabled={!selected || running}
            style={{
              display: 'flex', alignItems: 'center', gap: 5, padding: '7px 14px', borderRadius: 4,
              border: '1px solid var(--color-accent)', background: 'rgba(0,207,255,0.1)',
              color: 'var(--color-accent)', fontSize: 12, fontFamily: 'var(--font-sans)',
              cursor: !selected || running ? 'not-allowed' : 'pointer', opacity: !selected || running ? 0.5 : 1,
              fontWeight: 600,
            }}
          >
            <Play size={11} strokeWidth={2.5} />
            {running ? 'Running...' : 'Run'}
          </button>
        </div>
        {lastResult !== null && (
          <pre style={{
            background: 'var(--color-bg-elevated)', border: '1px solid var(--color-border)',
            borderRadius: 4, padding: 10, fontSize: 11, fontFamily: 'var(--font-mono)',
            color: 'var(--color-text-secondary)', overflow: 'auto', maxHeight: 140,
          }}>
            {JSON.stringify(lastResult, null, 2)}
          </pre>
        )}
      </div>

      {/* Metrics */}
      {metricsData && (
        <div style={{ marginBottom: 20 }}>
          <SectionHeader title="Metrics" />
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fill, minmax(150px, 1fr))', gap: 8 }}>
            {Object.entries(metricsData).filter(([k]) => k !== 'pools').map(([k, v]) => (
              <div key={k} style={{ background: 'var(--color-bg-surface)', border: '1px solid var(--color-border)', borderRadius: 5, padding: '10px 12px' }}>
                <div style={{ fontSize: 10, color: 'var(--color-text-muted)', marginBottom: 4, textTransform: 'uppercase', letterSpacing: '0.06em' }}>
                  {k.replace(/_/g, ' ')}
                </div>
                <div style={{ fontSize: 18, fontFamily: 'var(--font-mono)', fontWeight: 700, color: 'var(--color-text-primary)' }}>
                  {String(v)}
                </div>
              </div>
            ))}
          </div>
        </div>
      )}

      {/* Pools */}
      {poolsData && Object.keys(poolsData).length > 0 && (
        <div style={{ marginBottom: 20 }}>
          <SectionHeader title="Resource Pools" />
          <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
            {Object.entries(poolsData).map(([name, stats]) => {
              const pct = stats.Total > 0 ? (stats.Used / stats.Total) * 100 : 0;
              return (
                <div key={name} style={{ background: 'var(--color-bg-surface)', border: '1px solid var(--color-border)', borderRadius: 5, padding: '10px 12px' }}>
                  <div style={{ display: 'flex', justifyContent: 'space-between', marginBottom: 8 }}>
                    <span style={{ fontFamily: 'var(--font-mono)', fontSize: 12, color: 'var(--color-text-primary)' }}>{name}</span>
                    <span style={{ fontSize: 11, fontFamily: 'var(--font-mono)', color: 'var(--color-text-muted)' }}>{stats.Used}/{stats.Total}</span>
                  </div>
                  <div style={{ height: 3, background: 'var(--color-bg-base)', borderRadius: 2, overflow: 'hidden' }}>
                    <div style={{
                      height: '100%', borderRadius: 2,
                      width: `${Math.min(pct, 100)}%`,
                      background: pct > 80 ? '#d93f4c' : 'var(--color-accent)',
                      transition: 'width 0.3s',
                    }} />
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      )}

      {/* Dead letter */}
      {deadLetterList.length > 0 && (
        <div>
          <div style={{ display: 'flex', alignItems: 'center', gap: 6, marginBottom: 10 }}>
            <AlertTriangle size={12} color="#d93f4c" />
            <span style={{ fontSize: 11, fontWeight: 600, color: '#d93f4c', textTransform: 'uppercase', letterSpacing: '0.1em' }}>
              Dead Letter Queue ({deadLetterList.length})
            </span>
          </div>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
            {deadLetterList.map((e, i) => {
              const k = e.Key;
              const keyStr = k ? `${k.DagID}/${k.RunID}/${k.TaskID}/${k.TryNumber}` : '';
              return (
                <div key={i} style={{
                  background: 'rgba(217,63,76,0.06)', border: '1px solid rgba(217,63,76,0.2)',
                  borderRadius: 5, padding: '10px 12px', display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 10,
                }}>
                  <div style={{ minWidth: 0 }}>
                    <div style={{ fontFamily: 'var(--font-mono)', fontSize: 11, color: '#f1948a', marginBottom: 2 }}>
                      {k?.TaskID ?? JSON.stringify(k)}
                    </div>
                    <div style={{ fontSize: 10.5, color: 'rgba(241,148,138,0.6)', fontFamily: 'var(--font-mono)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                      {e.Reason}
                    </div>
                  </div>
                  {keyStr && (
                    <button
                      onClick={async () => {
                        await api.replayDeadLetter(keyStr);
                        qc.invalidateQueries({ queryKey: ['deadletter'] });
                        qc.invalidateQueries({ queryKey: ['runs'] });
                      }}
                      style={{
                        display: 'flex', alignItems: 'center', gap: 4, padding: '4px 10px', flexShrink: 0,
                        background: 'rgba(217,63,76,0.12)', border: '1px solid rgba(217,63,76,0.3)',
                        color: '#f1948a', borderRadius: 4, fontSize: 10.5, cursor: 'pointer', fontFamily: 'var(--font-sans)',
                      }}
                    >
                      <RotateCcw size={10} /> Replay
                    </button>
                  )}
                </div>
              );
            })}
          </div>
        </div>
      )}
    </div>
  );
}

function SectionHeader({ title }: { title: string }) {
  return (
    <div style={{ fontSize: 10, fontWeight: 600, color: 'var(--color-text-muted)', textTransform: 'uppercase', letterSpacing: '0.1em', marginBottom: 10 }}>
      {title}
    </div>
  );
}
