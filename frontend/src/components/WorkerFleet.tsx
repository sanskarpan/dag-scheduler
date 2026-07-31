import { useState } from 'react';
import { useWorkers } from '../api/queries';
import { formatRelativeTime } from '../lib/format';
import { Server, Cpu, Clock, Wifi } from 'lucide-react';

const WORKER_STATE_STYLES: Record<string, { color: string; bg: string; dot: string }> = {
  online:   { color: '#52be80', bg: 'rgba(38,166,65,0.1)',  dot: '#26a641' },
  busy:     { color: '#f7dc6f', bg: 'rgba(212,172,13,0.1)', dot: '#d4ac0d' },
  draining: { color: '#bb8fce', bg: 'rgba(110,64,201,0.1)', dot: '#6e40c9' },
  offline:  { color: '#f1948a', bg: 'rgba(217,63,76,0.1)',  dot: '#d93f4c' },
};

export function WorkerFleet() {
  const { data: workers = [] } = useWorkers();
  const workerList = workers as any[];

  return (
    <div data-testid="worker-fleet" style={{ padding: 20, height: '100%', overflow: 'auto', background: 'var(--color-bg-base)' }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 8, marginBottom: 16 }}>
        <Server size={14} color="var(--color-text-muted)" />
        <span style={{ fontSize: 11, fontWeight: 600, color: 'var(--color-text-muted)', textTransform: 'uppercase', letterSpacing: '0.1em' }}>
          Worker Fleet
        </span>
        <span style={{ fontSize: 10, color: 'var(--color-text-muted)', background: 'var(--color-bg-elevated)', border: '1px solid var(--color-border)', padding: '1px 7px', borderRadius: 10, fontFamily: 'var(--font-mono)' }}>
          {workerList.length}
        </span>
      </div>

      {workerList.length === 0 && (
        <div style={{ padding: '20px 0', fontSize: 12, color: 'var(--color-text-muted)', fontFamily: 'var(--font-mono)' }}>
          No workers registered.
          <div style={{ marginTop: 8, fontSize: 11, color: '#394759' }}>
            Start with: make run-worker WORKER_ID=w1 CAPACITY=4
          </div>
        </div>
      )}

      <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fill, minmax(260px, 1fr))', gap: 10 }}>
        {workerList.map((w) => (
          <WorkerCard key={w.worker_id} worker={w} />
        ))}
      </div>
    </div>
  );
}

function WorkerCard({ worker: w }: { worker: any }) {
  const [hovered, setHovered] = useState(false);
  const sc = WORKER_STATE_STYLES[w.state] ?? { color: 'var(--color-text-muted)', bg: 'transparent', dot: 'var(--color-text-muted)' };
  const utilPct = w.capacity > 0 ? Math.min((w.active_tasks / w.capacity) * 100, 100) : 0;
  const isRunning = w.state === 'online' || w.state === 'busy';

  return (
    <div
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
      style={{
        background: hovered ? 'var(--color-bg-elevated)' : 'var(--color-bg-surface)',
        border: `1px solid ${hovered ? 'var(--color-border)' : 'var(--color-border-muted)'}`,
        borderRadius: 6, padding: 14, transition: 'all 0.15s',
      }}
    >
      {/* Header */}
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', marginBottom: 10 }}>
        <span style={{ fontFamily: 'var(--font-mono)', fontSize: 12, fontWeight: 600, color: 'var(--color-text-primary)' }}>
          {w.worker_id}
        </span>
        <div style={{ display: 'flex', alignItems: 'center', gap: 5, padding: '2px 8px', borderRadius: 3, background: sc.bg, border: `1px solid ${sc.color}22` }}>
          <div style={{ width: 5, height: 5, borderRadius: '50%', background: sc.dot, ...(isRunning ? { animation: 'status-blink 1.4s ease-in-out infinite' } : {}) }} />
          <span style={{ fontSize: 9.5, fontFamily: 'var(--font-mono)', color: sc.color, textTransform: 'uppercase', letterSpacing: '0.05em' }}>{w.state}</span>
        </div>
      </div>

      {/* Stats */}
      <div style={{ display: 'flex', gap: 12, marginBottom: 10 }}>
        <StatItem icon={<Cpu size={11} />} label={`${w.active_tasks}/${w.capacity}`} sublabel="slots" />
        {w.hostname && <StatItem icon={<Server size={11} />} label={w.hostname} sublabel="host" />}
        {w.last_heartbeat && (
          <StatItem
            icon={<Clock size={11} />}
            label={formatRelativeTime(w.last_heartbeat)}
            sublabel="heartbeat"
            color={heartbeatColor(w.last_heartbeat)}
          />
        )}
      </div>

      {/* Utilisation bar */}
      {w.capacity > 0 && (
        <div>
          <div style={{ display: 'flex', justifyContent: 'space-between', marginBottom: 4 }}>
            <span style={{ fontSize: 9.5, color: 'var(--color-text-muted)' }}>Utilisation</span>
            <span style={{ fontSize: 9.5, fontFamily: 'var(--font-mono)', color: 'var(--color-text-muted)' }}>{Math.round(utilPct)}%</span>
          </div>
          <div style={{ height: 3, background: 'var(--color-bg-base)', borderRadius: 2, overflow: 'hidden' }}>
            <div style={{
              height: '100%', borderRadius: 2, transition: 'width 0.3s',
              width: `${utilPct}%`,
              background: utilPct > 80 ? '#d93f4c' : utilPct > 50 ? '#d4ac0d' : '#26a641',
            }} />
          </div>
          {w.last_heartbeat && (
            <div style={{ marginTop: 6, display: 'flex', alignItems: 'center', gap: 4 }}>
              <Wifi size={10} color={heartbeatColor(w.last_heartbeat)} />
              <span style={{ fontSize: 9.5, color: heartbeatColor(w.last_heartbeat), fontFamily: 'var(--font-mono)' }}>
                {formatRelativeTime(w.last_heartbeat)}
              </span>
            </div>
          )}
        </div>
      )}
    </div>
  );
}

function StatItem({ icon, label, sublabel, color }: { icon: React.ReactNode; label: string; sublabel: string; color?: string }) {
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 1 }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 4, color: color ?? 'var(--color-text-secondary)' }}>
        {icon}
        <span style={{ fontSize: 11, fontFamily: 'var(--font-mono)', fontWeight: 500 }}>{label}</span>
      </div>
      <span style={{ fontSize: 9.5, color: 'var(--color-text-muted)', marginLeft: 15 }}>{sublabel}</span>
    </div>
  );
}

function heartbeatColor(ts: string): string {
  const age = Date.now() - new Date(ts).getTime();
  if (age < 5000) return '#52be80';
  if (age < 15000) return '#f7dc6f';
  return '#f1948a';
}
