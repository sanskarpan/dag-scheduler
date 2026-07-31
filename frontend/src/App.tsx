import { useState, useEffect, lazy, Suspense } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  Workflow, LayoutGrid, BarChart2, Server, FlaskConical,
  Play, Pause, RotateCcw, Network, ChevronRight,
} from 'lucide-react';
// Always-visible components loaded eagerly
import { DagList } from './components/DagList';
import { RunHistory } from './components/RunHistory';
import { TaskDrawer } from './components/TaskDrawer';
import { ErrorBoundary } from './components/ErrorBoundary';
import { ToastContainer } from './components/Toast';
// Heavy view components loaded on-demand
const DagCanvas    = lazy(() => import('./components/DagCanvas').then(m => ({ default: m.DagCanvas })));
const GridView     = lazy(() => import('./components/GridView').then(m => ({ default: m.GridView })));
const GanttChart   = lazy(() => import('./components/GanttChart').then(m => ({ default: m.GanttChart })));
const WorkerFleet  = lazy(() => import('./components/WorkerFleet').then(m => ({ default: m.WorkerFleet })));
const ScenarioPanel = lazy(() => import('./components/ScenarioPanel').then(m => ({ default: m.ScenarioPanel })));
import { useWebSocket } from './ws/client';
import { useDag, useDagGraph, useRuns, useTriggerRun, useRun, usePauseDag, useUnpauseDag, useClearRun } from './api/queries';
import type { TaskInstance } from './api/types';

const queryClient = new QueryClient();
type View = 'canvas' | 'grid' | 'gantt' | 'workers' | 'scenarios';

const VIEWS: { id: View; label: string; Icon: React.ElementType }[] = [
  { id: 'canvas',    label: 'Graph',     Icon: Network },
  { id: 'grid',      label: 'Grid',      Icon: LayoutGrid },
  { id: 'gantt',     label: 'Timeline',  Icon: BarChart2 },
  { id: 'workers',   label: 'Workers',   Icon: Server },
  { id: 'scenarios', label: 'Scenarios', Icon: FlaskConical },
];

const S = {
  sidebar: {
    width: 220, flexShrink: 0, display: 'flex', flexDirection: 'column' as const,
    borderRight: '1px solid var(--color-border)', background: 'var(--color-bg-surface)',
  },
  logo: {
    padding: '14px 16px', borderBottom: '1px solid var(--color-border)',
    display: 'flex', alignItems: 'center', gap: 9,
  },
  logoIcon: {
    width: 28, height: 28, background: 'var(--color-accent-dim)',
    border: '1px solid var(--color-accent)', borderRadius: 4,
    display: 'flex', alignItems: 'center', justifyContent: 'center', flexShrink: 0,
  },
  sectionLabel: {
    padding: '12px 16px 6px', fontSize: 10, fontWeight: 600,
    color: 'var(--color-text-muted)', textTransform: 'uppercase' as const, letterSpacing: '0.1em',
  },
  header: {
    height: 44, borderBottom: '1px solid var(--color-border)', padding: '0 16px',
    display: 'flex', alignItems: 'center', gap: 10, flexShrink: 0,
    background: 'var(--color-bg-surface)',
  },
  runPanel: {
    width: 220, flexShrink: 0, borderLeft: '1px solid var(--color-border)',
    display: 'flex', flexDirection: 'column' as const, overflow: 'hidden',
    background: 'var(--color-bg-surface)',
  },
};

function AppInner() {
  const [selectedDag, setSelectedDag] = useState('');
  const [selectedRun, setSelectedRun] = useState('');
  const [selectedTask, setSelectedTask] = useState('');
  const [view, setView] = useState<View>('canvas');
  const [drawerOpen, setDrawerOpen] = useState(false);

  useWebSocket();

  const { data: graph } = useDagGraph(selectedDag, selectedRun);
  const { data: runs = [] } = useRuns(selectedDag);
  const triggerRun = useTriggerRun(selectedDag);
  const { data: dagData } = useDag(selectedDag);
  const isPaused = (dagData as { Paused?: boolean } | undefined)?.Paused ?? false;
  const pauseDag = usePauseDag(selectedDag);
  const unpauseDag = useUnpauseDag(selectedDag);
  const clearRun = useClearRun(selectedDag, selectedRun);

  const dagGraph = graph as { nodes: Array<{ id: string }>; edges: Array<{ source: string; target: string }> } | undefined;
  const topoOrder = dagGraph?.nodes?.map((n) => n.id) ?? [];
  const runList = runs as any[];

  useEffect(() => {
    if (!selectedRun && runList.length > 0) {
      const latest = [...runList].sort((a, b) =>
        new Date(b.LogicalDate).getTime() - new Date(a.LogicalDate).getTime()
      )[0];
      if (latest) setSelectedRun(latest.RunID);
    }
  }, [runList, selectedRun]);

  const { data: currentRunData } = useRun(selectedDag, selectedRun);
  const ganttTasks: TaskInstance[] = (currentRunData as any)?.tasks ?? [];

  function handleNodeClick(taskId: string) {
    setSelectedTask(taskId);
    setDrawerOpen(true);
  }

  function handleCellClick(runId: string, taskId: string) {
    setSelectedRun(runId);
    setSelectedTask(taskId);
    setDrawerOpen(true);
  }

  const showRunPanel = (view === 'canvas' || view === 'grid') && !!selectedDag;

  return (
    <div style={{ display: 'flex', height: '100vh', background: 'var(--color-bg-base)', color: 'var(--color-text-primary)', overflow: 'hidden' }}>

      {/* ── Sidebar ─────────────────────────────────────── */}
      <aside style={S.sidebar}>
        <div style={S.logo}>
          <div style={S.logoIcon}>
            <Workflow size={14} color="var(--color-accent)" />
          </div>
          <div>
            <div style={{ fontFamily: 'var(--font-mono)', fontSize: 11, fontWeight: 700, color: 'var(--color-accent)', letterSpacing: '0.08em', textTransform: 'uppercase' }}>
              DAG Scheduler
            </div>
            <div style={{ fontSize: 10, color: 'var(--color-text-muted)', marginTop: 1 }}>orchestration</div>
          </div>
        </div>
        <div style={S.sectionLabel}>Pipelines</div>
        <div style={{ flex: 1, overflowY: 'auto', minHeight: 0 }}>
          <DagList
            onSelect={(id) => { setSelectedDag(id); setSelectedRun(''); setSelectedTask(''); }}
            selected={selectedDag}
          />
        </div>
        <div style={{ borderTop: '1px solid var(--color-border)', padding: '8px' }}>
          {VIEWS.map(({ id, label, Icon }) => (
            <ViewButton key={id} id={id} label={label} Icon={Icon} active={view === id} onClick={() => setView(id)} />
          ))}
        </div>
      </aside>

      {/* ── Main ────────────────────────────────────────── */}
      <div style={{ flex: 1, display: 'flex', flexDirection: 'column', minWidth: 0 }}>
        <header style={S.header}>
          {selectedDag ? (
            <>
              <span style={{ fontFamily: 'var(--font-mono)', fontSize: 13, fontWeight: 700, color: 'var(--color-accent)', letterSpacing: '-0.02em' }}>
                {selectedDag}
              </span>
              {isPaused && (
                <span style={{ fontSize: 10, fontWeight: 600, color: '#f59e0b', background: 'rgba(245,158,11,0.1)', border: '1px solid rgba(245,158,11,0.25)', padding: '1px 7px', borderRadius: 3, letterSpacing: '0.06em', textTransform: 'uppercase' }}>
                  paused
                </span>
              )}
              <div style={{ flex: 1 }} />
              <TBtn
                testid="trigger-btn"
                onClick={() => triggerRun.mutate(undefined)}
                disabled={triggerRun.isPending}
                variant="accent"
                icon={<Play size={11} strokeWidth={2.5} />}
                label={triggerRun.isPending ? 'Triggering...' : 'Trigger Run'}
              />
              <TBtn
                testid="pause-btn"
                onClick={() => isPaused ? unpauseDag.mutate() : pauseDag.mutate()}
                icon={isPaused ? <Play size={11} /> : <Pause size={11} />}
                label={isPaused ? 'Resume' : 'Pause'}
              />
              {selectedRun && (
                <TBtn
                  onClick={() => clearRun.mutate()}
                  disabled={clearRun.isPending}
                  variant="warn"
                  icon={<RotateCcw size={11} />}
                  label="Clear Run"
                />
              )}
            </>
          ) : (
            <span style={{ color: 'var(--color-text-muted)', fontSize: 12, display: 'flex', alignItems: 'center', gap: 5 }}>
              <ChevronRight size={12} />
              Select a pipeline to get started
            </span>
          )}
        </header>

        <div style={{ flex: 1, display: 'flex', minHeight: 0 }}>
          <div style={{ flex: 1, minWidth: 0, overflow: 'hidden', position: 'relative' }}>
            <Suspense fallback={<ViewLoading />}>
              {view === 'canvas' && selectedDag && (
                <DagCanvas dagId={selectedDag} runId={selectedRun} onNodeClick={handleNodeClick} />
              )}
              {view === 'grid' && selectedDag && (
                <GridView
                  dagId={selectedDag}
                  topoOrder={topoOrder}
                  runs={runList}
                  onCellClick={handleCellClick}
                  onRunClick={setSelectedRun}
                  selectedRun={selectedRun}
                />
              )}
              {view === 'gantt' && <GanttChart tasks={ganttTasks} topoOrder={topoOrder} />}
              {view === 'workers' && <WorkerFleet />}
              {view === 'scenarios' && <ScenarioPanel />}
              {!selectedDag && view !== 'workers' && view !== 'scenarios' && <EmptyState />}
            </Suspense>
          </div>

          {showRunPanel && (
            <aside style={S.runPanel}>
              <div style={{ padding: '10px 14px 6px', fontSize: 10, fontWeight: 600, color: 'var(--color-text-muted)', textTransform: 'uppercase', letterSpacing: '0.1em' }}>
                Runs
              </div>
              <div style={{ flex: 1, overflowY: 'auto', minHeight: 0 }}>
                <RunHistory dagId={selectedDag} onSelect={setSelectedRun} selected={selectedRun} />
              </div>
            </aside>
          )}
        </div>
      </div>

      {drawerOpen && selectedDag && selectedRun && selectedTask && (
        <TaskDrawer
          dagId={selectedDag}
          runId={selectedRun}
          taskId={selectedTask}
          onClose={() => setDrawerOpen(false)}
        />
      )}
    </div>
  );
}

function ViewLoading() {
  return (
    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', height: '100%', color: 'var(--color-text-muted)', fontSize: 12 }}>
      Loading...
    </div>
  );
}

function ViewButton({ id, label, Icon, active, onClick }: { id: string; label: string; Icon: React.ElementType; active: boolean; onClick: () => void }) {
  const [hovered, setHovered] = useState(false);
  return (
    <button
      data-testid={`view-${id}`}
      aria-label={`Switch to ${label} view`}
      aria-pressed={active}
      onClick={onClick}
      onMouseEnter={() => setHovered(true)}
      onMouseLeave={() => setHovered(false)}
      style={{
        display: 'flex', alignItems: 'center', gap: 8, width: '100%',
        padding: '7px 10px', borderRadius: 4, border: 'none', cursor: 'pointer', marginBottom: 1,
        background: active ? 'var(--color-accent-dim)' : hovered ? 'rgba(255,255,255,0.03)' : 'transparent',
        color: active ? 'var(--color-accent)' : 'var(--color-text-secondary)',
        fontFamily: 'var(--font-sans)', fontSize: 12, fontWeight: active ? 600 : 400,
        transition: 'all 0.12s',
        borderLeft: active ? '2px solid var(--color-accent)' : '2px solid transparent',
      }}
    >
      <Icon size={13} />
      {label}
    </button>
  );
}

function TBtn({ testid, onClick, disabled, variant, icon, label }: {
  testid?: string; onClick: () => void; disabled?: boolean;
  variant?: 'accent' | 'warn' | 'default'; icon: React.ReactNode; label: string;
}) {
  const styles: Record<string, React.CSSProperties> = {
    accent: { border: '1px solid var(--color-accent)', background: 'rgba(0,207,255,0.1)', color: 'var(--color-accent)' },
    warn:   { border: '1px solid rgba(245,158,11,0.3)', background: 'rgba(245,158,11,0.05)', color: '#f59e0b' },
    default:{ border: '1px solid var(--color-border)', background: 'transparent', color: 'var(--color-text-secondary)' },
  };
  const v = variant ?? 'default';
  return (
    <button
      data-testid={testid}
      aria-label={label}
      onClick={onClick}
      disabled={disabled}
      style={{
        display: 'flex', alignItems: 'center', gap: 5,
        padding: '4px 12px', borderRadius: 4, cursor: disabled ? 'not-allowed' : 'pointer',
        fontSize: 12, fontWeight: 500, opacity: disabled ? 0.5 : 1,
        transition: 'all 0.12s', fontFamily: 'var(--font-sans)',
        ...styles[v],
      }}
    >
      {icon}{label}
    </button>
  );
}

function EmptyState() {
  return (
    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', height: '100%', flexDirection: 'column', gap: 14 }}>
      <div style={{ width: 52, height: 52, border: '1px solid var(--color-border)', borderRadius: 8, display: 'flex', alignItems: 'center', justifyContent: 'center', background: 'var(--color-bg-elevated)' }}>
        <Workflow size={22} color="var(--color-text-muted)" />
      </div>
      <div style={{ textAlign: 'center' }}>
        <div style={{ fontSize: 14, fontWeight: 500, color: 'var(--color-text-secondary)', marginBottom: 4 }}>No pipeline selected</div>
        <div style={{ fontSize: 12, color: 'var(--color-text-muted)' }}>Choose a pipeline from the sidebar</div>
      </div>
    </div>
  );
}

export default function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <ErrorBoundary>
        <AppInner />
        <ToastContainer />
      </ErrorBoundary>
    </QueryClientProvider>
  );
}
