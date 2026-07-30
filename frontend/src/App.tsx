import { useState, useEffect } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import {
  Workflow, Map, LayoutGrid, BarChart2, Server, PlayCircle,
  Play, Pause, RotateCcw,
} from 'lucide-react';
import { DagList } from './components/DagList';
import { DagCanvas } from './components/DagCanvas';
import { RunHistory } from './components/RunHistory';
import { GridView } from './components/GridView';
import { TaskDrawer } from './components/TaskDrawer';
import { WorkerFleet } from './components/WorkerFleet';
import { ScenarioPanel } from './components/ScenarioPanel';
import { GanttChart } from './components/GanttChart';
import { ErrorBoundary } from './components/ErrorBoundary';
import { ToastContainer } from './components/Toast';
import { useWebSocket } from './ws/client';
import { useDag, useDagGraph, useRuns, useTriggerRun, useRun, usePauseDag, useUnpauseDag, useClearRun } from './api/queries';
import type { TaskInstance } from './api/types';

const queryClient = new QueryClient();
type View = 'canvas' | 'grid' | 'gantt' | 'workers' | 'scenarios';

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

  // Auto-select most recent run when runs first load
  useEffect(() => {
    if (!selectedRun && runList.length > 0) {
      const latest = [...runList].sort((a, b) =>
        new Date(b.LogicalDate).getTime() - new Date(a.LogicalDate).getTime()
      )[0];
      if (latest) setSelectedRun(latest.RunID);
    }
  }, [runList, selectedRun]);

  // Fetch tasks for the selected run (for Gantt view)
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

  return (
    <div className="flex h-screen bg-slate-900 text-slate-100 overflow-hidden">
      {/* Sidebar */}
      <div className="w-52 flex-shrink-0 border-r border-slate-700 flex flex-col">
        <div className="p-3 border-b border-slate-700">
          <h1 className="text-sm font-bold text-sky-400 font-mono flex items-center gap-1.5">
            <Workflow className="w-4 h-4" />
            DAG Scheduler
          </h1>
        </div>
        <div className="flex-1 overflow-y-auto">
          <div className="text-[10px] font-semibold text-slate-500 px-3 pt-3 pb-1 uppercase tracking-wider">
            DAGs
          </div>
          <DagList
            onSelect={(id) => {
              setSelectedDag(id);
              setSelectedRun('');
              setSelectedTask('');
            }}
            selected={selectedDag}
          />
        </div>
        {/* View switcher */}
        <div className="border-t border-slate-700 p-2 space-y-0.5">
          {(['canvas', 'grid', 'gantt', 'workers', 'scenarios'] as View[]).map((v) => (
            <button
              key={v}
              data-testid={`view-${v}`}
              onClick={() => setView(v)}
              className={`w-full text-left px-3 py-1.5 rounded text-xs capitalize transition-colors ${
                view === v ? 'bg-sky-900 text-sky-200' : 'text-slate-400 hover:bg-slate-800'
              }`}
            >
              <ViewIcon v={v} />{v}
            </button>
          ))}
        </div>
      </div>

      {/* Main content */}
      <div className="flex-1 flex flex-col min-w-0">
        {/* Toolbar */}
        <div className="border-b border-slate-700 px-4 py-2 flex items-center gap-3 min-h-[40px]">
          {selectedDag ? (
            <>
              <span className="font-mono font-medium text-sky-300 text-sm">{selectedDag}</span>
              <button
                data-testid="trigger-btn"
                onClick={() => triggerRun.mutate(undefined)}
                disabled={triggerRun.isPending}
                className="px-3 py-1 text-xs bg-sky-700 hover:bg-sky-600 rounded disabled:opacity-50"
              >
                <Play className="w-3 h-3 inline mr-1" />Trigger Run
              </button>
              <button
                data-testid="pause-btn"
                onClick={() => isPaused ? unpauseDag.mutate() : pauseDag.mutate()}
                className="px-3 py-1 text-xs bg-slate-700 hover:bg-slate-600 rounded"
              >
                {isPaused ? <><Play className="w-3 h-3 inline mr-1" />Unpause</> : <><Pause className="w-3 h-3 inline mr-1" />Pause</>}
              </button>
              {selectedRun && (
                <button
                  onClick={() => clearRun.mutate()}
                  disabled={clearRun.isPending}
                  className="px-3 py-1 text-xs bg-amber-800 hover:bg-amber-700 rounded disabled:opacity-50"
                >
                  <RotateCcw className="w-3 h-3 inline mr-1" />Clear Run
                </button>
              )}
            </>
          ) : (
            <span className="text-slate-500 text-sm">Select a DAG</span>
          )}
        </div>

        {/* View area */}
        <div className="flex-1 min-h-0 flex">
          <div className="flex-1 min-w-0 overflow-hidden">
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
            {view === 'gantt' && (
              <GanttChart tasks={ganttTasks} topoOrder={topoOrder} />
            )}
            {view === 'workers' && <WorkerFleet />}
            {view === 'scenarios' && <ScenarioPanel />}
            {!selectedDag && view !== 'workers' && view !== 'scenarios' && (
              <div className="flex items-center justify-center h-full text-slate-500">
                <div className="text-center">
                  <div className="mb-3 flex justify-center"><Workflow className="w-12 h-12 text-sky-600" /></div>
                  <div className="text-lg font-medium text-slate-400">DAG Job Scheduler</div>
                  <div className="text-sm mt-1">Select a DAG to get started</div>
                </div>
              </div>
            )}
          </div>

          {/* Run panel — shown on right for canvas and grid views */}
          {(view === 'canvas' || view === 'grid') && selectedDag && (
            <div className="w-52 flex-shrink-0 border-l border-slate-700 flex flex-col overflow-hidden">
              <div className="text-[10px] font-semibold text-slate-500 px-3 pt-3 pb-1 uppercase tracking-wider">
                Runs
              </div>
              <div className="flex-1 overflow-y-auto">
                <RunHistory dagId={selectedDag} onSelect={setSelectedRun} selected={selectedRun} />
              </div>
            </div>
          )}
        </div>
      </div>

      {/* Task Drawer — slide-over showing task instance detail */}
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

function ViewIcon({ v }: { v: View }) {
  const cls = 'w-3.5 h-3.5 inline mr-1.5';
  switch (v) {
    case 'canvas':    return <Map className={cls} />;
    case 'grid':      return <LayoutGrid className={cls} />;
    case 'gantt':     return <BarChart2 className={cls} />;
    case 'workers':   return <Server className={cls} />;
    case 'scenarios': return <PlayCircle className={cls} />;
    default:          return null;
  }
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
