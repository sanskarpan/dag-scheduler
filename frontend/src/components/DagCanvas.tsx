import { useState, useEffect, useCallback } from 'react';
import {
  ReactFlow, Background, Controls, MiniMap,
  useNodesState, useEdgesState,
  type Node, type Edge,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import { TaskNode } from './TaskNode';
import { getLayoutedElements } from '../lib/layout';
import { useEventStore } from '../store/events';
import { useDagGraph } from '../api/queries';
import { STATE_HEX } from '../lib/format';
import type { TaskNodeData } from '../api/types';

const nodeTypes = { task: TaskNode };

interface Props {
  dagId: string;
  runId?: string;
  onNodeClick?: (taskId: string) => void;
}

export function DagCanvas({ dagId, runId, onNodeClick }: Props) {
  const { data: graph } = useDagGraph(dagId, runId);
  const [nodes, setNodes, onNodesChange] = useNodesState<Node>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState<Edge>([]);
  const [direction, setDirection] = useState<'LR' | 'TB'>('LR');

  useEffect(() => {
    if (!graph) return;
    const g = graph as { nodes: Array<{ id: string; operator: string; state?: string; trigger_rule: string }>; edges: Array<{ source: string; target: string }> };
    const rfNodes: Node[] = g.nodes.map((n) => ({
      id: n.id,
      type: 'task',
      position: { x: 0, y: 0 },
      data: {
        taskId: n.id,
        operator: n.operator,
        state: n.state ?? 'none',
        triggerRule: n.trigger_rule,
        tryNumber: 0,
        maxRetries: 0,
        duration: undefined,
      } as TaskNodeData,
    }));
    const rfEdges: Edge[] = g.edges.map((e) => ({
      id: `${e.source}->${e.target}`,
      source: e.source,
      target: e.target,
      style: { stroke: '#475569', strokeWidth: 2 },
    }));
    try {
      const laid = getLayoutedElements(rfNodes, rfEdges, direction);
      setNodes(laid.nodes);
      setEdges(laid.edges);
    } catch {
      // layout failed (e.g. empty graph) — leave nodes empty
    }
  }, [graph, direction, setNodes, setEdges]);

  const taskStates = useEventStore((s) => s.taskStates[`${dagId}:${runId}`]);
  useEffect(() => {
    if (!taskStates) return;
    setNodes((prev) =>
      prev.map((n) => {
        const update = taskStates[n.id];
        if (!update) return n;
        return { ...n, data: { ...n.data, ...update } };
      }),
    );
    setEdges((prev) =>
      prev.map((e) => ({
        ...e,
        animated: taskStates[e.source]?.state === 'running',
        style: {
          ...e.style,
          stroke: taskStates[e.source]?.state === 'skipped' ? '#64748b' : '#475569',
          strokeDasharray: taskStates[e.source]?.state === 'skipped' ? '6 4' : undefined,
        },
      })),
    );
  }, [taskStates, setNodes, setEdges]);

  const handleNodeClick = useCallback((_: React.MouseEvent, node: Node) => {
    onNodeClick?.(node.id);
  }, [onNodeClick]);

  return (
    <div data-testid="dag-canvas" className="h-full w-full relative">
      <div className="absolute top-2 right-2 z-10 flex gap-2">
        <button
          onClick={() => setDirection((d) => d === 'LR' ? 'TB' : 'LR')}
          className="px-2 py-1 text-xs bg-slate-700 text-slate-200 rounded hover:bg-slate-600"
        >
          {direction === 'LR' ? 'TB' : 'LR'}
        </button>
      </div>
      <ReactFlow
        nodes={nodes}
        edges={edges}
        onNodesChange={onNodesChange}
        onEdgesChange={onEdgesChange}
        nodeTypes={nodeTypes}
        onNodeClick={handleNodeClick}
        fitView
        proOptions={{ hideAttribution: false }}
        className="bg-slate-900"
      >
        <Background color="#1e293b" gap={20} />
        <Controls className="!bg-slate-800 !border-slate-700" />
        <MiniMap
          nodeColor={(n) => STATE_HEX[(n.data as TaskNodeData).state] ?? '#475569'}
          className="!bg-slate-800 !border-slate-700"
        />
      </ReactFlow>
    </div>
  );
}
