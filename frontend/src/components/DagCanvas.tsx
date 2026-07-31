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
      style: { stroke: '#1e2a3a', strokeWidth: 1.5 },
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
          stroke: taskStates[e.source]?.state === 'skipped' ? '#2a3a4e' : taskStates[e.source]?.state === 'running' ? '#00cfff' : '#1e2a3a',
          strokeDasharray: taskStates[e.source]?.state === 'skipped' ? '6 4' : undefined,
        },
      })),
    );
  }, [taskStates, setNodes, setEdges]);

  const handleNodeClick = useCallback((_: React.MouseEvent, node: Node) => {
    onNodeClick?.(node.id);
  }, [onNodeClick]);

  return (
    <div data-testid="dag-canvas" style={{ height: '100%', width: '100%', position: 'relative', background: 'var(--color-bg-base)' }}>
      <div style={{ position: 'absolute', top: 10, right: 10, zIndex: 10 }}>
        <button
          onClick={() => setDirection((d) => d === 'LR' ? 'TB' : 'LR')}
          style={{
            padding: '4px 10px', borderRadius: 4, border: '1px solid var(--color-border)',
            background: 'var(--color-bg-elevated)', color: 'var(--color-text-secondary)',
            fontSize: 10, fontFamily: 'var(--font-mono)', cursor: 'pointer',
          }}
        >
          {direction === 'LR' ? 'LR' : 'TB'}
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
        style={{ background: 'var(--color-bg-base)' }}
      >
        <Background color="#1e2a3a" gap={24} size={1} />
        <Controls />
        <MiniMap
          nodeColor={(n) => STATE_HEX[(n.data as TaskNodeData).state] ?? '#2a3a4e'}
        />
      </ReactFlow>
    </div>
  );
}
