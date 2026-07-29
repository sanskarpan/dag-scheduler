import { Handle, Position, type NodeProps } from '@xyflow/react';
import { clsx } from 'clsx';
import {
  Terminal, Globe, Code2, Eye, GitBranch, Circle, HelpCircle,
} from 'lucide-react';
import type { TaskNodeData } from '../api/types';
import { formatDuration } from '../lib/format';

const STATE_STYLES: Record<string, { bg: string; border: string; text: string }> = {
  none:              { bg: 'bg-slate-800',   border: 'border-slate-600',   text: 'text-slate-300' },
  scheduled:         { bg: 'bg-sky-900',     border: 'border-sky-500',     text: 'text-sky-200' },
  queued:            { bg: 'bg-indigo-900',  border: 'border-indigo-500',  text: 'text-indigo-200' },
  running:           { bg: 'bg-emerald-900', border: 'border-emerald-400', text: 'text-emerald-100' },
  success:           { bg: 'bg-green-900',   border: 'border-green-500',   text: 'text-green-100' },
  failed:            { bg: 'bg-red-900',     border: 'border-red-500',     text: 'text-red-100' },
  upstream_failed:   { bg: 'bg-orange-900',  border: 'border-orange-500',  text: 'text-orange-100' },
  skipped:           { bg: 'bg-pink-900',    border: 'border-pink-600',    text: 'text-pink-200' },
  up_for_retry:      { bg: 'bg-amber-900',   border: 'border-amber-500',   text: 'text-amber-100' },
  up_for_reschedule: { bg: 'bg-teal-900',    border: 'border-teal-500',    text: 'text-teal-100' },
  deferred:          { bg: 'bg-violet-900',  border: 'border-violet-500',  text: 'text-violet-100' },
};

function OperatorIcon({ type }: { type: string }) {
  const cls = 'w-3.5 h-3.5 flex-shrink-0';
  switch (type) {
    case 'shell':   return <Terminal className={cls} />;
    case 'http':    return <Globe className={cls} />;
    case 'python':  return <Code2 className={cls} />;
    case 'sensor':  return <Eye className={cls} />;
    case 'branch':  return <GitBranch className={cls} />;
    case 'noop':    return <Circle className={cls} />;
    default:        return <HelpCircle className={cls} />;
  }
}

export function TaskNode({ data, selected }: NodeProps) {
  const nodeData = data as TaskNodeData;
  const s = STATE_STYLES[nodeData.state] ?? STATE_STYLES['none']!;
  return (
    <div
      className={clsx(
        'rounded-lg border-2 px-3 py-2 w-[200px] cursor-pointer',
        s.bg, s.border,
        selected && 'ring-2 ring-white ring-offset-1 ring-offset-slate-900',
        nodeData.state === 'running' && 'animate-pulse',
      )}
    >
      <Handle type="target" position={Position.Left} className="!bg-slate-400 !w-2 !h-2" />
      <div className="flex items-center gap-1.5 min-w-0">
        <OperatorIcon type={nodeData.operator} />
        <span className={clsx('font-mono text-sm truncate font-medium', s.text)}>{nodeData.taskId}</span>
      </div>
      <div className="flex items-center justify-between mt-1 text-[10px]">
        <span className={clsx(s.text, 'opacity-80')}>{nodeData.state}</span>
        {nodeData.tryNumber > 0 && (
          <span className="text-amber-400">try {nodeData.tryNumber}/{nodeData.maxRetries}</span>
        )}
        {nodeData.duration != null && nodeData.duration > 0 && (
          <span className="text-slate-400">{formatDuration(nodeData.duration)}</span>
        )}
      </div>
      {nodeData.triggerRule && nodeData.triggerRule !== 'all_success' && (
        <div className="mt-0.5 text-[9px] text-slate-400 font-mono truncate">{nodeData.triggerRule}</div>
      )}
      <Handle type="source" position={Position.Right} className="!bg-slate-400 !w-2 !h-2" />
    </div>
  );
}
