import { useEffect, useRef, useState } from 'react';
import { api } from '../api/client';

interface Props {
  dagId: string;
  runId: string;
  taskId: string;
  follow?: boolean;
}

export function LogViewer({ dagId, runId, taskId, follow = false }: Props) {
  const [lines, setLines] = useState<string[]>([]);
  const [autoScroll, setAutoScroll] = useState(true);
  const bottomRef = useRef<HTMLDivElement>(null);
  const containerRef = useRef<HTMLDivElement>(null);

  // Load existing logs (only when not in follow mode; SSE already sends them)
  // Bug 27: when follow=true, the server streams existing logs first via SSE,
  // so fetching them separately here would cause duplicates.
  useEffect(() => {
    if (follow) return;
    api.getTaskLogs(dagId, runId, taskId).then((logs) => {
      setLines(logs ?? []);
    });
  }, [dagId, runId, taskId, follow]);

  // SSE streaming when follow=true — server sends existing logs first, then tails.
  useEffect(() => {
    if (!follow) return;
    setLines([]);
    const url = `/api/v1/dags/${dagId}/runs/${runId}/tasks/${taskId}/logs?follow=true`;
    const es = new EventSource(url);
    es.onmessage = (e) => {
      setLines((prev) => [...prev, e.data as string]);
    };
    es.addEventListener('done', () => es.close());
    return () => es.close();
  }, [dagId, runId, taskId, follow]);

  // Auto-scroll
  useEffect(() => {
    if (autoScroll) {
      bottomRef.current?.scrollIntoView({ behavior: 'smooth' });
    }
  }, [lines, autoScroll]);

  function onScroll() {
    const el = containerRef.current;
    if (!el) return;
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 50;
    setAutoScroll(atBottom);
  }

  return (
    <div className="flex flex-col h-full bg-slate-950 font-mono text-xs">
      <div className="flex items-center justify-between px-3 py-2 bg-slate-900 border-b border-slate-700">
        <span className="text-slate-400">
          {dagId}/{runId}/{taskId} · {lines.length} lines
        </span>
        <div className="flex gap-2">
          {!autoScroll && (
            <button
              onClick={() => {
                setAutoScroll(true);
                bottomRef.current?.scrollIntoView();
              }}
              className="text-xs px-2 py-0.5 bg-sky-800 text-sky-200 rounded"
            >
              ↓ Follow
            </button>
          )}
        </div>
      </div>
      <div
        ref={containerRef}
        onScroll={onScroll}
        className="flex-1 overflow-y-auto p-3 space-y-0.5"
      >
        {lines.length === 0 && (
          <div className="text-slate-600 italic">No logs yet...</div>
        )}
        {lines.map((line, i) => (
          <div key={i} className="text-slate-300 leading-5 whitespace-pre-wrap break-all">
            {line}
          </div>
        ))}
        <div ref={bottomRef} />
      </div>
    </div>
  );
}
