import { useEffect, useRef, useState } from 'react';
import { api } from '../api/client';
import { ArrowDown } from 'lucide-react';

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

  useEffect(() => {
    if (follow) return;
    api.getTaskLogs(dagId, runId, taskId).then((logs) => { setLines(logs ?? []); });
  }, [dagId, runId, taskId, follow]);

  useEffect(() => {
    if (!follow) return;
    setLines([]);
    const url = `/api/v1/dags/${dagId}/runs/${runId}/tasks/${taskId}/logs?follow=true`;
    const es = new EventSource(url);
    es.onmessage = (e) => { setLines((prev) => [...prev, e.data as string]); };
    es.addEventListener('done', () => es.close());
    return () => es.close();
  }, [dagId, runId, taskId, follow]);

  useEffect(() => {
    if (autoScroll) bottomRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [lines, autoScroll]);

  function onScroll() {
    const el = containerRef.current;
    if (!el) return;
    setAutoScroll(el.scrollHeight - el.scrollTop - el.clientHeight < 50);
  }

  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: '100%', background: '#050810', fontFamily: 'var(--font-mono)' }}>
      {/* Toolbar */}
      <div style={{
        display: 'flex', alignItems: 'center', justifyContent: 'space-between',
        padding: '5px 10px', borderBottom: '1px solid var(--color-border)',
        background: 'var(--color-bg-elevated)', flexShrink: 0,
      }}>
        <span style={{ fontSize: 10, color: 'var(--color-text-muted)' }}>
          {taskId} · <span style={{ color: 'var(--color-text-secondary)' }}>{lines.length} lines</span>
        </span>
        {!autoScroll && (
          <button
            onClick={() => { setAutoScroll(true); bottomRef.current?.scrollIntoView(); }}
            style={{
              display: 'flex', alignItems: 'center', gap: 3, fontSize: 10, padding: '2px 7px',
              background: 'var(--color-accent-dim)', border: '1px solid var(--color-accent)',
              color: 'var(--color-accent)', borderRadius: 3, cursor: 'pointer',
            }}
          >
            <ArrowDown size={10} /> Follow
          </button>
        )}
      </div>

      {/* Log lines */}
      <div
        ref={containerRef}
        onScroll={onScroll}
        style={{ flex: 1, overflowY: 'auto', padding: '8px 10px' }}
      >
        {lines.length === 0 && (
          <div style={{ fontSize: 11, color: 'var(--color-text-muted)', fontStyle: 'italic' }}>No logs yet...</div>
        )}
        {lines.map((line, i) => (
          <div key={i} style={{ fontSize: 11, lineHeight: 1.6, color: '#b0c4de', whiteSpace: 'pre-wrap', wordBreak: 'break-all' }}>
            <span style={{ color: 'var(--color-text-muted)', marginRight: 10, userSelect: 'none', minWidth: 28, display: 'inline-block', textAlign: 'right' }}>
              {i + 1}
            </span>
            {line}
          </div>
        ))}
        <div ref={bottomRef} />
      </div>
    </div>
  );
}
