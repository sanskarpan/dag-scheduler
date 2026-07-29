import { useEffect, useRef } from 'react';
import { useEventStore } from '../store/events';

const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
const WS_URL = `${proto}//${window.location.host}/ws`;

export function useWebSocket(dagId?: string) {
  const wsRef = useRef<WebSocket | null>(null);
  const applyEvent = useEventStore((s) => s.applyEvent);
  const retryRef = useRef(1000);

  useEffect(() => {
    let destroyed = false;

    function connect() {
      const url = dagId ? `${WS_URL}?dag_id=${dagId}` : WS_URL;
      const ws = new WebSocket(url);
      wsRef.current = ws;

      ws.onmessage = (e) => {
        try {
          const evt = JSON.parse(e.data as string) as import('../api/types').SchedulerEvent;
          applyEvent(evt);
        } catch {
          // ignore parse errors
        }
      };

      ws.onclose = () => {
        if (!destroyed) {
          setTimeout(connect, Math.min(retryRef.current, 30000));
          retryRef.current = Math.min(retryRef.current * 2, 30000);
        }
      };

      ws.onopen = () => {
        retryRef.current = 1000;
      };
    }

    connect();
    return () => {
      destroyed = true;
      wsRef.current?.close();
    };
  }, [dagId, applyEvent]);
}
