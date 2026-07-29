import type { TaskState } from '../api/types';

export const STATE_HEX: Record<TaskState, string> = {
  none: '#475569',
  scheduled: '#0ea5e9',
  queued: '#6366f1',
  running: '#10b981',
  success: '#22c55e',
  failed: '#ef4444',
  upstream_failed: '#f97316',
  skipped: '#ec4899',
  up_for_retry: '#f59e0b',
  up_for_reschedule: '#14b8a6',
  deferred: '#8b5cf6',
};

export function formatDuration(ns: number): string {
  const ms = ns / 1_000_000;
  if (ms < 1000) return `${ms.toFixed(0)}ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(1)}s`;
  return `${Math.floor(ms / 60000)}m ${Math.floor((ms % 60000) / 1000)}s`;
}

export function formatRelativeTime(iso: string): string {
  const diff = Date.now() - new Date(iso).getTime();
  if (diff < 60000) return 'just now';
  if (diff < 3600000) return `${Math.floor(diff / 60000)}m ago`;
  if (diff < 86400000) return `${Math.floor(diff / 3600000)}h ago`;
  return `${Math.floor(diff / 86400000)}d ago`;
}

export function stateColor(s: TaskState): string {
  return STATE_HEX[s] ?? '#475569';
}
