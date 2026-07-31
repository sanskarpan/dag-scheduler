import type { TaskState } from '../api/types';

export const STATE_HEX: Record<TaskState, string> = {
  none:              '#2a3a4e',
  scheduled:         '#1a5276',
  queued:            '#6e40c9',
  running:           '#00cfff',
  success:           '#26a641',
  failed:            '#d93f4c',
  upstream_failed:   '#db6d28',
  skipped:           '#546e7a',
  up_for_retry:      '#d4ac0d',
  up_for_reschedule: '#1abc9c',
  deferred:          '#8e44ad',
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
