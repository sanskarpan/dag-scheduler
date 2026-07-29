import { create } from 'zustand';
import type { TaskState, TriggerTrace, SchedulerEvent, TaskNodeData } from '../api/types';

interface EventState {
  taskStates: Record<string, Record<string, Partial<TaskNodeData>>>;
  triggerTraces: Record<string, TriggerTrace>;
  applyEvent: (e: SchedulerEvent) => void;
}

const STATE_MAP: Partial<Record<string, TaskState>> = {
  task_scheduled: 'scheduled',
  task_queued: 'queued',
  task_started: 'running',
  task_success: 'success',
  task_failed: 'failed',
  task_skipped: 'skipped',
  task_upstream_failed: 'upstream_failed',
  task_retry: 'up_for_retry',
};

export const useEventStore = create<EventState>((set) => ({
  taskStates: {},
  triggerTraces: {},
  applyEvent: (e) =>
    set((s) => {
      const extra = e.extra ?? {};
      const dag_id = extra['dag_id'] as string | undefined;
      const run_id = extra['run_id'] as string | undefined;
      const task_id = extra['task_id'] as string | undefined;
      if (!dag_id || !run_id || !task_id) return s;
      const runKey = `${dag_id}:${run_id}`;

      if (e.type === 'trigger_evaluated') {
        return {
          ...s,
          triggerTraces: {
            ...s.triggerTraces,
            [`${runKey}:${task_id}`]: {
              rule: extra['rule'] as string,
              counts: extra['counts'] as TriggerTrace['counts'],
              decision: extra['decision'] as string,
            },
          },
        };
      }

      const newState = STATE_MAP[e.type];
      if (!newState) return s;

      return {
        ...s,
        taskStates: {
          ...s.taskStates,
          [runKey]: {
            ...(s.taskStates[runKey] ?? {}),
            [task_id]: {
              ...(s.taskStates[runKey]?.[task_id] ?? {}),
              state: newState,
              tryNumber: (extra['try_number'] as number | undefined) ?? s.taskStates[runKey]?.[task_id]?.tryNumber,
              duration: extra['duration_ms'] as number | undefined,
            },
          },
        },
      };
    }),
}));
