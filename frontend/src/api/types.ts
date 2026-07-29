export type TaskState =
  | 'none'
  | 'scheduled'
  | 'queued'
  | 'running'
  | 'success'
  | 'failed'
  | 'upstream_failed'
  | 'skipped'
  | 'up_for_retry'
  | 'up_for_reschedule'
  | 'deferred';

export type RunState = 'queued' | 'running' | 'success' | 'failed';

export interface TaskInstance {
  DagID: string;
  RunID: string;
  TaskID: string;
  TryNumber: number;
  State: TaskState;
  Operator: string;
  Pool: string;
  Priority: number;
  MaxRetries: number;
  LogicalDate: string;
  QueuedAt?: string;
  StartedAt?: string;
  EndedAt?: string;
  Duration: number;
  Reason: string;
  WorkerID: string;
}

export interface DagRun {
  RunID: string;
  DagID: string;
  LogicalDate: string;
  State: RunState;
  RunType: string;
  StartedAt: string;
  EndedAt?: string;
}

export interface RunWithTasks {
  run: DagRun;
  tasks: TaskInstance[];
}

export interface DagSummary {
  dag_id: string;
  description: string;
  schedule: string;
  paused: boolean;
  tags: string[];
}

export interface GraphNode {
  id: string;
  type: string;
  operator: string;
  trigger_rule: string;
  state?: TaskState;
}

export interface GraphEdge {
  source: string;
  target: string;
}

export interface DagGraph {
  nodes: GraphNode[];
  edges: GraphEdge[];
}

export interface SchedulerEvent {
  type: string;
  extra?: Record<string, unknown>;
}

export interface TriggerTrace {
  rule: string;
  counts: {
    Total: number;
    Success: number;
    Failed: number;
    UpstreamFailed: number;
    Skipped: number;
    Done: number;
  };
  decision: string;
}

export interface TaskNodeData {
  taskId: string;
  operator: string;
  state: TaskState;
  triggerRule: string;
  tryNumber: number;
  maxRetries: number;
  duration?: number;
  [key: string]: unknown;
}
