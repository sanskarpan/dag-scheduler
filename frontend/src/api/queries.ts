import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';
import { api } from './client';

export const useDags = () => useQuery({ queryKey: ['dags'], queryFn: api.listDags, refetchInterval: 5000 });
export const useDag = (id: string) => useQuery({ queryKey: ['dag', id], queryFn: () => api.getDag(id), enabled: !!id });
export const useDagGraph = (id: string, runId?: string) =>
  useQuery({ queryKey: ['dagGraph', id, runId], queryFn: () => api.getDagGraph(id, runId), enabled: !!id });
export const useRuns = (dagId: string) =>
  useQuery({ queryKey: ['runs', dagId], queryFn: () => api.listRuns(dagId), enabled: !!dagId, refetchInterval: 2000 });
export const useRun = (dagId: string, runId: string) =>
  useQuery({ queryKey: ['run', dagId, runId], queryFn: () => api.getRun(dagId, runId), enabled: !!dagId && !!runId, refetchInterval: 1000 });
export const useRunWithTasks = (dagId: string, runId: string) =>
  useQuery({
    queryKey: ['runWithTasks', dagId, runId],
    queryFn: () => api.getRun(dagId, runId),
    enabled: !!dagId && !!runId,
    refetchInterval: 2000,
  });
export const useTaskInstance = (dagId: string, runId: string, taskId: string) =>
  useQuery({ queryKey: ['ti', dagId, runId, taskId], queryFn: () => api.getTaskInstance(dagId, runId, taskId), enabled: !!taskId });
export const useWorkers = () => useQuery({ queryKey: ['workers'], queryFn: api.listWorkers, refetchInterval: 3000 });
export const usePools = () => useQuery({ queryKey: ['pools'], queryFn: api.listPools, refetchInterval: 5000 });
export const useMetrics = () => useQuery({ queryKey: ['metrics'], queryFn: api.getMetrics, refetchInterval: 2000 });
export const useDeadLetter = () => useQuery({ queryKey: ['deadletter'], queryFn: api.listDeadLetter, refetchInterval: 5000 });
export const useScenarios = () => useQuery({ queryKey: ['scenarios'], queryFn: api.listScenarios });

export const useTriggerRun = (dagId: string) => {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: (conf?: Record<string, unknown>) => api.triggerRun(dagId, conf),
    onSuccess: () => { qc.invalidateQueries({ queryKey: ['runs', dagId] }); },
  });
};

export const usePauseDag = (dagId: string) => {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.pauseDag(dagId),
    onSuccess: () => qc.invalidateQueries({ queryKey: ['dags'] }),
  });
};

export const useUnpauseDag = (dagId: string) => {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.unpauseDag(dagId),
    onSuccess: () => qc.invalidateQueries({ queryKey: ['dags'] }),
  });
};

export const useClearRun = (dagId: string, runId: string) => {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: () => api.clearRun(dagId, runId),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ['runs', dagId] });
      qc.invalidateQueries({ queryKey: ['run', dagId, runId] });
    },
  });
};
