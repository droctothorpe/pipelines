// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { useQuery } from '@tanstack/react-query';
import {
  getArgoMetadata,
  getArgoWorkflow,
  hasArgoMetadata,
  type ArgoWorkflow,
  type ArgoNode,
  type ArgoMetadata,
} from './Argo';
import { listResources, type NativeResource } from './ArgoResources';
import {
  listUiRunPage,
  listVersions,
  recentExperimentRuns,
  resourceId,
  type UiRun,
} from './NativeUi';
import { useNativeUi } from './NativeUiContext';
/**
 * The namespace's inventories, except runs: that is the one list that grows
 * without bound, so every page reads runs as pages from Argo Server.
 */
export function useInventory() {
  const { namespace } = useNativeUi();
  const pipelines = useQuery({
    refetchOnMount: 'always',
    queryKey: ['native', namespace, 'pipelines'],
    queryFn: ({ signal }) => listResources(namespace, 'pipelines', signal),
    staleTime: 5000,
  });
  const versions = useQuery({
    refetchOnMount: 'always',
    queryKey: ['native', namespace, 'versions'],
    queryFn: ({ signal }) => listVersions(namespace, signal),
    staleTime: 5000,
  });
  const experiments = useQuery({
    refetchOnMount: 'always',
    queryKey: ['native', namespace, 'experiments'],
    queryFn: ({ signal }) => listResources(namespace, 'experiments', signal),
    staleTime: 5000,
  });
  const schedules = useQuery({
    refetchOnMount: 'always',
    queryKey: ['native', namespace, 'schedules'],
    queryFn: ({ signal }) => listResources(namespace, 'cron-workflows', signal),
    staleTime: 5000,
  });
  return {
    pipelines,
    versions,
    experiments,
    schedules,
    error: pipelines.error || versions.error || experiments.error || schedules.error,
    pending:
      pipelines.isPending || versions.isPending || experiments.isPending || schedules.isPending,
  };
}
/** Each experiment's five newest active runs, as stock's experiment list showed them. */
export function useExperimentRuns(experiments: NativeResource[] | undefined) {
  const { namespace } = useNativeUi();
  return useQuery({
    refetchOnMount: 'always',
    queryKey: ['native', namespace, 'experiment-runs', (experiments || []).map(resourceId)],
    queryFn: ({ signal }) => recentExperimentRuns(namespace, experiments || [], 5, signal),
    enabled: !!experiments,
    staleTime: 5000,
  });
}
export interface NativeArtifact {
  id: string;
  run: ArgoWorkflow;
  node: ArgoNode;
  artifact: ArgoMetadata['artifacts'][number];
}
export function useArtifactInventory(enabled = true) {
  const { namespace } = useNativeUi();
  return useQuery({
    queryKey: ['native', namespace, 'artifacts'],
    enabled,
    staleTime: 30000,
    queryFn: async ({ signal }) => {
      // The newest 50 runs of any storage state, as one Argo page. Argo lists
      // live runs before archived ones, so a namespace with more than 50 live
      // runs sees those rather than the strictly newest.
      const page = await listUiRunPage(namespace, { pageSize: 50 }, signal);
      const collected = await Promise.all(
        page.runs.map(async (entry: UiRun) => {
          const run = await getArgoWorkflow(entry, signal);
          const nodes = Object.values(run.status?.nodes || {}).filter(hasArgoMetadata);
          return (
            await Promise.all(
              nodes.map(async (node) => {
                const metadata = await getArgoMetadata(run, node, signal);
                return metadata.artifacts.map((artifact) => ({
                  id: `${run.metadata.uid}/${node.id}/${artifact.port}`,
                  run,
                  node,
                  artifact,
                }));
              }),
            )
          ).flat();
        }),
      );
      // Cache hits point to the original producer, not a second artifact.
      const unique = new Map<string, NativeArtifact>();
      for (const entry of collected.flat()) {
        const key = `${entry.artifact.producer.run}/${entry.artifact.producer.task}/${entry.artifact.port}/${entry.artifact.uri}`;
        if (!unique.has(key)) unique.set(key, entry);
      }
      return { items: [...unique.values()], truncated: !!page.next };
    },
  });
}
