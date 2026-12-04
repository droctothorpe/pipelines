// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { componentPod } from './ArgoComponents';
/** Native resource identities and operations behind the original KFP presentation. */
import {
  argoRequest,
  ArgoRequestError,
  listNativeItems as collection,
  argoArtifactUrl,
  getArgoWorkflow,
  type ArgoWorkflow,
  type ArgoNode,
} from './Argo';
import {
  listResources,
  nativeResourcePath,
  setScheduleSuspended,
  NATIVE_API_VERSION,
  type NativeResource,
} from './ArgoResources';
import { V2RuntimeState } from './NativeViewTypes';

export const PIPELINE = 'pipelines.kubeflow.org/pipeline';
export const EXPERIMENT = 'pipelines.kubeflow.org/experiment';
export const DISPLAY_NAME = 'pipelines.kubeflow.org/display-name';
export const DESCRIPTION = 'pipelines.kubeflow.org/description';
export const enc = encodeURIComponent;
export const STORAGE_STATE = 'pipelines.kubeflow.org/storage-state';
export type UiRun = ArgoWorkflow & { live: boolean; storageState?: string };
export const resourceMatches = (resource: NativeResource | undefined, id?: string | null) =>
  !!resource && !!id && (resource.metadata.uid === id || resource.metadata.name === id);
export const resourceId = (resource: NativeResource) =>
  resource.metadata.uid || resource.metadata.name;
export const isRunArchived = (run: UiRun) =>
  (run.storageState || (run.live ? 'AVAILABLE' : 'ARCHIVED')) === 'ARCHIVED';
export const displayName = (resource: {
  metadata: { name: string; annotations?: Record<string, string> };
  spec?: Record<string, any>;
}) =>
  (typeof resource.spec?.displayName === 'string' && resource.spec.displayName) ||
  resource.metadata.annotations?.[DISPLAY_NAME] ||
  resource.metadata.name;
export const description = (resource: NativeResource) =>
  (typeof resource.spec?.description === 'string' && resource.spec.description) ||
  resource.metadata.annotations?.[DESCRIPTION] ||
  '';
export const pipelineId = (resource: NativeResource) =>
  resource.kind === 'Pipeline'
    ? resourceId(resource)
    : resource.metadata.labels?.[PIPELINE] || resource.metadata.name;
export const isExperimentArchived = (experiment?: NativeResource) =>
  experiment?.spec?.storageState === 'ARCHIVED';
export const runHref = (run: ArgoWorkflow) => `/runs/details/${enc(run.metadata.uid)}`;
export const pipelineHref = (version: NativeResource) =>
  `/pipelines/details/${enc(pipelineId(version))}/version/${enc(resourceId(version))}`;
export const experimentHref = (name: string) => `/experiments/details/${enc(name)}`;
export function runState(run: ArgoWorkflow): V2RuntimeState {
  if (run.status?.message === 'terminated' || run.spec.shutdown === 'Terminate')
    return V2RuntimeState.CANCELED;
  return (
    (
      {
        Pending: V2RuntimeState.PENDING,
        Running: V2RuntimeState.RUNNING,
        Succeeded: V2RuntimeState.SUCCEEDED,
        Failed: V2RuntimeState.FAILED,
        Error: V2RuntimeState.FAILED,
      } as Record<string, V2RuntimeState>
    )[run.status?.phase || ''] || V2RuntimeState.RUNTIME_STATE_UNSPECIFIED
  );
}

// What a run row needs; Argo Server projects the rest away.
const RUN_SUMMARY_FIELDS = [
  'metadata',
  'items.metadata',
  'items.spec.shutdown',
  'items.status.phase',
  'items.status.startedAt',
  'items.status.finishedAt',
  'items.status.message',
].join(',');
const archivedExperimentIds = (experiments: NativeResource[]) =>
  new Set(
    experiments
      .filter(isExperimentArchived)
      .flatMap((experiment) => [experiment.metadata.uid, experiment.metadata.name]),
  );
/** A summary as the UI needs it: whether the engine still holds it, and its storage state. */
function summarize(
  summary: ArgoWorkflow,
  live: boolean,
  archivedExperiments: Set<string | undefined>,
): UiRun {
  const metadata = summary.metadata;
  return {
    ...summary,
    spec: summary.spec || {},
    live,
    archived: !live,
    storageState: archivedExperiments.has(metadata.labels?.[EXPERIMENT] || '')
      ? 'ARCHIVED'
      : metadata.labels?.[STORAGE_STATE] || metadata.annotations?.[STORAGE_STATE] || 'AVAILABLE',
  };
}
/** The engine's live pipeline workflows, metadata only: cheap, and authoritative on liveness. */
function liveWorkflowMetadata(namespace: string, signal?: AbortSignal) {
  return collection<Pick<ArgoWorkflow, 'metadata'>>(
    `/kubernetes/apis/argoproj.io/v1alpha1/namespaces/${enc(namespace)}/workflows`,
    new URLSearchParams({ labelSelector: PIPELINE, limit: '100' }),
    'continue',
    signal,
    'application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1,application/json;q=0.9',
  );
}
export interface RunPageRequest {
  pageSize: number;
  /** Argo's offset token from the previous page; empty for the first. */
  pageToken?: string;
  /** Which storage state to list; omitted, every run counts. */
  archived?: boolean;
  experiment?: NativeResource;
}
export interface RunPage {
  runs: UiRun[];
  next: string;
  total: number;
}
/** What every page in a namespace needs: which experiments are archived, and which runs the engine still holds. */
interface RunPageContext {
  archivedExperiments: Set<string | undefined>;
  liveIndex: Map<string | undefined, ArgoWorkflow['metadata']>;
}
async function runPageContext(namespace: string, signal?: AbortSignal): Promise<RunPageContext> {
  // Liveness comes from the engine's own metadata index, not from whether
  // Argo Server's informer has caught up with a relabelled workflow: the
  // storage-state actions must name a workflow that still exists.
  const [experiments, liveMetadata] = await Promise.all([
    listResources(namespace, 'experiments', signal),
    liveWorkflowMetadata(namespace, signal),
  ]);
  return {
    archivedExperiments: archivedExperimentIds(experiments),
    liveIndex: new Map(liveMetadata.map((run) => [run.metadata.uid, run.metadata])),
  };
}
/**
 * One page of runs from Argo Server's merged live/archived list, which pages
 * by offset and selects by label: a tenant with tens of thousands of archived
 * runs costs a page, not the inventory. Argo orders live workflows before
 * archived rows, each newest first. Runs of an archived experiment carry no
 * label of their own, so the archived view with such experiments is the one
 * case that still walks the inventory.
 */
export async function listUiRunPage(
  namespace: string,
  request: RunPageRequest,
  signal?: AbortSignal,
): Promise<RunPage> {
  return pageRuns(namespace, request, await runPageContext(namespace, signal), signal);
}
async function pageRuns(
  namespace: string,
  request: RunPageRequest,
  { archivedExperiments, liveIndex }: RunPageContext,
  signal?: AbortSignal,
): Promise<RunPage> {
  const offset = Number(request.pageToken || 0);
  if (request.archived && archivedExperiments.size) {
    const all = (await listUiRuns(namespace, signal))
      .filter(isRunArchived)
      .sort((a, b) =>
        (b.metadata.creationTimestamp || '').localeCompare(a.metadata.creationTimestamp || ''),
      );
    const runs = all.slice(offset, offset + request.pageSize);
    return {
      runs,
      next: offset + request.pageSize < all.length ? String(offset + request.pageSize) : '',
      total: all.length,
    };
  }
  const selectors = [PIPELINE];
  if (request.experiment)
    selectors.push(
      `${EXPERIMENT} in (${[request.experiment.metadata.uid, request.experiment.metadata.name].filter(Boolean).join(',')})`,
    );
  if (request.archived) selectors.push(`${STORAGE_STATE}=ARCHIVED`);
  else if (request.archived === false) {
    selectors.push(`${STORAGE_STATE}!=ARCHIVED`);
    if (archivedExperiments.size)
      selectors.push(`${EXPERIMENT} notin (${[...archivedExperiments].filter(Boolean).join(',')})`);
  }
  const query = new URLSearchParams({
    'listOptions.labelSelector': selectors.join(','),
    'listOptions.limit': String(request.pageSize),
    'listOptions.continue': String(offset),
    'listOptions.fieldSelector': 'ext.showRemainingItemCount=true',
    fields: RUN_SUMMARY_FIELDS,
  });
  const result = await (
    await argoRequest(`/argo/api/v1/workflows/${enc(namespace)}?${query}`, signal)
  ).json();
  // A completed workflow still in etcd is listed live and from the archive;
  // keep the live copy.
  const runs = new Map<string, ArgoWorkflow>();
  for (const run of result.items || [])
    if (!runs.get(run.metadata.uid)?.metadata.resourceVersion || run.metadata.resourceVersion)
      runs.set(run.metadata.uid, run);
  return {
    runs: [...runs.values()].map((run) => {
      const metadata = liveIndex.get(run.metadata.uid) || run.metadata;
      return summarize({ ...run, metadata }, liveIndex.has(metadata.uid), archivedExperiments);
    }),
    next: result.metadata?.continue || '',
    total: offset + (result.items || []).length + (result.metadata?.remainingItemCount || 0),
  };
}
/**
 * The newest active runs of each experiment, by experiment id: one Argo page
 * per experiment, as stock's experiment list requested, with the namespace
 * lookups shared. Argo lists live runs first, so each list is re-sorted.
 */
export async function recentExperimentRuns(
  namespace: string,
  experiments: NativeResource[],
  count: number,
  signal?: AbortSignal,
): Promise<Map<string, UiRun[]>> {
  const context = await runPageContext(namespace, signal);
  const pages = await Promise.all(
    experiments.map((experiment) =>
      pageRuns(namespace, { pageSize: count, archived: false, experiment }, context, signal),
    ),
  );
  return new Map(
    experiments.map((experiment, index) => [
      resourceId(experiment),
      pages[index].runs.sort((a, b) =>
        (b.metadata.creationTimestamp || '').localeCompare(a.metadata.creationTimestamp || ''),
      ),
    ]),
  );
}
export async function listUiRuns(namespace: string, signal?: AbortSignal): Promise<UiRun[]> {
  const [liveMetadata, summaries, experiments] = await Promise.all([
    collection<Pick<ArgoWorkflow, 'metadata'>>(
      `/kubernetes/apis/argoproj.io/v1alpha1/namespaces/${enc(namespace)}/workflows`,
      new URLSearchParams({ labelSelector: PIPELINE, limit: '100' }),
      'continue',
      signal,
      'application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1,application/json;q=0.9',
    ),
    collection<ArgoWorkflow>(
      `/argo/api/v1/workflows/${enc(namespace)}`,
      new URLSearchParams({
        'listOptions.labelSelector': PIPELINE,
        'listOptions.limit': '100',
        // Argo's combined live/SQL list needs the total count to paginate both.
        'listOptions.fieldSelector': 'ext.showRemainingItemCount=true',
        fields: RUN_SUMMARY_FIELDS,
      }),
      'listOptions.continue',
      signal,
    ),
    listResources(namespace, 'experiments', signal),
  ]);
  const liveIndex = new Map(liveMetadata.map((run) => [run.metadata.uid, run.metadata]));
  const runs = new Map<string, ArgoWorkflow>();
  for (const run of summaries) {
    // Prefer live summaries over their SQL duplicates. Argo's SQLite cache may
    // omit an Archived-labelled CR that still exists, so liveness also needs
    // the lightweight Kubernetes identity index, not an archive label guess.
    if (!runs.get(run.metadata.uid)?.metadata.resourceVersion || run.metadata.resourceVersion)
      runs.set(run.metadata.uid, run);
  }
  for (const metadata of liveIndex.values())
    if (!runs.has(metadata.uid)) runs.set(metadata.uid, { metadata, spec: {} });
  // A run is archived when its own label says so or its experiment is: the
  // experiment cascade writes nothing to the runs, however many there are.
  const archivedExperiments = new Set(
    experiments
      .filter(isExperimentArchived)
      .flatMap((experiment) => [experiment.metadata.uid, experiment.metadata.name]),
  );
  return [...runs.values()].map((summary) => {
    const metadata = liveIndex.get(summary.metadata.uid) || summary.metadata;
    const live = liveIndex.has(metadata.uid) || !!summary.metadata.resourceVersion;
    return {
      ...summary,
      metadata,
      spec: summary.spec || {},
      live,
      archived: !live,
      storageState: archivedExperiments.has(metadata.labels?.[EXPERIMENT] || '')
        ? 'ARCHIVED'
        : metadata.labels?.[STORAGE_STATE] || metadata.annotations?.[STORAGE_STATE] || 'AVAILABLE',
    };
  });
}
/**
 * One run by uid without walking the inventory: the engine's live identities
 * are a cheap metadata-only list and name the workflow; anything else is read
 * from the archive by uid.
 */
export async function getUiRun(
  namespace: string,
  uid: string,
  signal?: AbortSignal,
): Promise<UiRun> {
  const [liveMetadata, experiments] = await Promise.all([
    liveWorkflowMetadata(namespace, signal),
    listResources(namespace, 'experiments', signal),
  ]);
  const live = liveMetadata.find((run) => run.metadata.uid === uid);
  let workflow: ArgoWorkflow;
  try {
    workflow = await getArgoWorkflow(
      live
        ? { metadata: live.metadata, spec: {} }
        : { metadata: { uid, name: '', namespace }, spec: {}, archived: true },
      signal,
    );
  } catch (error) {
    if (!live && error instanceof ArgoRequestError && error.status === 404)
      throw new Error('Run not found in this namespace. It may have been deleted.', {
        cause: error,
      });
    throw error;
  }
  const summary = summarize(workflow, !!live, archivedExperimentIds(experiments));
  return { ...workflow, live: summary.live, storageState: summary.storageState };
}
/**
 * The storage-state label is written where the run lives: the native API
 * server patches a live workflow and rewrites an archived row, since Argo
 * Server cannot change archived workflows.
 */
async function setRunStorage(run: UiRun | ArgoWorkflow, storageState: string) {
  if (run.metadata.labels?.[STORAGE_STATE] === storageState) return;
  const live = 'live' in run ? run.live : !run.archived;
  await argoRequest(nativeResourcePath(run.metadata.namespace, 'runstoragestates'), undefined, {
    method: 'POST',
    body: JSON.stringify({
      apiVersion: NATIVE_API_VERSION,
      kind: 'RunStorageState',
      metadata: { name: run.metadata.uid, namespace: run.metadata.namespace },
      spec: {
        storageState,
        ...(live ? { workflowName: run.metadata.name } : {}),
      },
    }),
  });
}
export async function archiveRun(run: ArgoWorkflow) {
  if (!['Succeeded', 'Failed', 'Error'].includes(run.status?.phase || ''))
    throw new Error('Only completed runs can be archived.');
  await setRunStorage(run, 'ARCHIVED');
}
export async function restoreRun(run: ArgoWorkflow) {
  const experimentId = run.metadata.labels?.[EXPERIMENT];
  if (experimentId) {
    const experiment = (await listResources(run.metadata.namespace, 'experiments')).find(
      (resource) => resourceMatches(resource, experimentId),
    );
    if (!experiment) throw new Error('Experiment not found; cannot restore its run.');
    if (isExperimentArchived(experiment))
      throw new Error('Unarchive the experiment first to allow the run to be restored.');
  }
  await setRunStorage(run, 'AVAILABLE');
}
export async function setExperimentStorage(
  namespace: string,
  experiment: NativeResource,
  storageState: string,
) {
  if (!experiment.metadata.uid || !experiment.metadata.resourceVersion)
    throw new Error('Refresh the experiment before updating it.');
  if (experiment.metadata.namespace && experiment.metadata.namespace !== namespace)
    throw new Error('Experiment namespace does not match.');
  if (storageState === 'ARCHIVED') {
    const identities = new Set([experiment.metadata.uid, experiment.metadata.name]);
    // Complete authorization/list checks before any mutation. Suspension precedes
    // publishing the experiment state, which is the final step.
    const schedules = await listResources(namespace, 'cron-workflows');
    const associatedSchedules = schedules.filter(
      (schedule) =>
        schedule.metadata.namespace === namespace &&
        identities.has(schedule.spec?.workflowMetadata?.labels?.[EXPERIMENT]),
    );
    for (const schedule of associatedSchedules) {
      if (schedule.spec?.suspend) continue;
      if (!schedule.metadata.uid || !schedule.metadata.resourceVersion)
        throw new Error('Refresh the recurring run before archiving its experiment.');
      try {
        await setScheduleSuspended(namespace, schedule, true);
      } catch (error) {
        if (!(error instanceof ArgoRequestError) || error.status !== 404) throw error;
      }
    }
  }
  // The runs are not touched: their storage state derives from the experiment's.
  await argoRequest(
    nativeResourcePath(namespace, 'experiments', experiment.metadata.name),
    undefined,
    {
      method: 'PUT',
      body: JSON.stringify({ ...experiment, spec: { ...experiment.spec, storageState } }),
    },
  );
}
export async function deleteArchivedRun(run: ArgoWorkflow) {
  const root = `/kubernetes/apis/argoproj.io/v1alpha1/namespaces/${enc(run.metadata.namespace)}/workflows/${enc(run.metadata.name)}`;
  let live: ArgoWorkflow | undefined;
  try {
    live = await (await argoRequest(root)).json();
  } catch (error) {
    if (!(error instanceof ArgoRequestError) || error.status !== 404) throw error;
  }
  if (live) {
    if (live.metadata.uid !== run.metadata.uid)
      throw new Error('Workflow name was reused; refresh before deleting.');
    await argoRequest(root, undefined, {
      method: 'DELETE',
      body: JSON.stringify({
        apiVersion: 'v1',
        kind: 'DeleteOptions',
        preconditions: { uid: run.metadata.uid },
      }),
    });
  }
  try {
    await argoRequest(
      `/argo/api/v1/archived-workflows/${enc(run.metadata.uid)}?namespace=${enc(run.metadata.namespace)}`,
      undefined,
      { method: 'DELETE' },
    );
  } catch (error) {
    if (!(error instanceof ArgoRequestError) || error.status !== 404) throw error;
  }
}
export async function deleteNativeResource(namespace: string, resource: NativeResource) {
  if (!resource.metadata.uid)
    throw new Error('Refresh before deleting this resource; its UID is missing.');
  const native = {
    Experiment: 'experiments',
    Pipeline: 'pipelines',
    PipelineVersion: 'pipelineversions',
  }[resource.kind];
  if (!native && resource.kind !== 'CronWorkflow' && resource.kind !== 'ConfigMap')
    throw new Error('Unsupported resource kind.');
  const path = native
    ? nativeResourcePath(namespace, native, resource.metadata.name)
    : resource.kind === 'ConfigMap'
      ? `/kubernetes/api/v1/namespaces/${enc(namespace)}/configmaps/${enc(resource.metadata.name)}`
      : `/kubernetes/apis/argoproj.io/v1alpha1/namespaces/${enc(namespace)}/cronworkflows/${enc(resource.metadata.name)}`;
  await argoRequest(path, undefined, {
    method: 'DELETE',
    body: JSON.stringify({
      apiVersion: 'v1',
      kind: 'DeleteOptions',
      propagationPolicy: 'Orphan',
      preconditions: { uid: resource.metadata.uid },
    }),
  });
}
export async function listVersions(namespace: string, signal?: AbortSignal) {
  return listResources(namespace, 'pipeline-versions', signal);
}
export async function downloadArtifact(run: ArgoWorkflow, node: ArgoNode, port: string) {
  const response = await argoRequest(argoArtifactUrl(run, node, port));
  const url = URL.createObjectURL(await response.blob());
  const link = document.createElement('a');
  link.href = url;
  link.download = port;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 0);
}
export type TaskLogSource = 'live' | 'archive';
export interface TaskLogUpdate {
  source: TaskLogSource;
  lines: string[];
}
const TERMINAL_PHASES = new Set(['Succeeded', 'Failed', 'Error', 'Skipped', 'Omitted']);

function parseLogEntry(line: string): string {
  const entry = JSON.parse(line);
  if (entry.error) throw new Error(entry.error.message || 'Log stream failed.');
  return entry.result.content as string;
}

/** Yield Argo Server's newline-delimited log stream as lines arrive, never buffering it whole. */
async function* livePodLogs(
  run: ArgoWorkflow,
  podName: string,
  follow: boolean,
  signal?: AbortSignal,
): AsyncGenerator<TaskLogUpdate> {
  const options = new URLSearchParams({
    podName,
    'logOptions.container': 'main',
    'logOptions.follow': String(follow),
  });
  const response = await argoRequest(
    `/argo/api/v1/workflows/${enc(run.metadata.namespace)}/${enc(run.metadata.name)}/log?${options}`,
    signal,
  );
  const reader = response.body?.getReader();
  if (!reader) {
    const lines = (await response.text()).split('\n').filter(Boolean).map(parseLogEntry);
    if (lines.length) yield { source: 'live', lines };
    return;
  }
  const decoder = new TextDecoder();
  let buffer = '';
  while (true) {
    const { value, done } = await reader.read();
    buffer += decoder.decode(value, { stream: !done });
    const parts = buffer.split('\n');
    buffer = done ? '' : parts.pop() || '';
    const lines = parts.filter(Boolean).map(parseLogEntry);
    if (lines.length) yield { source: 'live', lines };
    if (done) return;
  }
}

async function findTaskPod(run: ArgoWorkflow, node: ArgoNode, signal?: AbortSignal) {
  const query = new URLSearchParams({
    labelSelector: `workflows.argoproj.io/workflow=${run.metadata.name}`,
  });
  const pods = await (
    await argoRequest(
      `/kubernetes/api/v1/namespaces/${enc(run.metadata.namespace)}/pods?${query}`,
      signal,
    )
  ).json();
  return pods.items?.find(
    (pod: { metadata: { annotations?: Record<string, string> } }) =>
      pod.metadata.annotations?.['workflows.argoproj.io/node-id'] === node.id,
  ) as { metadata: { name: string } } | undefined;
}

/**
 * Task logs in full. A running task streams live from its pod and keeps
 * following until the pod finishes. A finished task reads the complete
 * `main-logs` artifact that Argo archived, which also serves runs whose
 * workflow object or pod is gone; if nothing was archived, the pod's full log
 * is used while the pod still exists.
 */
export async function* streamTaskLogs(
  run: ArgoWorkflow,
  node: ArgoNode,
  signal?: AbortSignal,
): AsyncGenerator<TaskLogUpdate> {
  node = componentPod(run, node);
  const archived = !!node.outputs?.artifacts?.some((artifact) => artifact.name === 'main-logs');
  const finished = TERMINAL_PHASES.has(node.phase || '');
  if (!run.archived && (!finished || !archived)) {
    const pod = await findTaskPod(run, node, signal);
    if (pod) {
      yield* livePodLogs(run, pod.metadata.name, !finished, signal);
      return;
    }
    if (!archived)
      throw new Error(
        finished
          ? 'The task pod is gone and its logs were not archived before deletion.'
          : 'The task pod is not available yet.',
      );
  }
  if (!archived) throw new Error('No archived logs were recorded for this task.');
  const text = await (await argoRequest(argoArtifactUrl(run, node, 'main-logs'), signal)).text();
  yield { source: 'archive', lines: text.replace(/\n$/, '').split('\n') };
}
export async function retryRun(run: ArgoWorkflow) {
  const path = `/argo/api/v1/workflows/${enc(run.metadata.namespace)}/${enc(run.metadata.name)}`;
  const current = await (await argoRequest(path)).json();
  if (current.metadata?.uid !== run.metadata.uid)
    throw new Error('This workflow name was reused. Refresh before retrying.');
  await argoRequest(`${path}/retry`, undefined, {
    method: 'PUT',
    body: JSON.stringify({
      namespace: run.metadata.namespace,
      name: run.metadata.name,
      restartSuccessful: false,
    }),
  });
}
