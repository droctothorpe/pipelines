// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0

import { argoRequest, getArgoWorkflow, listNativeItems, type ArgoWorkflow } from './Argo';
import { bindArtifactRoot } from './NativeArtifacts';
import { bindPlugins } from './NativePlugins';
import { bindRootArtifacts, runArguments } from './NativeRootArtifacts';
import { prepareArtifactLists } from './NativeArtifactLists';

export interface NativeResource {
  apiVersion: string;
  kind: string;
  metadata: {
    name: string;
    uid?: string;
    namespace?: string;
    resourceVersion?: string;
    creationTimestamp?: string;
    labels?: Record<string, string>;
    annotations?: Record<string, string>;
  };
  spec?: Record<string, any>;
  data?: Record<string, string>;
}
const encode = encodeURIComponent;
/** The native aggregated API: experiments, pipelines and versions in SQL behind the kube-apiserver. */
export const NATIVE_API = '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1';
export const NATIVE_API_VERSION = 'pipelines.kubeflow.org/v1alpha1';
export type ResourceKind =
  'pipeline-versions' | 'cron-workflows' | 'experiments' | 'pipelines' | 'schedule-limits';
const configMapKinds: Partial<Record<ResourceKind, string>> = {
  'schedule-limits': 'schedule-limit',
};
const nativeKinds: Partial<Record<ResourceKind, { plural: string; kind: string }>> = {
  experiments: { plural: 'experiments', kind: 'Experiment' },
  pipelines: { plural: 'pipelines', kind: 'Pipeline' },
  'pipeline-versions': { plural: 'pipelineversions', kind: 'PipelineVersion' },
};
export const nativeResourcePath = (namespace: string, plural: string, name?: string) =>
  `${NATIVE_API}/namespaces/${encode(namespace)}/${plural}` + (name ? '/' + encode(name) : '');

function resourcePath(namespace: string, kind: ResourceKind, name?: string) {
  if (nativeKinds[kind]) return nativeResourcePath(namespace, nativeKinds[kind]!.plural, name);
  const root = configMapKinds[kind]
    ? `/kubernetes/api/v1/namespaces/${encode(namespace)}/configmaps`
    : `/argo/api/v1/${kind}/${encode(namespace)}`;
  return root + (name ? '/' + encode(name) : '');
}

export async function listResources(
  namespace: string,
  kind: ResourceKind,
  signal?: AbortSignal,
): Promise<NativeResource[]> {
  const kubernetes = !!configMapKinds[kind] || !!nativeKinds[kind];
  const query = new URLSearchParams(
    configMapKinds[kind]
      ? { labelSelector: `pipelines.kubeflow.org/resource=${configMapKinds[kind]}`, limit: '100' }
      : nativeKinds[kind]
        ? { limit: '100' }
        : {
            'listOptions.labelSelector': 'pipelines.kubeflow.org/pipeline',
            'listOptions.limit': '100',
          },
  );
  const items = await listNativeItems<NativeResource>(
    resourcePath(namespace, kind),
    query,
    kubernetes ? 'continue' : 'listOptions.continue',
    signal,
  );
  // Argo Server's protobuf JSON omits TypeMeta; the endpoint determines the kind.
  return items.map((item) => ({
    ...item,
    apiVersion: configMapKinds[kind]
      ? 'v1'
      : nativeKinds[kind]
        ? NATIVE_API_VERSION
        : 'argoproj.io/v1alpha1',
    kind: configMapKinds[kind]
      ? 'ConfigMap'
      : nativeKinds[kind]
        ? nativeKinds[kind]!.kind
        : 'CronWorkflow',
  }));
}

export async function createResource(
  namespace: string,
  kind: ResourceKind,
  resource: NativeResource,
) {
  const expected = {
    'pipeline-versions': 'PipelineVersion',
    'cron-workflows': 'CronWorkflow',
    experiments: 'Experiment',
    pipelines: 'Pipeline',
    'schedule-limits': 'ConfigMap',
  }[kind];
  if (
    resource?.kind !== expected ||
    !resource.metadata?.name ||
    (resource.metadata.namespace && resource.metadata.namespace !== namespace)
  ) {
    throw new Error(`Expected a named ${expected} in namespace ${namespace}.`);
  }
  if (
    kind === 'pipeline-versions' &&
    !resource.metadata.labels?.['pipelines.kubeflow.org/pipeline']
  )
    throw new Error(
      'A pipeline version needs the pipelines.kubeflow.org/pipeline label. Compile with the native KFP compiler.',
    );
  const body =
    configMapKinds[kind] || nativeKinds[kind] ? resource : { namespace, cronWorkflow: resource };
  return (
    await argoRequest(resourcePath(namespace, kind), undefined, {
      method: 'POST',
      body: JSON.stringify(body),
    })
  ).json();
}

export async function deleteExperiment(namespace: string, experiment: NativeResource) {
  if (!experiment.metadata.uid)
    throw new Error('Refresh the experiment before deleting it; its UID is missing.');
  // No owner references or run deletions: membership is only a workflow label.
  return argoRequest(resourcePath(namespace, 'experiments', experiment.metadata.name), undefined, {
    method: 'DELETE',
    body: JSON.stringify({
      apiVersion: 'v1',
      kind: 'DeleteOptions',
      preconditions: { uid: experiment.metadata.uid },
    }),
  });
}

export function parameterAnnotations(version: NativeResource, parameters: Record<string, string>) {
  const encoded = version.metadata.annotations?.['pipelines.kubeflow.org/parameter-types'];
  const types = JSON.parse(encoded || '{}');
  const values = Object.fromEntries(
    Object.entries(parameters).map(([key, value]) => [
      key,
      !types[key] || types[key] === 'String' ? value : JSON.parse(value),
    ]),
  );
  return {
    'pipelines.kubeflow.org/parameters': JSON.stringify(values),
    ...(encoded ? { 'pipelines.kubeflow.org/parameter-types': encoded } : {}),
  };
}

export async function submitRun(
  namespace: string,
  version: NativeResource,
  parameters: Record<string, string>,
  experiment: string,
  name?: string,
  description?: string,
  serviceAccountName?: string,
  pipelineRoot?: string,
) {
  const artifactRoot = await bindArtifactRoot(namespace, version, pipelineRoot);
  // Root artifact inputs ride in the arguments as URIs (A29).
  const bound = bindRootArtifacts(
    version,
    parameters,
    artifactRoot.annotations['pipelines.kubeflow.org/pipeline-root'],
    namespace,
  );
  const plugins = await bindPlugins(namespace);
  const labels = {
    ...version.metadata.labels,
    ...(version.metadata.uid ? { 'pipelines.kubeflow.org/version-id': version.metadata.uid } : {}),
    ...(experiment ? { 'pipelines.kubeflow.org/experiment': experiment } : {}),
    // Storage state is a label so Argo's archive filters it in SQL.
    'pipelines.kubeflow.org/storage-state': 'AVAILABLE',
  };
  const workflow = {
    apiVersion: 'argoproj.io/v1alpha1',
    kind: 'Workflow',
    metadata: {
      generateName: version.metadata.name.slice(0, 48) + '-',
      namespace,
      labels,
      annotations: {
        ...artifactRoot.annotations,
        ...plugins.annotations,
        ...parameterAnnotations(version, parameters),
        ...(name ? { 'pipelines.kubeflow.org/display-name': name } : {}),
        ...(description ? { 'pipelines.kubeflow.org/description': description } : {}),
      },
    },
    spec: {
      ...(await prepareArtifactLists(namespace, artifactRoot.spec)),
      ...(serviceAccountName ? { serviceAccountName } : {}),
      ...(Object.keys(plugins.hooks).length ? { hooks: plugins.hooks } : {}),
      arguments: runArguments(bound),
    },
  };
  return (
    await argoRequest(`/argo/api/v1/workflows/${encode(namespace)}`, undefined, {
      method: 'POST',
      body: JSON.stringify({ namespace, workflow }),
    })
  ).json();
}

export async function setScheduleSuspended(
  namespace: string,
  schedule: NativeResource,
  suspend: boolean,
) {
  // PUT retains the resourceVersion: stale edits conflict instead of overwriting.
  return (
    await argoRequest(
      resourcePath(namespace, 'cron-workflows', schedule.metadata.name),
      undefined,
      {
        method: 'PUT',
        body: JSON.stringify({
          namespace,
          name: schedule.metadata.name,
          cronWorkflow: { ...schedule, spec: { ...schedule.spec, suspend } },
        }),
      },
    )
  ).json();
}

export async function workflowAction(run: ArgoWorkflow, action: 'resume' | 'stop' | 'terminate') {
  const current = await getArgoWorkflow(run);
  if (current.archived) throw new Error('Archived workflows cannot be changed. Submit a new run.');
  return (
    await argoRequest(
      `/argo/api/v1/workflows/${encode(run.metadata.namespace)}/${encode(run.metadata.name)}/${action}`,
      undefined,
      {
        method: 'PUT',
        body: JSON.stringify({ namespace: run.metadata.namespace, name: run.metadata.name }),
      },
    )
  ).json();
}
