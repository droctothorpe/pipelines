// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0

import { afterEach, expect, it, vi } from 'vitest';
import { setArgoToken } from './Argo';
import {
  createResource,
  deleteExperiment,
  setScheduleSuspended,
  submitRun,
  workflowAction,
  type NativeResource,
} from './ArgoResources';

const version: NativeResource = {
  apiVersion: 'pipelines.kubeflow.org/v1alpha1',
  kind: 'PipelineVersion',
  metadata: {
    name: 'pipeline-abc123',
    labels: {
      'pipelines.kubeflow.org/pipeline': 'pipeline',
      'pipelines.kubeflow.org/version': 'abc123',
    },
  },
  spec: {},
};
// The namespace's Argo artifact repositories, which runs bind to at submit.
const repositories = {
  metadata: { annotations: { 'workflows.argoproj.io/default-artifact-repository': 'default' } },
  data: {
    default: 's3:\n  bucket: argo-artifacts\n  endpoint: minio:9000\n',
    archive: 's3:\n  bucket: new-bucket\n  endpoint: minio:9000\n',
    exports: 'gcs:\n  bucket: new-bucket\n',
  },
};
const mock = () =>
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string) =>
      String(url).endsWith('/configmaps/artifact-repositories')
        ? new Response(JSON.stringify(repositories))
        : new Response('{}'),
    ),
  );
const submission = () => vi.mocked(fetch).mock.calls.find(([, init]) => init?.method === 'POST')!;
afterEach(() => {
  vi.unstubAllGlobals();
  setArgoToken('');
});

it('creates versions without an update/overwrite fallback', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(async () => new Response('{}', { status: 409 })),
  );
  await expect(createResource('team', 'pipeline-versions', version)).rejects.toThrow('409');
  expect(fetch).toHaveBeenCalledTimes(1);
  const [url, options] = vi.mocked(fetch).mock.calls[0];
  expect(options?.method).toBe('POST');
  // Versions are objects of the aggregated API, never WorkflowTemplates.
  expect(url).toBe(
    '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1/namespaces/team/pipelineversions',
  );
});

it('rejects manifests targeting another namespace', async () => {
  mock();
  await expect(
    createResource('team', 'pipeline-versions', {
      ...version,
      metadata: { ...version.metadata, namespace: 'someone-else' },
    }),
  ).rejects.toThrow('namespace team');
  expect(fetch).not.toHaveBeenCalled();
});

it('submits native workflows with version and experiment labels', async () => {
  mock();
  setArgoToken('test-namespace-token');
  const bound = structuredClone(version);
  bound.metadata.annotations = { 'pipelines.kubeflow.org/artifact-root-binding': 'v1' };
  await submitRun('team', bound, { factor: '1.2' }, 'experiment-a');
  const [url, options] = submission();
  expect(url).toBe('/argo/api/v1/workflows/team');
  expect(options?.headers).toMatchObject({ Authorization: 'Bearer test-namespace-token' });
  const body = JSON.parse(options?.body as string);
  // The version's spec is submitted inline; nothing references a cluster template.
  expect(body.workflow.spec.workflowTemplateRef).toBeUndefined();
  expect(
    body.workflow.metadata.annotations['pipelines.kubeflow.org/workflow-template'],
  ).toBeUndefined();
  expect(body.workflow.metadata.labels['pipelines.kubeflow.org/experiment']).toBe('experiment-a');
  expect(body.workflow.metadata.labels['pipelines.kubeflow.org/storage-state']).toBe('AVAILABLE');
  expect(
    body.workflow.metadata.annotations['pipelines.kubeflow.org/storage-state'],
  ).toBeUndefined();
  // No root anywhere: the run follows the namespace's default repository.
  expect(body.workflow.metadata.annotations['pipelines.kubeflow.org/pipeline-root']).toBe(
    's3://argo-artifacts',
  );
  expect(body.workflow.metadata.annotations['pipelines.kubeflow.org/artifact-bucket']).toBe(
    'argo-artifacts',
  );
  expect(body.workflow.spec.artifactRepositoryRef).toBeUndefined();
  // A hand-written template without bindings is submitted as it is.
  vi.mocked(fetch).mockClear();
  await submitRun('team', version, {}, 'experiment-a');
  const plain = JSON.parse(submission()[1]?.body as string).workflow;
  expect(plain.metadata.annotations['pipelines.kubeflow.org/pipeline-root']).toBeUndefined();
});

it('binds root artifact inputs from the arguments and records their URIs with the parameters', async () => {
  mock();
  const taking = structuredClone(version);
  taking.metadata.annotations = {
    'pipelines.kubeflow.org/artifact-root-binding': 'v1',
    'pipelines.kubeflow.org/input-artifact-types': JSON.stringify({ model: 'system.Model@0.0.1' }),
  };
  taking.spec = {
    ...taking.spec,
    entrypoint: 'root',
    templates: [{ name: 'root', inputs: { artifacts: [{ name: 'model' }] } }],
  };
  await submitRun(
    'team',
    taking,
    { factor: '1.2', model: 's3://argo-artifacts/models/v1.bin' },
    'experiment-a',
  );
  const body = JSON.parse(submission()[1]?.body as string).workflow;
  expect(body.spec.arguments.artifacts).toEqual([{ name: 'model', s3: { key: 'models/v1.bin' } }]);
  const parameters = Object.fromEntries(
    body.spec.arguments.parameters.map((p: { name: string; value: string }) => [p.name, p.value]),
  );
  expect(parameters.factor).toBe('1.2');
  expect(parameters['kfp-uri-model']).toBe('s3://argo-artifacts/models/v1.bin');
  expect(JSON.parse(parameters['kfp-meta-model']).type).toBe('system.Model@0.0.1');
  expect(parameters.model).toBeUndefined();
  expect(JSON.parse(body.metadata.annotations['pipelines.kubeflow.org/parameters'])).toEqual({
    factor: '1.2',
    model: 's3://argo-artifacts/models/v1.bin',
  });
  vi.mocked(fetch).mockClear();
  await expect(submitRun('team', taking, { factor: '1' }, 'experiment-a')).rejects.toThrow(
    'Missing required artifact "model"',
  );
  expect(vi.mocked(fetch).mock.calls.find(([, init]) => init?.method === 'POST')).toBeUndefined();
});

it('refuses a root no namespace repository serves, before submitting anything', async () => {
  mock();
  await expect(
    submitRun('team', version, {}, '', 'Nowhere', '', '', 's3://elsewhere/x'),
  ).rejects.toThrow('No artifact repository in this namespace serves s3://elsewhere');
  expect(vi.mocked(fetch).mock.calls.every(([, init]) => init?.method !== 'POST')).toBe(true);
});

it.each([
  ['s3://new-bucket/a/b', 'archive'],
  ['gs://new-bucket/a/b', 'exports'],
])('applies a custom pipeline root without changing the version: %s', async (root, entry) => {
  mock();
  const compiled = structuredClone(version);
  compiled.metadata.annotations = {
    'pipelines.kubeflow.org/artifact-root-binding': 'v1',
    'pipelines.kubeflow.org/artifact-repository': 's3://old-bucket',
  };
  compiled.spec = {
    entrypoint: 'root',
    templates: [
      {
        name: 'root',
        outputs: {
          artifacts: [
            {
              name: 'data',
              s3: {
                key: '{{workflow.annotations.pipelines.kubeflow.org/artifact-key-prefix}}data',
              },
            },
          ],
        },
      },
    ],
  };
  const before = JSON.stringify(compiled);
  await submitRun('team', compiled, {}, '', 'Custom root', '', '', root);
  const body = JSON.parse(submission()[1]?.body as string).workflow;
  expect(body.metadata.annotations['pipelines.kubeflow.org/artifact-repository']).toBe(root);
  expect(body.metadata.annotations['pipelines.kubeflow.org/artifact-bucket']).toBe('new-bucket');
  expect(body.metadata.annotations['pipelines.kubeflow.org/artifact-key-prefix']).toBe('a/b/');
  // The entry serving the root is selected; artifacts stay key-only.
  expect(body.spec.artifactRepositoryRef).toEqual({ key: entry });
  expect(body.spec.templates).toEqual(compiled.spec!.templates);
  expect(body.spec.workflowTemplateRef).toBeUndefined();
  expect(JSON.stringify(compiled)).toBe(before);
});

it('deletes only the experiment object, using its UID precondition', async () => {
  mock();
  await expect(
    deleteExperiment('team', {
      apiVersion: 'pipelines.kubeflow.org/v1alpha1',
      kind: 'Experiment',
      metadata: { name: 'experiment-a' },
    }),
  ).rejects.toThrow('UID is missing');
  expect(fetch).not.toHaveBeenCalled();
  await deleteExperiment('team', {
    apiVersion: 'pipelines.kubeflow.org/v1alpha1',
    kind: 'Experiment',
    metadata: { name: 'experiment-a', uid: 'uid-a' },
  });
  expect(fetch).toHaveBeenCalledTimes(1);
  const [url, options] = vi.mocked(fetch).mock.calls[0];
  expect(url).toBe(
    '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1/namespaces/team/experiments/experiment-a',
  );
  expect(JSON.parse(options?.body as string).preconditions).toEqual({ uid: 'uid-a' });
});

it('preserves resourceVersion when changing a CronWorkflow', async () => {
  mock();
  await setScheduleSuspended(
    'team',
    {
      ...version,
      kind: 'CronWorkflow',
      metadata: { name: 'schedule', resourceVersion: '123' },
      spec: { schedule: '0 9 * * *', suspend: true },
    },
    false,
  );
  const body = JSON.parse(vi.mocked(fetch).mock.calls[0][1]?.body as string);
  expect(body.cronWorkflow.metadata.resourceVersion).toBe('123');
  expect(body.cronWorkflow.spec.suspend).toBe(false);
});

it('refuses a same-name replacement before a workflow mutation', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(
      async () =>
        new Response(
          JSON.stringify({
            metadata: { name: 'run', namespace: 'team', uid: 'replacement' },
            spec: {},
          }),
        ),
    ),
  );
  await expect(
    workflowAction(
      { metadata: { name: 'run', namespace: 'team', uid: 'original' }, spec: {} },
      'resume',
    ),
  ).rejects.toThrow('reused');
  expect(vi.mocked(fetch).mock.calls.every(([, options]) => !options?.method)).toBe(true);
});

it('reports denied workflow operations without retrying through another backend', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(async () => new Response('{}', { status: 403 })),
  );
  await expect(
    workflowAction(
      { metadata: { name: 'run', namespace: 'team', uid: 'uid' }, spec: {} },
      'resume',
    ),
  ).rejects.toThrow('403');
  expect(fetch).toHaveBeenCalledTimes(1);
});

it('binds a configured MLflow plugin into the run annotation and hooks', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string) =>
      String(url).endsWith('/configmaps/kfp-launcher')
        ? new Response(
            JSON.stringify({
              data: {
                'plugins.mlflow': JSON.stringify({
                  endpoint: 'http://mlflow:5000',
                  settings: { authType: 'none' },
                }),
              },
            }),
          )
        : new Response('{}'),
    ),
  );
  await submitRun('team', version, {}, 'experiment-a');
  const body = JSON.parse(submission()[1]?.body as string).workflow;
  expect(
    JSON.parse(body.metadata.annotations['pipelines.kubeflow.org/plugins']).mlflow.endpoint,
  ).toBe('http://mlflow:5000');
  expect(body.spec.hooks.exit.templateRef).toEqual({
    name: 'kfp-plugins',
    template: 'kfp-plugins-exit',
  });
  expect(body.spec.hooks['kfp-plugins-start'].expression).toBe('workflow.status == "Running"');
});
