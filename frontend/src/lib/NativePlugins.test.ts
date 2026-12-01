// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { afterEach, expect, it, vi } from 'vitest';
import { bindPlugins, HOOKS, pluginsOutput } from './NativePlugins';

const launcher = (mlflow: unknown) => ({
  metadata: { name: 'kfp-launcher' },
  data: { 'plugins.mlflow': JSON.stringify(mlflow) },
});
const mock = (config?: unknown) =>
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string) =>
      String(url).endsWith('/configmaps/kfp-launcher')
        ? config
          ? new Response(JSON.stringify(config))
          : new Response('{}', { status: 404 })
        : new Response('{}'),
    ),
  );
afterEach(() => vi.unstubAllGlobals());

it('binds the namespace MLflow configuration into the annotation and hooks', async () => {
  mock(
    launcher({
      endpoint: 'http://mlflow.team:5000',
      timeout: '20s',
      settings: { authType: 'none', injectUserEnvVars: true },
    }),
  );
  const bound = await bindPlugins('team');
  expect(bound.hooks).toEqual(HOOKS);
  expect(JSON.parse(bound.annotations['pipelines.kubeflow.org/plugins'])).toEqual({
    mlflow: {
      endpoint: 'http://mlflow.team:5000',
      timeout: '20s',
      settings: { authType: 'none', injectUserEnvVars: true, workspacesEnabled: false },
      env: [],
    },
  });
});

it('defaults to kubernetes auth with the namespace as workspace and reads credentials from the fixed secret', async () => {
  mock(launcher({ endpoint: 'https://mlflow' }));
  let payload = JSON.parse(
    (await bindPlugins('team')).annotations['pipelines.kubeflow.org/plugins'],
  ).mlflow;
  expect(payload.settings).toEqual({
    authType: 'kubernetes',
    workspacesEnabled: true,
    workspace: 'team',
  });
  mock(
    launcher({
      endpoint: 'https://mlflow',
      settings: {
        authType: 'basic-auth',
        credentialSecretRef: { usernameKey: 'u', passwordKey: 'p' },
      },
    }),
  );
  payload = JSON.parse(
    (await bindPlugins('team')).annotations['pipelines.kubeflow.org/plugins'],
  ).mlflow;
  expect(payload.env).toEqual([
    {
      name: 'MLFLOW_TRACKING_USERNAME',
      valueFrom: { secretKeyRef: { name: 'kfp-mlflow-credentials', key: 'u' } },
    },
    {
      name: 'MLFLOW_TRACKING_PASSWORD',
      valueFrom: { secretKeyRef: { name: 'kfp-mlflow-credentials', key: 'p' } },
    },
  ]);
  mock(launcher({ endpoint: 'https://mlflow', settings: { authType: 'bearer' } }));
  await expect(bindPlugins('team')).rejects.toThrow('tokenKey is required');
});

it('is empty without configuration or when disabled, and refuses input for an unconfigured plugin', async () => {
  mock();
  expect(await bindPlugins('team')).toEqual({ annotations: {}, hooks: {} });
  await expect(bindPlugins('team', { mlflow: { experiment_name: 'e' } })).rejects.toThrow(
    'not configured',
  );
  mock(launcher({ endpoint: 'http://mlflow' }));
  expect(await bindPlugins('team', { mlflow: { disabled: true } })).toEqual({
    annotations: {},
    hooks: {},
  });
  const named = await bindPlugins('team', { mlflow: { experiment_name: 'models' } });
  expect(
    JSON.parse(named.annotations['pipelines.kubeflow.org/plugins']).mlflow.experiment_name,
  ).toBe('models');
});

it('reads plugins_output from the start hook node', () => {
  const run = {
    metadata: { annotations: { 'pipelines.kubeflow.org/plugins': '{}' } },
    status: {
      nodes: {
        a: { name: 'wf', phase: 'Running' },
        b: {
          name: 'wf.hooks.kfp-plugins-start',
          phase: 'Succeeded',
          outputs: {
            parameters: [
              { name: 'root_run_id', value: 'r1' },
              { name: 'run_url', value: 'http://m/#/x' },
            ],
          },
        },
      },
    },
  };
  expect(pluginsOutput(run)).toEqual({
    mlflow: {
      entries: { root_run_id: 'r1', run_url: 'http://m/#/x' },
      state: 'PLUGIN_SUCCEEDED',
      stateMessage: '',
    },
  });
  expect(pluginsOutput({ metadata: {}, status: run.status })).toBeUndefined();
  expect(pluginsOutput({ metadata: run.metadata, status: { nodes: {} } })?.mlflow.state).toBe(
    'PLUGIN_RUNNING',
  );
});
