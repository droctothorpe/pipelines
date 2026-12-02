// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { afterEach, expect, it, vi } from 'vitest';
import { bindPlugins, HOOKS, pluginsOutput, pluginSummary, SUBMITTERS } from './NativePlugins';

const launcher = (plugins: Record<string, unknown>) => ({
  metadata: { name: 'kfp-launcher' },
  data: Object.fromEntries(
    Object.entries(plugins).map(([name, value]) => [`plugins.${name}`, JSON.stringify(value)]),
  ),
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
const echo = {
  inputKeys: ['channel'],
  bind: (config: any, requested: any, namespace: string) => ({
    endpoint: config.endpoint,
    channel: requested.channel || namespace,
    env: [
      { name: 'ECHO_TOKEN', value: 't' },
      { name: 'SHARED', value: 'echo' },
    ],
  }),
};
const payload = (bound: { annotations: Record<string, string> }) =>
  JSON.parse(bound.annotations['pipelines.kubeflow.org/plugins']);
afterEach(() => {
  vi.unstubAllGlobals();
  for (const name of Object.keys(SUBMITTERS)) if (name !== 'mlflow') delete SUBMITTERS[name];
});

it('binds the namespace MLflow configuration into the annotation and hooks', async () => {
  mock(
    launcher({
      mlflow: {
        endpoint: 'http://mlflow.team:5000',
        timeout: '20s',
        settings: { authType: 'none', injectUserEnvVars: true },
      },
    }),
  );
  const bound = await bindPlugins('team');
  expect(bound.hooks).toEqual(HOOKS);
  expect(payload(bound)).toEqual({
    mlflow: {
      endpoint: 'http://mlflow.team:5000',
      timeout: '20s',
      settings: { authType: 'none', injectUserEnvVars: true, workspacesEnabled: false },
      env: [],
    },
  });
});

it('defaults to kubernetes auth with the namespace as workspace and reads credentials from the fixed secret', async () => {
  mock(launcher({ mlflow: { endpoint: 'https://mlflow' } }));
  let settings = payload(await bindPlugins('team')).mlflow;
  expect(settings.settings).toEqual({
    authType: 'kubernetes',
    workspacesEnabled: true,
    workspace: 'team',
  });
  mock(
    launcher({
      mlflow: {
        endpoint: 'https://mlflow',
        settings: {
          authType: 'basic-auth',
          credentialSecretRef: { usernameKey: 'u', passwordKey: 'p' },
        },
      },
    }),
  );
  settings = payload(await bindPlugins('team')).mlflow;
  expect(settings.env).toEqual([
    {
      name: 'MLFLOW_TRACKING_USERNAME',
      valueFrom: { secretKeyRef: { name: 'kfp-mlflow-credentials', key: 'u' } },
    },
    {
      name: 'MLFLOW_TRACKING_PASSWORD',
      valueFrom: { secretKeyRef: { name: 'kfp-mlflow-credentials', key: 'p' } },
    },
  ]);
  mock(launcher({ mlflow: { endpoint: 'https://mlflow', settings: { authType: 'bearer' } } }));
  await expect(bindPlugins('team')).rejects.toThrow('tokenKey is required');
});

it('is empty without configuration or when disabled, and refuses input for an unconfigured plugin', async () => {
  mock();
  expect(await bindPlugins('team')).toEqual({ annotations: {}, hooks: {} });
  await expect(bindPlugins('team', { mlflow: { experiment_name: 'e' } })).rejects.toThrow(
    'plugin "mlflow" is not configured',
  );
  mock(launcher({ mlflow: { endpoint: 'http://mlflow' } }));
  expect(await bindPlugins('team', { mlflow: { disabled: true } })).toEqual({
    annotations: {},
    hooks: {},
  });
  const named = await bindPlugins('team', { mlflow: { experiment_name: 'models' } });
  expect(payload(named).mlflow.experiment_name).toBe('models');
  await expect(bindPlugins('team', { mlflow: { bogus: 1 } })).rejects.toThrow(
    'Unsupported plugins_input.mlflow keys: ["bogus"]',
  );
});

it('binds every configured plugin with a registered submitter, in name order, disabled one by one', async () => {
  SUBMITTERS.echo = echo;
  mock(launcher({ mlflow: { endpoint: 'http://mlflow' }, echo: { endpoint: 'http://echo' } }));
  const bound = payload(await bindPlugins('team', { echo: { channel: 'ops' } }));
  expect(Object.keys(bound)).toEqual(['echo', 'mlflow']);
  expect(bound.echo).toEqual({
    endpoint: 'http://echo',
    channel: 'ops',
    env: [
      { name: 'ECHO_TOKEN', value: 't' },
      { name: 'SHARED', value: 'echo' },
    ],
  });
  expect(Object.keys(payload(await bindPlugins('team', { mlflow: { disabled: true } })))).toEqual([
    'echo',
  ]);
});

it('refuses a configured or requested plugin that has no submitter', async () => {
  mock(launcher({ mlflow: { endpoint: 'http://mlflow' }, mystery: {} }));
  await expect(bindPlugins('team')).rejects.toThrow('no handler for plugin "mystery"');
  mock(launcher({ mlflow: { endpoint: 'http://mlflow' } }));
  await expect(bindPlugins('team', { mystery: {} })).rejects.toThrow(
    'no handler for plugin "mystery"',
  );
});

it('drops a later plugin env var that an earlier plugin already set', async () => {
  SUBMITTERS.alpha = echo;
  SUBMITTERS.beta = echo;
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => undefined);
  mock(launcher({ beta: { endpoint: 'b' }, alpha: { endpoint: 'a' } }));
  const bound = payload(await bindPlugins('team'));
  expect(bound.alpha.env.map((e: any) => e.name)).toEqual(['ECHO_TOKEN', 'SHARED']);
  expect(bound.beta.env).toEqual([]);
  expect(warn).toHaveBeenCalledWith(expect.stringContaining('"SHARED" from plugin "beta"'));
  warn.mockRestore();
});

it('reads plugins_output for every bound plugin from the start hook node', () => {
  const written = {
    echo: {
      entries: { link: { value: 'http://e/1', renderType: 'URL' } },
      state: 'PLUGIN_SUCCEEDED',
      stateMessage: '',
    },
    mlflow: { entries: {}, state: 'PLUGIN_FAILED', stateMessage: 'down' },
  };
  const run = {
    metadata: { annotations: { 'pipelines.kubeflow.org/plugins': '{"mlflow":{},"echo":{}}' } },
    status: {
      nodes: {
        a: { name: 'wf', phase: 'Running' },
        b: {
          name: 'wf.hooks.kfp-plugins-start',
          phase: 'Succeeded',
          outputs: { parameters: [{ name: 'plugins-output', value: JSON.stringify(written) }] },
        },
      },
    },
  };
  expect(pluginsOutput(run)).toEqual(written);
  expect(pluginSummary(written.echo)).toBe('http://e/1');
  expect(pluginSummary(written.mlflow)).toBe('PLUGIN_FAILED');
  expect(pluginsOutput({ metadata: {}, status: run.status })).toBeUndefined();
  expect(pluginsOutput({ metadata: run.metadata, status: { nodes: {} } })).toEqual({
    echo: { entries: {}, state: 'PLUGIN_RUNNING', stateMessage: '' },
    mlflow: { entries: {}, state: 'PLUGIN_RUNNING', stateMessage: '' },
  });
  const crashed = {
    nodes: { b: { name: 'wf.hooks.kfp-plugins-start', phase: 'Error', message: 'pod deleted' } },
  };
  expect(pluginsOutput({ metadata: run.metadata, status: crashed })?.mlflow).toEqual({
    entries: {},
    state: 'PLUGIN_FAILED',
    stateMessage: 'pod deleted',
  });
});
