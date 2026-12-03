// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { expect, it } from 'vitest';
import { pluginsOutput, pluginSummary } from './NativePlugins';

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
