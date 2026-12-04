// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
/**
 * Run plugins (stock's `plugins_input`) are bound on admission: the
 * deployment's webhook (`samples/argo-native/apiserver/plugins.py`) writes the
 * `pipelines.kubeflow.org/plugins` annotation and the hooks into every Workflow
 * created in a pipelines namespace. The UI only reads stock's `plugins_output`
 * back from the start hook's node; the runtime handlers live in
 * `kfp/dsl/argo_plugins.py`.
 */

export const PLUGINS = 'pipelines.kubeflow.org/plugins';
export const OUTPUT_PARAMETER = 'plugins-output';

export type PluginOutput = {
  entries: Record<string, { value: string; renderType?: string }>;
  state: string;
  stateMessage: string;
};

/**
 * Stock's `plugins_output` for the run details page: one entry per plugin the
 * run bound, from the start hook's output; running until the hook wrote it,
 * failed for every plugin when the hook pod died first.
 */
export function pluginsOutput(run: {
  metadata: { annotations?: Record<string, string> };
  status?: { nodes?: Record<string, any> };
}): Record<string, PluginOutput> | undefined {
  const annotation = run.metadata.annotations?.[PLUGINS];
  if (!annotation) return undefined;
  const names = Object.keys(JSON.parse(annotation) || {}).sort();
  const hook = Object.values(run.status?.nodes || {}).find((node: any) =>
    String(node.name || '').endsWith('.hooks.kfp-plugins-start'),
  );
  const written = (hook?.outputs?.parameters || []).find(
    (parameter: any) => parameter.name === OUTPUT_PARAMETER && parameter.value,
  );
  if (written) return JSON.parse(written.value);
  const state =
    hook?.phase === 'Failed' || hook?.phase === 'Error' ? 'PLUGIN_FAILED' : 'PLUGIN_RUNNING';
  return Object.fromEntries(
    names.map((name) => [name, { entries: {}, state, stateMessage: hook?.message || '' }]),
  );
}

/** What the run page shows for a plugin: its link entry, else its state. */
export function pluginSummary(output: PluginOutput) {
  const link = Object.values(output.entries).find((entry) => entry.renderType === 'URL');
  return link?.value || output.state;
}
