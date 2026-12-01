// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
/**
 * Run plugins (stock's `plugins_input`): the MLflow plugin is bound at
 * submission from the namespace's `kfp-launcher` ConfigMap, as stock's API
 * server did, and travels on the `pipelines.kubeflow.org/plugins` annotation
 * plus two Argo workflow hooks that run the shared `kfp-plugins` templates.
 * The SDK client does the same in `kfp/client/_plugins.py`.
 */
import { argoRequest, ArgoRequestError } from './Argo';

export const PLUGINS = 'pipelines.kubeflow.org/plugins';
export const LAUNCHER = 'kfp-launcher';
export const KEY = 'plugins.mlflow';
export const CREDENTIAL_SECRET = 'kfp-mlflow-credentials';
const AUTH_TYPES = ['kubernetes', 'bearer', 'basic-auth', 'none'];
export const HOOKS = {
  'kfp-plugins-start': {
    expression: 'workflow.status == "Running"',
    templateRef: { name: 'kfp-plugins', template: 'kfp-plugins-start' },
  },
  exit: { templateRef: { name: 'kfp-plugins', template: 'kfp-plugins-exit' } },
};

type Spec = Record<string, any>;
export type PluginsInput = {
  mlflow?: { experiment_name?: string; experiment_id?: string; disabled?: boolean };
};

export async function namespacePluginConfig(namespace: string): Promise<Spec | undefined> {
  let config: Spec;
  try {
    config = await (
      await argoRequest(
        `/kubernetes/api/v1/namespaces/${encodeURIComponent(namespace)}/configmaps/${LAUNCHER}`,
      )
    ).json();
  } catch (error) {
    if (!(error instanceof ArgoRequestError) || error.status !== 404) throw error;
    return undefined;
  }
  const text = config.data?.[KEY];
  if (!text) return undefined;
  const parsed = JSON.parse(text);
  if (!parsed || typeof parsed !== 'object' || typeof parsed.endpoint !== 'string')
    throw new Error(`${LAUNCHER}/${KEY} must be an object with an "endpoint".`);
  return parsed;
}

function credentialEnv(settings: Spec) {
  const reference = settings.credentialSecretRef || {};
  const needed: Array<[string, string]> =
    settings.authType === 'bearer'
      ? [['MLFLOW_TRACKING_TOKEN', 'tokenKey']]
      : settings.authType === 'basic-auth'
        ? [
            ['MLFLOW_TRACKING_USERNAME', 'usernameKey'],
            ['MLFLOW_TRACKING_PASSWORD', 'passwordKey'],
          ]
        : [];
  return needed.map(([name, key]) => {
    if (!reference[key])
      throw new Error(
        `credentialSecretRef.${key} is required for auth type "${settings.authType}".`,
      );
    return { name, valueFrom: { secretKeyRef: { name: CREDENTIAL_SECRET, key: reference[key] } } };
  });
}

/** Annotations and hooks for a submission; empty when the run uses no plugin. */
export async function bindPlugins(namespace: string, input?: PluginsInput) {
  const requested = input?.mlflow || {};
  if (requested.disabled) return { annotations: {}, hooks: {} };
  const config = await namespacePluginConfig(namespace);
  if (!config) {
    if (Object.keys(requested).length)
      throw new Error(
        `The MLflow plugin is not configured for namespace "${namespace}": add ${KEY} to its ${LAUNCHER} ConfigMap.`,
      );
    return { annotations: {}, hooks: {} };
  }
  const settings: Spec = { ...(config.settings || {}) };
  settings.authType = settings.authType || 'kubernetes';
  if (!AUTH_TYPES.includes(settings.authType))
    throw new Error(`Unsupported MLflow auth type "${settings.authType}".`);
  if (settings.workspacesEnabled === undefined)
    settings.workspacesEnabled = settings.authType === 'kubernetes';
  if (settings.workspacesEnabled) settings.workspace = namespace;
  const payload: Spec = { endpoint: config.endpoint, settings, env: credentialEnv(settings) };
  for (const key of ['timeout', 'tls']) if (config[key]) payload[key] = config[key];
  for (const key of ['experiment_name', 'experiment_id'] as const)
    if (requested[key]) payload[key] = requested[key];
  return { annotations: { [PLUGINS]: JSON.stringify({ mlflow: payload }) }, hooks: HOOKS };
}

/** Stock's `plugins_output` for the run details page, from the start hook's node. */
export function pluginsOutput(run: {
  metadata: { annotations?: Record<string, string> };
  status?: { nodes?: Record<string, any> };
}) {
  if (!run.metadata.annotations?.[PLUGINS]) return undefined;
  const hook = Object.values(run.status?.nodes || {}).find((node: any) =>
    String(node.name || '').endsWith('.hooks.kfp-plugins-start'),
  );
  const entries: Record<string, string> = {};
  for (const parameter of hook?.outputs?.parameters || [])
    if (parameter.value) entries[parameter.name] = parameter.value;
  const state =
    hook?.phase === 'Succeeded'
      ? 'PLUGIN_SUCCEEDED'
      : hook?.phase === 'Failed' || hook?.phase === 'Error'
        ? 'PLUGIN_FAILED'
        : 'PLUGIN_RUNNING';
  return { mlflow: { entries, state, stateMessage: hook?.message || '' } };
}
