// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
/**
 * Run plugins (stock's `plugins_input`): every plugin configured for the
 * namespace in its `kfp-launcher` ConfigMap (`plugins.<name>`) that has a
 * registered submitter is bound at submission, as stock's API server walked its
 * registered handlers, and travels on the `pipelines.kubeflow.org/plugins`
 * annotation keyed by name plus two Argo workflow hooks that run the shared
 * `kfp-plugins` templates. The SDK client does the same in
 * `kfp/client/_plugins.py`; the runtime handlers live in `kfp/dsl/argo_plugins.py`.
 */
import { argoRequest, ArgoRequestError } from './Argo';

export const PLUGINS = 'pipelines.kubeflow.org/plugins';
export const LAUNCHER = 'kfp-launcher';
export const KEY_PREFIX = 'plugins.';
export const CREDENTIAL_SECRET = 'kfp-mlflow-credentials';
export const OUTPUT_PARAMETER = 'plugins-output';
const AUTH_TYPES = ['kubernetes', 'bearer', 'basic-auth', 'none'];
export const HOOKS = {
  'kfp-plugins-start': {
    expression: 'workflow.status == "Running"',
    templateRef: { name: 'kfp-plugins', template: 'kfp-plugins-start' },
  },
  exit: { templateRef: { name: 'kfp-plugins', template: 'kfp-plugins-exit' } },
};

type Spec = Record<string, any>;
export type PluginInput = { disabled?: boolean } & Record<string, unknown>;
export type PluginsInput = Record<string, PluginInput>;
export type PluginOutput = {
  entries: Record<string, { value: string; renderType?: string }>;
  state: string;
  stateMessage: string;
};

/** The submission half of a plugin: validates its input and binds its block. */
export interface Submitter {
  inputKeys: string[];
  bind(config: Spec, requested: PluginInput, namespace: string): Spec;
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

const mlflow: Submitter = {
  inputKeys: ['experiment_name', 'experiment_id'],
  bind(config, requested, namespace) {
    if (typeof config.endpoint !== 'string')
      throw new Error(`${LAUNCHER}/${KEY_PREFIX}mlflow must have an "endpoint".`);
    const settings: Spec = { ...(config.settings || {}) };
    settings.authType = settings.authType || 'kubernetes';
    if (!AUTH_TYPES.includes(settings.authType))
      throw new Error(`Unsupported MLflow auth type "${settings.authType}".`);
    if (settings.workspacesEnabled === undefined)
      settings.workspacesEnabled = settings.authType === 'kubernetes';
    if (settings.workspacesEnabled) settings.workspace = namespace;
    const payload: Spec = { endpoint: config.endpoint, settings, env: credentialEnv(settings) };
    for (const key of ['timeout', 'tls']) if (config[key]) payload[key] = config[key];
    for (const key of this.inputKeys) {
      if (key in requested && typeof requested[key] !== 'string')
        throw new Error(`plugins_input.mlflow.${key} must be a string.`);
      if (requested[key]) payload[key] = requested[key];
    }
    return payload;
  },
};

/** The registry: one submitter per runtime handler, by plugin name. */
export const SUBMITTERS: Record<string, Submitter> = { mlflow };

function noHandler(where: string, name: string) {
  return new Error(
    `${where} names a plugin with no handler in this UI (no handler for plugin "${name}"); registered: ${JSON.stringify(
      Object.keys(SUBMITTERS).sort(),
    )}.`,
  );
}

/** The `plugins.<name>` blocks of the namespace's launcher ConfigMap, by name. */
export async function namespacePluginConfigs(namespace: string): Promise<Record<string, Spec>> {
  let config: Spec;
  try {
    config = await (
      await argoRequest(
        `/kubernetes/api/v1/namespaces/${encodeURIComponent(namespace)}/configmaps/${LAUNCHER}`,
      )
    ).json();
  } catch (error) {
    if (!(error instanceof ArgoRequestError) || error.status !== 404) throw error;
    return {};
  }
  const configs: Record<string, Spec> = {};
  for (const key of Object.keys(config.data || {}).sort()) {
    const text = config.data[key];
    if (!key.startsWith(KEY_PREFIX) || !text) continue;
    const name = key.slice(KEY_PREFIX.length);
    if (!SUBMITTERS[name]) throw noHandler(`${LAUNCHER}/${key}`, name);
    const parsed = JSON.parse(text);
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed))
      throw new Error(`${LAUNCHER}/${key} must be a JSON object.`);
    configs[name] = parsed;
  }
  return configs;
}

function requestedInputs(input?: PluginsInput) {
  const requested: PluginsInput = {};
  for (const [name, value] of Object.entries(input || {})) {
    if (!SUBMITTERS[name]) throw noHandler('plugins_input', name);
    if (!value || typeof value !== 'object' || Array.isArray(value))
      throw new Error(`plugins_input.${name} must be an object.`);
    const unknown = Object.keys(value).filter(
      (key) => key !== 'disabled' && !SUBMITTERS[name].inputKeys.includes(key),
    );
    if (unknown.length)
      throw new Error(`Unsupported plugins_input.${name} keys: ${JSON.stringify(unknown.sort())}`);
    requested[name] = value;
  }
  return requested;
}

/** Annotations and hooks for a submission; empty when the run uses no plugin. */
export async function bindPlugins(namespace: string, input?: PluginsInput) {
  const requested = requestedInputs(input);
  const configs = await namespacePluginConfigs(namespace);
  for (const name of Object.keys(requested))
    if (!configs[name] && !requested[name].disabled)
      throw new Error(
        `plugin "${name}" is not configured for namespace "${namespace}": add ${KEY_PREFIX}${name} to its ${LAUNCHER} ConfigMap.`,
      );
  const payload: Record<string, Spec> = {};
  const seen: Record<string, string> = {};
  for (const [name, config] of Object.entries(configs)) {
    if (requested[name]?.disabled) continue;
    const bound = SUBMITTERS[name].bind(config, requested[name] || {}, namespace);
    const env: Spec[] = [];
    for (const entry of bound.env || []) {
      // Stock's dispatcher dropped a later handler's duplicate env var.
      if (seen[entry.name]) {
        console.warn(
          `Env var "${entry.name}" from plugin "${name}" is already set by plugin "${seen[entry.name]}"; dropping the duplicate.`,
        );
        continue;
      }
      seen[entry.name] = name;
      env.push(entry);
    }
    if ('env' in bound || env.length) bound.env = env;
    payload[name] = bound;
  }
  if (!Object.keys(payload).length) return { annotations: {}, hooks: {} };
  return { annotations: { [PLUGINS]: JSON.stringify(payload) }, hooks: HOOKS };
}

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
