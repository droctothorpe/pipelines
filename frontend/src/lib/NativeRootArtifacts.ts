// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
/**
 * Root artifact inputs bound at submission (A29). Stock's run API carried
 * parameter values only, so a pipeline taking an artifact at the root could
 * never be run. Argo accepts input artifacts on a workflow, so a run argument
 * names the artifact's URI: an object in the run's artifact repository, bound
 * as a key against it, or an HTTP(S) URL. The usual `kfp-uri-` and `kfp-meta-`
 * parameters carry the URI and a metadata document with the declared type.
 * The SDK client does the same in `kfp/client/_root_artifacts.py`.
 */
import type { NativeResource } from './ArgoResources';

export const INPUT_ARTIFACT_TYPES = 'pipelines.kubeflow.org/input-artifact-types';
const SCHEMA = 'kfp-argo/v1';
const DRIVERS: Record<string, string> = { 's3:': 's3', 'gs:': 'gcs' };

type Spec = Record<string, any>;
export type RootArtifact = { name: string; type: string; optional: boolean };

/** The root artifact inputs a version declares, with whether each may stay unbound. */
export function rootArtifacts(version: Pick<NativeResource, 'metadata' | 'spec'>): RootArtifact[] {
  const types: Record<string, string> = JSON.parse(
    version.metadata.annotations?.[INPUT_ARTIFACT_TYPES] || '{}',
  );
  const entrypoint = (version.spec?.templates || []).find(
    (template: Spec) => template.name === version.spec?.entrypoint,
  );
  const optional = new Set<string>(
    (entrypoint?.inputs?.artifacts || [])
      .filter((artifact: Spec) => artifact.optional)
      .map((artifact: Spec) => artifact.name),
  );
  return Object.entries(types).map(([name, type]) => ({
    name,
    type,
    optional: optional.has(name),
  }));
}

function source(name: string, uri: string, root?: string) {
  let location: URL;
  try {
    location = new URL(uri);
  } catch {
    throw new Error(`Unsupported artifact URI for "${name}": "${uri}".`);
  }
  if (location.protocol === 'http:' || location.protocol === 'https:')
    return { http: { url: uri } };
  const driver = DRIVERS[location.protocol];
  if (!driver)
    throw new Error(
      `Unsupported artifact URI for "${name}": "${uri}". Use s3://bucket/key, gs://bucket/key or an http(s) URL.`,
    );
  if (!root)
    throw new Error(
      `Artifact "${name}" at "${uri}" cannot be bound: no artifact repository is bound for this run.`,
    );
  const bucket = `${location.protocol}//${location.host}`;
  if (bucket !== root)
    throw new Error(
      `Artifact "${name}" at "${uri}" is outside the run's artifact repository ${root}; copy it there or use an http(s) URL.`,
    );
  const key = location.pathname.replace(/^\/+/, '');
  if (!key) throw new Error(`Artifact URI "${uri}" for "${name}" names no object.`);
  return { [driver]: { key } };
}

/**
 * Split the run arguments into parameters and bound root artifacts. The
 * artifact URIs stay in the returned `uris` so the run records them with its
 * parameters, as the SDK does.
 */
export function bindRootArtifacts(
  version: Pick<NativeResource, 'metadata' | 'spec'>,
  values: Record<string, string>,
  root: string | undefined,
  namespace: string,
) {
  const parameters = { ...values };
  const artifacts: Spec[] = [];
  const extra: Array<{ name: string; value: string }> = [];
  const uris: Record<string, string> = {};
  for (const artifact of rootArtifacts(version)) {
    const uri = parameters[artifact.name];
    delete parameters[artifact.name];
    if (!uri) {
      if (artifact.optional) continue;
      throw new Error(
        `Missing required artifact "${artifact.name}": enter its URI (an object in the run's artifact repository or an http(s) URL).`,
      );
    }
    artifacts.push({ name: artifact.name, ...source(artifact.name, uri, root) });
    extra.push(
      { name: `kfp-uri-${artifact.name}`, value: uri },
      {
        name: `kfp-meta-${artifact.name}`,
        value: JSON.stringify({
          schema: SCHEMA,
          port: artifact.name,
          type: artifact.type,
          // Bound by the run, produced by no task.
          producer: { run: '', task: '', namespace },
          uri,
          metadata: {},
        }),
      },
    );
    uris[artifact.name] = uri;
  }
  return { parameters, artifacts, extra, uris };
}

/** `spec.arguments` for a submission: declared parameters plus bound artifacts. */
export function runArguments(bound: ReturnType<typeof bindRootArtifacts>) {
  return {
    parameters: [
      ...Object.entries(bound.parameters).map(([name, value]) => ({ name, value })),
      ...bound.extra,
    ],
    ...(bound.artifacts.length ? { artifacts: bound.artifacts } : {}),
  };
}
