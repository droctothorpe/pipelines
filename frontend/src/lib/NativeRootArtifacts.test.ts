// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { expect, it } from 'vitest';
import { bindRootArtifacts, rootArtifacts, runArguments } from './NativeRootArtifacts';

const version = {
  metadata: {
    name: 'v',
    namespace: 'team',
    annotations: {
      'pipelines.kubeflow.org/input-artifact-types': JSON.stringify({
        model: 'system.Model@0.0.1',
        extra: 'system.Artifact@0.0.1',
      }),
    },
  },
  spec: {
    entrypoint: 'root',
    templates: [
      {
        name: 'root',
        inputs: {
          artifacts: [
            { name: 'model' },
            { name: 'model-metadata', optional: true },
            { name: 'extra', optional: true },
            { name: 'extra-metadata', optional: true },
          ],
        },
      },
    ],
  },
};

it('lists the declared root artifacts with their optionality', () => {
  expect(rootArtifacts(version)).toEqual([
    { name: 'model', type: 'system.Model@0.0.1', optional: false },
    { name: 'extra', type: 'system.Artifact@0.0.1', optional: true },
  ]);
  expect(rootArtifacts({ metadata: { name: 'x', namespace: 'team' }, spec: {} })).toEqual([]);
});

it('binds repository URIs as keys and URLs as http sources, keeping parameters apart', () => {
  const bound = bindRootArtifacts(
    version,
    { epochs: '3', model: 's3://bucket/models/v1.bin', extra: 'https://example.org/x.csv' },
    's3://bucket',
    'team',
  );
  expect(bound.parameters).toEqual({ epochs: '3' });
  expect(bound.uris).toEqual({
    model: 's3://bucket/models/v1.bin',
    extra: 'https://example.org/x.csv',
  });
  expect(bound.artifacts).toEqual([
    { name: 'model', s3: { key: 'models/v1.bin' } },
    { name: 'extra', http: { url: 'https://example.org/x.csv' } },
  ]);
  const extra = Object.fromEntries(bound.extra.map((p) => [p.name, p.value]));
  expect(extra['kfp-uri-model']).toBe('s3://bucket/models/v1.bin');
  expect(JSON.parse(extra['kfp-meta-model'])).toEqual({
    schema: 'kfp-argo/v1',
    port: 'model',
    type: 'system.Model@0.0.1',
    producer: { run: '', task: '', namespace: 'team' },
    uri: 's3://bucket/models/v1.bin',
    metadata: {},
  });
  expect(runArguments(bound)).toEqual({
    parameters: [{ name: 'epochs', value: '3' }, ...bound.extra],
    artifacts: bound.artifacts,
  });
});

it('tolerates an omitted optional artifact and binds gcs keys', () => {
  const bound = bindRootArtifacts(version, { model: 'gs://exports/m' }, 'gs://exports', 'team');
  expect(bound.artifacts).toEqual([{ name: 'model', gcs: { key: 'm' } }]);
  expect(bound.extra.map((p) => p.name)).toEqual(['kfp-uri-model', 'kfp-meta-model']);
  expect(
    runArguments(
      bindRootArtifacts(version, { model: 'gs://exports/m', extra: '' }, 'gs://exports', 'team'),
    ).artifacts,
  ).toHaveLength(1);
});

it.each([
  [{}, 's3://bucket', 'Missing required artifact "model"'],
  [
    { model: 's3://elsewhere/m' },
    's3://bucket',
    "outside the run's artifact repository s3://bucket",
  ],
  [{ model: 's3://bucket/m' }, undefined, 'no artifact repository is bound'],
  [{ model: 'ftp://host/m' }, 's3://bucket', 'Unsupported artifact URI'],
  [{ model: 'not a uri' }, 's3://bucket', 'Unsupported artifact URI'],
  [{ model: 's3://bucket' }, 's3://bucket', 'names no object'],
])('refuses %j with root %s', (values, root, message) => {
  expect(() => bindRootArtifacts(version, values as Record<string, string>, root, 'team')).toThrow(
    message,
  );
});
