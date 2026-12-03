// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { afterEach, describe, expect, it, vi } from 'vitest';
import { archiveRun, listUiRuns } from './NativeUi';
import type { ArgoWorkflow } from './Argo';

const run: ArgoWorkflow = {
  metadata: {
    name: 'sdk-run',
    namespace: 'team',
    uid: 'run-uid',
    resourceVersion: '1',
    labels: { 'pipelines.kubeflow.org/storage-state': 'AVAILABLE' },
  },
  spec: {},
  status: { phase: 'Succeeded' },
};
afterEach(() => vi.unstubAllGlobals());
describe('SDK/UI shared resource semantics', () => {
  it('uses the SDK storage-state label rather than treating SQL persistence as user archival', async () => {
    const archived = {
      ...run,
      metadata: {
        ...run.metadata,
        labels: { 'pipelines.kubeflow.org/storage-state': 'ARCHIVED' },
      },
    };
    vi.stubGlobal(
      'fetch',
      vi.fn(
        async (path: string) =>
          new Response(
            JSON.stringify(path.includes('/experiments') ? { items: [] } : { items: [archived] }),
          ),
      ),
    );
    const runs = await listUiRuns('team');
    expect(runs[0]).toMatchObject({ live: true, storageState: 'ARCHIVED' });
  });
  it('keeps an SDK run active after Argo deletes its live CR', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(
        async (path: string) =>
          new Response(
            JSON.stringify({
              items: path.includes('/api/v1/workflows/')
                ? [{ ...run, metadata: { ...run.metadata, resourceVersion: undefined } }]
                : [],
            }),
          ),
      ),
    );
    expect((await listUiRuns('team'))[0]).toMatchObject({ live: false, storageState: 'AVAILABLE' });
  });
  it('archives through the API server, which labels the run where it lives, never by deleting the workflow', async () => {
    const requests: Array<{ path: string; init?: RequestInit }> = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string, init?: RequestInit) => {
        requests.push({ path, init });
        return new Response('{}', { status: init?.method === 'POST' ? 201 : 404 });
      }),
    );
    await archiveRun(run);
    expect(requests.some((request) => request.init?.method === 'DELETE')).toBe(false);
    expect(requests).toHaveLength(1);
    const [request] = requests;
    expect(request.init?.method).toBe('POST');
    expect(request.path).toBe(
      '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1/namespaces/team/runstoragestates',
    );
    expect(JSON.parse(String(request.init?.body))).toEqual({
      apiVersion: 'pipelines.kubeflow.org/v1alpha1',
      kind: 'RunStorageState',
      metadata: { name: 'run-uid', namespace: 'team' },
      spec: { storageState: 'ARCHIVED', workflowName: 'sdk-run' },
    });
  });
});
