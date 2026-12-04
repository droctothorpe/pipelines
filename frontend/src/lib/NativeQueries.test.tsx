// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { renderHook, waitFor } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { NativeUiContext } from './NativeUiContext';
import { useArtifactInventory, useExperimentRuns, useInventory } from './NativeQueries';

const response = (body: unknown) => new Response(JSON.stringify(body), { status: 200 });
// One client per test: a client made inside the wrapper would be remade on
// every render and run each query again.
const wrap = () => {
  const client = new QueryClient();
  return ({ children }: { children: React.ReactNode }) => (
    <NativeUiContext.Provider value={{ namespace: 'team', fail: vi.fn(), confirm: vi.fn() }}>
      <QueryClientProvider client={client}>{children}</QueryClientProvider>
    </NativeUiContext.Provider>
  );
};
const archivedRow = (uid: string) => ({
  metadata: {
    name: uid,
    namespace: 'team',
    uid,
    labels: { 'pipelines.kubeflow.org/storage-state': 'ARCHIVED' },
    creationTimestamp: '2026-01-01T00:00:00Z',
  },
  status: { phase: 'Succeeded', nodes: {} },
});
afterEach(() => vi.unstubAllGlobals());
// StrictMode's simulated remount aborts and repeats the first fetch, so
// requests are compared as distinct URLs.
const distinct = (calls: string[], part: string) => [
  ...new Set(calls.filter((path) => path.includes(part))),
];

describe('inventories at a tenant’s size (U43)', () => {
  it('loads every inventory but the runs', async () => {
    const calls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        calls.push(path);
        return response({ items: [] });
      }),
    );
    const { result } = renderHook(() => useInventory(), { wrapper: wrap() });
    await waitFor(() => expect(result.current.pending).toBe(false));
    expect(calls.some((path) => path.includes('/experiments'))).toBe(true);
    expect(calls.some((path) => path.includes('/argo/api/v1/workflows/'))).toBe(false);
    expect(calls.some((path) => path.includes('/apis/argoproj.io/v1alpha1/'))).toBe(false);
    expect('runs' in result.current).toBe(false);
  });
  it('collects artifacts from one page of the newest runs, archived or not', async () => {
    const calls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        calls.push(path);
        if (path.includes('/experiments')) return response({ items: [] });
        if (path.startsWith('/kubernetes/apis/argoproj.io')) return response({ items: [] });
        if (path.includes('/archived-workflows/')) return response(archivedRow('r1'));
        return response({
          metadata: { remainingItemCount: 70, continue: '50' },
          items: [archivedRow('r1')],
        });
      }),
    );
    const { result } = renderHook(() => useArtifactInventory(), { wrapper: wrap() });
    await waitFor(() => expect(result.current.data).toBeDefined());
    expect(result.current.data).toEqual({ items: [], truncated: true });
    const lists = distinct(calls, '/argo/api/v1/workflows/team?');
    expect(lists).toHaveLength(1);
    const query = new URLSearchParams(lists[0].split('?')[1]);
    expect(query.get('listOptions.limit')).toBe('50');
    expect(query.get('listOptions.labelSelector')).toBe('pipelines.kubeflow.org/pipeline');
  });
  it('reads the newest runs per experiment once the experiments are known', async () => {
    const calls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        calls.push(path);
        if (path.includes('/experiments')) return response({ items: [] });
        if (path.startsWith('/kubernetes/apis/argoproj.io')) return response({ items: [] });
        return response({ metadata: {}, items: [archivedRow('r1')] });
      }),
    );
    const experiment = { metadata: { name: 'exp', uid: 'exp-uid', namespace: 'team' }, spec: {} };
    const { result } = renderHook(() => useExperimentRuns([experiment] as never), {
      wrapper: wrap(),
    });
    await waitFor(() => expect(result.current.data).toBeDefined());
    expect(result.current.data!.get('exp-uid')!.map((run) => run.metadata.uid)).toEqual(['r1']);
    expect(distinct(calls, '/argo/api/v1/workflows/team?')).toHaveLength(1);
  });
});
