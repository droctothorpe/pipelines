// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  archiveRun,
  deleteNativeResource,
  getUiRun,
  listUiRunPage,
  listUiRuns,
  recentExperimentRuns,
  retryRun,
  restoreRun,
  setExperimentStorage,
  streamTaskLogs,
} from './NativeUi';
import { listResources } from './ArgoResources';
import type { ArgoWorkflow } from './Argo';
const run: ArgoWorkflow = {
  metadata: { name: 'same-name', namespace: 'team', uid: 'live-uid', resourceVersion: '12' },
  spec: {},
  status: { phase: 'Succeeded' },
};
const response = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });
afterEach(() => vi.unstubAllGlobals());

describe('native resource adapter for the stock UI', () => {
  it('deduplicates by UID and distinguishes live CRs from automatically archived SQL rows', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        response({
          items: path.includes('/configmaps')
            ? []
            : path.startsWith('/kubernetes/')
              ? [{ metadata: run.metadata }]
              : [
                  {
                    ...run,
                    metadata: { ...run.metadata, resourceVersion: undefined },
                    status: { phase: 'Failed' },
                  },
                  {
                    ...run,
                    metadata: { ...run.metadata, uid: 'older-uid', resourceVersion: undefined },
                  },
                  {
                    ...run,
                    metadata: {
                      ...run.metadata,
                      labels: { 'workflows.argoproj.io/workflow-archiving-status': 'Persisted' },
                    },
                  },
                  {
                    ...run,
                    metadata: { ...run.metadata, resourceVersion: undefined },
                    status: { phase: 'Failed' },
                  },
                ],
        }),
      ),
    );
    const runs = await listUiRuns('team');
    expect(runs.map((run) => [run.metadata.uid, run.live])).toEqual([
      ['live-uid', true],
      ['older-uid', false],
    ]);
    expect(runs[0].status?.phase).toBe('Succeeded');
    expect(runs[0].storageState).toBe('AVAILABLE');
  });
  it('keeps physically live archived-label workflows live when Argo lists only their SQL summary', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        response({
          items: path.includes('/configmaps')
            ? []
            : path.startsWith('/kubernetes/')
              ? [
                  {
                    metadata: {
                      ...run.metadata,
                      labels: { 'workflows.argoproj.io/workflow-archiving-status': 'Archived' },
                    },
                  },
                ]
              : [{ ...run, metadata: { ...run.metadata, resourceVersion: undefined } }],
        }),
      ),
    );
    const [listed] = await listUiRuns('team');
    expect(listed.live).toBe(true);
    expect(listed.archived).toBe(false);
  });
  it('retains new live identities while the Argo summary cache catches up', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        response({
          items: path.startsWith('/kubernetes/apis/') ? [{ metadata: run.metadata }] : [],
        }),
      ),
    );
    const [listed] = await listUiRuns('team');
    expect(listed.metadata.uid).toBe('live-uid');
    expect(listed.live).toBe(true);
    expect(listed.status).toBeUndefined();
  });
  it('polls projected workflow summaries rather than full Kubernetes workflow bodies', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        response({
          items: path.includes('/configmaps')
            ? []
            : [{ ...run, metadata: { ...run.metadata, resourceVersion: '12' } }],
        }),
      ),
    );
    await listUiRuns('team');
    const urls = vi
      .mocked(fetch)
      .mock.calls.map(([path]) => new URL(String(path), 'http://localhost'));
    const inventory = urls.find((url) => url.pathname === '/argo/api/v1/workflows/team');
    expect(inventory).toBeDefined();
    expect(inventory!.searchParams.get('fields')).toContain('items.status.phase');
    expect(inventory!.searchParams.get('fields')).not.toContain('items.status.nodes');
    expect(inventory!.searchParams.get('fields')).not.toContain('items.spec.templates');
    expect(inventory!.searchParams.get('listOptions.fieldSelector')).toBe(
      'ext.showRemainingItemCount=true',
    );
    const metadataRequest = vi
      .mocked(fetch)
      .mock.calls.find(([path]) => String(path).includes('/kubernetes/apis/argoproj.io/'));
    expect(new Headers(metadataRequest?.[1]?.headers).get('Accept')).toContain(
      'as=PartialObjectMetadataList',
    );
  });
  it('follows Kubernetes and Argo continuation tokens', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        const url = new URL(path, 'http://localhost');
        const key = path.startsWith('/kubernetes/') ? 'continue' : 'listOptions.continue';
        return response(
          url.searchParams.has(key)
            ? { items: [run] }
            : { items: [], metadata: { continue: 'next+/page' } },
        );
      }),
    );
    expect(await listUiRuns('team')).toHaveLength(1);
    expect(fetch).toHaveBeenCalledTimes(6);
    expect(
      vi.mocked(fetch).mock.calls.filter(([url]) => String(url).includes('next%2B%2Fpage')),
    ).toHaveLength(3);
  });
  it('follows continuation tokens for versions, schedules and experiments', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        response(
          path.includes('continue=')
            ? { items: [{ metadata: { name: 'second' } }] }
            : { items: [{ metadata: { name: 'first' } }], metadata: { continue: 'next' } },
        ),
      ),
    );
    for (const kind of ['pipeline-versions', 'cron-workflows', 'experiments'] as const)
      expect((await listResources('team', kind)).map((resource) => resource.metadata.name)).toEqual(
        ['first', 'second'],
      );
  });
  it('restores native TypeMeta omitted by Argo Server list responses', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () =>
        response({ items: [{ metadata: { name: 'template', uid: 'uid' }, spec: {} }] }),
      ),
    );
    expect(await listResources('team', 'pipeline-versions')).toEqual([
      expect.objectContaining({
        apiVersion: 'pipelines.kubeflow.org/v1alpha1',
        kind: 'PipelineVersion',
      }),
    ]);
    expect(vi.mocked(fetch).mock.calls.at(-1)?.[0]).toContain(
      '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1/namespaces/team/pipelineversions?',
    );
    expect(await listResources('team', 'cron-workflows')).toEqual([
      expect.objectContaining({ apiVersion: 'argoproj.io/v1alpha1', kind: 'CronWorkflow' }),
    ]);
  });
  it('fails visibly rather than looping or duplicating on a repeated continuation token', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () =>
        response({
          items: [{ metadata: { name: 'a', uid: 'a' } }],
          metadata: { continue: 'same' },
        }),
      ),
    );
    await expect(listUiRuns('team')).rejects.toThrow('repeated a pagination token');
  });
  it('treats a repeated continuation token with an empty page as the end of the list', async () => {
    // Argo Server's merged live/archived list ends this way once rows deduplicate.
    let calls = 0;
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        if (!path.startsWith('/argo/api/v1/workflows/team')) return response({ items: [] });
        calls += 1;
        return response(
          calls === 1
            ? {
                items: [
                  { metadata: { name: 'run', uid: 'uid-1' }, status: { phase: 'Succeeded' } },
                ],
                metadata: { continue: '252' },
              }
            : { items: [], metadata: { continue: '252' } },
        );
      }),
    );
    const runs = await listUiRuns('team');
    expect(runs.map((run) => run.metadata.name)).toEqual(['run']);
    expect(calls).toBe(2);
  });
  it('never confuses a reused workflow name with an older run identity', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        response(
          path.includes('/same-name')
            ? { ...run, metadata: { ...run.metadata, uid: 'replacement-uid' } }
            : path.includes('/workflows')
              ? { items: [{ metadata: run.metadata }] }
              : { items: [] },
        ),
      ),
    );
    await expect(getUiRun('team', 'live-uid')).rejects.toThrow('name was reused');
  });
  it('asks the API server to label a live run, naming its workflow', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => response({}, 201)),
    );
    await archiveRun(run);
    expect(fetch).toHaveBeenCalledTimes(1);
    const [url, options] = vi.mocked(fetch).mock.calls[0];
    expect(url).toBe(
      '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1/namespaces/team/runstoragestates',
    );
    expect(options?.method).toBe('POST');
    expect(JSON.parse(String(options?.body))).toEqual({
      apiVersion: 'pipelines.kubeflow.org/v1alpha1',
      kind: 'RunStorageState',
      metadata: { name: 'live-uid', namespace: 'team' },
      spec: { storageState: 'ARCHIVED', workflowName: 'same-name' },
    });
    // An aged-out run only exists in the archive: no workflow name to patch.
    await restoreRun({ ...run, archived: true });
    expect(JSON.parse(String(vi.mocked(fetch).mock.calls[1][1]?.body)).spec).toEqual({
      storageState: 'AVAILABLE',
    });
    // A run already in the requested state needs no request.
    vi.mocked(fetch).mockClear();
    await archiveRun({
      ...run,
      metadata: { ...run.metadata, labels: { 'pipelines.kubeflow.org/storage-state': 'ARCHIVED' } },
    });
    expect(fetch).not.toHaveBeenCalled();
  });
  it.each([403, 500])('reports a refused storage-state request (%s)', async (status) => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => response({}, status)),
    );
    await expect(archiveRun(run)).rejects.toThrow(`(${status})`);
    expect(fetch).toHaveBeenCalledTimes(1);
  });
  it('does not delete a running workflow through Archive', async () => {
    vi.stubGlobal('fetch', vi.fn());
    await expect(archiveRun({ ...run, status: { phase: 'Running' } })).rejects.toThrow(
      'Only completed runs',
    );
    expect(fetch).not.toHaveBeenCalled();
  });
  it('suspends schedules before hiding the experiment and touches no run', async () => {
    const experiment = {
      apiVersion: 'pipelines.kubeflow.org/v1alpha1',
      kind: 'Experiment',
      metadata: {
        name: 'experiment-map',
        uid: 'experiment-uid',
        namespace: 'team',
        resourceVersion: '3',
      },
      spec: { displayName: 'Archive cascade', storageState: 'AVAILABLE' },
    };
    const schedule = {
      metadata: { name: 'schedule', uid: 'schedule-uid', namespace: 'team', resourceVersion: '2' },
      spec: {
        suspend: false,
        workflowMetadata: { labels: { 'pipelines.kubeflow.org/experiment': 'experiment-uid' } },
      },
    };
    const writes: Array<{ path: string; body: any }> = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string, options?: RequestInit) => {
        if (options?.method === 'PUT' || options?.method === 'POST') {
          const body = JSON.parse(String(options.body));
          writes.push({ path, body });
          return response(body);
        }
        if (path.includes('/cron-workflows/'))
          return response({
            items: [
              schedule,
              {
                ...schedule,
                metadata: { ...schedule.metadata, name: 'unrelated' },
                spec: {
                  ...schedule.spec,
                  workflowMetadata: { labels: { 'pipelines.kubeflow.org/experiment': 'other' } },
                },
              },
            ],
          });
        throw new Error(`Unexpected request ${path}: runs are not read or written`);
      }),
    );
    await setExperimentStorage('team', experiment, 'ARCHIVED');
    expect(writes[0]).toMatchObject({
      path: '/argo/api/v1/cron-workflows/team/schedule',
      body: {
        cronWorkflow: {
          metadata: { uid: 'schedule-uid', resourceVersion: '2' },
          spec: { suspend: true },
        },
      },
    });
    // The runs derive their state from the experiment; one write hides them all.
    expect(writes).toHaveLength(2);
    expect(writes.at(-1)).toMatchObject({
      path: '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1/namespaces/team/experiments/experiment-map',
      body: {
        metadata: { uid: 'experiment-uid', resourceVersion: '3' },
        spec: { displayName: 'Archive cascade', storageState: 'ARCHIVED' },
      },
    });
    const count = writes.length;
    await setExperimentStorage('team', experiment, 'AVAILABLE');
    expect(writes).toHaveLength(count + 1);
    expect(writes.at(-1)?.body.spec.storageState).toBe('AVAILABLE');
    expect(
      vi
        .mocked(fetch)
        .mock.calls.some(
          ([path, options]) => String(path).includes('/terminate') || options?.method === 'DELETE',
        ),
    ).toBe(false);
  });
  it.each(['listing', 'schedule'])(
    'does not publish experiment archival after a %s failure',
    async (phase) => {
      const experiment = {
        apiVersion: 'pipelines.kubeflow.org/v1alpha1',
        kind: 'Experiment',
        metadata: {
          name: 'experiment-map',
          uid: 'experiment-uid',
          namespace: 'team',
          resourceVersion: '1',
        },
        spec: { storageState: 'AVAILABLE' },
      };
      const schedule = {
        metadata: {
          name: 'schedule',
          uid: 'schedule-uid',
          namespace: 'team',
          resourceVersion: '1',
        },
        spec: {
          workflowMetadata: { labels: { 'pipelines.kubeflow.org/experiment': 'experiment-uid' } },
        },
      };
      vi.stubGlobal(
        'fetch',
        vi.fn(async (path: string, options?: RequestInit) => {
          const method = options?.method || 'GET';
          if (
            (phase === 'listing' && method === 'GET' && path.includes('/cron-workflows/')) ||
            (phase === 'schedule' && method === 'PUT' && path.includes('/cron-workflows/'))
          )
            return response({}, 403);
          if (method !== 'GET') return response({});
          if (path.includes('/cron-workflows/')) return response({ items: [schedule] });
          return response({ items: [] });
        }),
      );
      await expect(setExperimentStorage('team', experiment, 'ARCHIVED')).rejects.toThrow('(403)');
      expect(
        vi
          .mocked(fetch)
          .mock.calls.some(
            ([path, options]) =>
              String(path).endsWith('/experiment-map') && options?.method === 'PUT',
          ),
      ).toBe(false);
      if (phase === 'listing')
        expect(
          vi
            .mocked(fetch)
            .mock.calls.every(([, options]) => !options?.method || options.method === 'GET'),
        ).toBe(true);
    },
  );
  it('requires restoring the experiment before restoring one of its runs', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () =>
        response({
          items: [
            {
              metadata: { name: 'experiment-map', uid: 'experiment-uid' },
              spec: { storageState: 'ARCHIVED' },
            },
          ],
        }),
      ),
    );
    await expect(
      restoreRun({
        ...run,
        metadata: {
          ...run.metadata,
          labels: { 'pipelines.kubeflow.org/experiment': 'experiment-uid' },
        },
      }),
    ).rejects.toThrow('experiment first');
    expect(
      vi
        .mocked(fetch)
        .mock.calls.every(([, options]) => !options?.method || options.method === 'GET'),
    ).toBe(true);
  });
  it('orphans submitted runs when deleting a recurring run config', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => response({})),
    );
    await deleteNativeResource('team', {
      apiVersion: 'argoproj.io/v1alpha1',
      kind: 'CronWorkflow',
      metadata: { name: 'daily', uid: 'schedule-uid' },
    });
    expect(JSON.parse(String(vi.mocked(fetch).mock.calls[0][1]?.body))).toMatchObject({
      propagationPolicy: 'Orphan',
      preconditions: { uid: 'schedule-uid' },
    });
  });
  it('refuses to retry a reused name', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () =>
        response({ ...run, metadata: { ...run.metadata, uid: 'replacement-uid' } }),
      ),
    );
    await expect(retryRun(run)).rejects.toThrow('name was reused');
    expect(fetch).toHaveBeenCalledTimes(1);
  });
  const collect = async (generator: AsyncGenerator<{ source: string; lines: string[] }>) => {
    const updates = [];
    for await (const update of generator) updates.push(update);
    return updates;
  };
  const podList = () =>
    response({
      items: [
        {
          metadata: {
            name: 'wrong-pod',
            annotations: { 'workflows.argoproj.io/node-id': 'wrong-node' },
          },
        },
        {
          metadata: {
            name: 'right-pod',
            annotations: { 'workflows.argoproj.io/node-id': 'right-node' },
          },
        },
      ],
    });
  it('streams a running task from its own pod and follows until the stream ends', async () => {
    // Chunks split mid-line to prove incremental decoding rather than whole-body buffering.
    const chunks = [
      '{"result":{"content":"first"}}\n{"result":{"con',
      'tent":"second"}}\n',
      '{"result":{"content":"third"}}\n',
    ];
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        for (const chunk of chunks) controller.enqueue(new TextEncoder().encode(chunk));
        controller.close();
      },
    });
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        path.startsWith('/kubernetes/') ? podList() : new Response(body),
      ),
    );
    const updates = await collect(
      streamTaskLogs(run, {
        id: 'right-node',
        displayName: 'train',
        type: 'Pod',
        phase: 'Running',
      }),
    );
    expect(updates.map((update) => update.lines)).toEqual([['first'], ['second'], ['third']]);
    expect(updates.every((update) => update.source === 'live')).toBe(true);
    const url = String(vi.mocked(fetch).mock.calls[1][0]);
    expect(url).toContain('podName=right-pod');
    expect(url).toContain('logOptions.follow=true');
    expect(url).not.toContain('tailLines');
  });
  it('reads the complete archived main-logs artifact for finished tasks, without truncation', async () => {
    const text = Array.from({ length: 1000 }, (_, index) => `line ${index}`).join('\n') + '\n';
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response(text)),
    );
    const updates = await collect(
      streamTaskLogs(run, {
        id: 'right-node',
        displayName: 'train',
        type: 'Pod',
        phase: 'Succeeded',
        outputs: { artifacts: [{ name: 'main-logs' }] },
      }),
    );
    expect(updates).toHaveLength(1);
    expect(updates[0].source).toBe('archive');
    expect(updates[0].lines).toHaveLength(1000);
    expect(updates[0].lines[999]).toBe('line 999');
    expect(String(vi.mocked(fetch).mock.calls[0][0])).toBe(
      '/argo/artifacts/team/same-name/right-node/main-logs',
    );
    expect(vi.mocked(fetch)).toHaveBeenCalledTimes(1);
  });
  it('uses the archived artifact path for runs whose workflow object is gone', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => new Response('kept\n')),
    );
    const updates = await collect(
      streamTaskLogs(
        { ...run, archived: true },
        {
          id: 'right-node',
          displayName: 'train',
          type: 'Pod',
          phase: 'Succeeded',
          outputs: { artifacts: [{ name: 'main-logs' }] },
        },
      ),
    );
    expect(updates).toEqual([{ source: 'archive', lines: ['kept'] }]);
    expect(String(vi.mocked(fetch).mock.calls[0][0])).toBe(
      '/argo/artifact-files/team/archived-workflows/live-uid/right-node/outputs/main-logs',
    );
  });
  it('falls back to the full pod log when a finished task archived nothing', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        path.startsWith('/kubernetes/')
          ? podList()
          : new Response('{"result":{"content":"only pod"}}\n'),
      ),
    );
    const updates = await collect(
      streamTaskLogs(run, { id: 'right-node', displayName: 'train', type: 'Pod', phase: 'Failed' }),
    );
    expect(updates).toEqual([{ source: 'live', lines: ['only pod'] }]);
    const url = String(vi.mocked(fetch).mock.calls[1][0]);
    expect(url).toContain('logOptions.follow=false');
    expect(url).not.toContain('tailLines');
  });
  it('explains missing pods and archives instead of returning empty logs', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async () => response({ items: [] })),
    );
    await expect(
      collect(streamTaskLogs(run, { id: 'n', displayName: 't', type: 'Pod', phase: 'Running' })),
    ).rejects.toThrow('not available yet');
    await expect(
      collect(streamTaskLogs(run, { id: 'n', displayName: 't', type: 'Pod', phase: 'Succeeded' })),
    ).rejects.toThrow('not archived');
    await expect(
      collect(
        streamTaskLogs(
          { ...run, archived: true },
          { id: 'n', displayName: 't', type: 'Pod', phase: 'Succeeded' },
        ),
      ),
    ).rejects.toThrow('No archived logs');
    expect(
      vi.mocked(fetch).mock.calls.every(([path]) => String(path).startsWith('/kubernetes/')),
    ).toBe(true);
  });
  it('surfaces Argo stream errors', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) =>
        path.startsWith('/kubernetes/')
          ? podList()
          : new Response('{"error":{"message":"pod vanished"}}\n'),
      ),
    );
    await expect(
      collect(
        streamTaskLogs(run, {
          id: 'right-node',
          displayName: 'train',
          type: 'Pod',
          phase: 'Running',
        }),
      ),
    ).rejects.toThrow('pod vanished');
  });
});

describe('server-paged run listing (U43)', () => {
  const page = (items: unknown[], remaining: number, next = '') => ({
    metadata: { remainingItemCount: remaining, ...(next ? { continue: next } : {}) },
    items,
  });
  const archivedRow = (uid: string, labels: Record<string, string> = {}) => ({
    metadata: {
      name: uid,
      namespace: 'team',
      uid,
      labels,
      creationTimestamp: '2026-01-01T00:00:00Z',
    },
    status: { phase: 'Succeeded' },
  });
  it('asks Argo Server for one page by label selector and offset, keeping live copies', async () => {
    const calls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        calls.push(path);
        if (path.includes('/experiments')) return response({ items: [] });
        if (path.startsWith('/kubernetes/apis/argoproj.io'))
          return response({ items: [{ metadata: { ...run.metadata, uid: 'both' } }] });
        return response(
          page(
            [
              { ...run, metadata: { ...run.metadata, uid: 'both' } },
              archivedRow('both'),
              archivedRow('old-1'),
            ],
            97,
            '3',
          ),
        );
      }),
    );
    const result = await listUiRunPage('team', { pageSize: 3, pageToken: '0', archived: false });
    expect(result.runs.map((run) => [run.metadata.uid, run.live, run.storageState])).toEqual([
      ['both', true, 'AVAILABLE'],
      ['old-1', false, 'AVAILABLE'],
    ]);
    expect(result.next).toBe('3');
    expect(result.total).toBe(100);
    const list = calls.find((path) => path.includes('/argo/api/v1/workflows/team'))!;
    const query = new URLSearchParams(list.split('?')[1]);
    expect(query.get('listOptions.labelSelector')).toBe(
      'pipelines.kubeflow.org/pipeline,pipelines.kubeflow.org/storage-state!=ARCHIVED',
    );
    expect(query.get('listOptions.limit')).toBe('3');
    expect(query.get('listOptions.continue')).toBe('0');
    expect(query.get('listOptions.fieldSelector')).toBe('ext.showRemainingItemCount=true');
    expect(query.get('fields')).toContain('items.status.phase');
    expect(calls.filter((path) => path.includes('/argo/api/v1/workflows/team'))).toHaveLength(1);
  });
  it('takes liveness from the Kubernetes index when Argo lists only the SQL copy of a relabelled run', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        if (path.includes('/experiments')) return response({ items: [] });
        if (path.startsWith('/kubernetes/apis/argoproj.io'))
          return response({
            items: [
              {
                metadata: {
                  ...run.metadata,
                  labels: { 'pipelines.kubeflow.org/storage-state': 'ARCHIVED' },
                },
              },
            ],
          });
        return response(
          page(
            [
              {
                ...run,
                metadata: {
                  ...run.metadata,
                  resourceVersion: undefined,
                  labels: { 'pipelines.kubeflow.org/storage-state': 'ARCHIVED' },
                },
              },
            ],
            0,
          ),
        );
      }),
    );
    const result = await listUiRunPage('team', { pageSize: 10, archived: true });
    expect(result.runs.map((run) => [run.metadata.uid, run.live, run.storageState])).toEqual([
      ['live-uid', true, 'ARCHIVED'],
    ]);
    // The live metadata, including its resource version, is what the actions get.
    expect(result.runs[0].metadata.resourceVersion).toBe('12');
  });
  it('selects an experiment by uid and name and excludes archived experiments from the active view', async () => {
    const calls: string[] = [];
    const archivedExperiment = {
      metadata: { name: 'old', uid: 'old-uid', namespace: 'team' },
      spec: { storageState: 'ARCHIVED' },
    };
    const experiment = { metadata: { name: 'exp', uid: 'exp-uid', namespace: 'team' }, spec: {} };
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        calls.push(path);
        if (path.includes('/experiments'))
          return response({ items: [archivedExperiment, experiment] });
        return response(
          page([archivedRow('r1', { 'pipelines.kubeflow.org/experiment': 'exp-uid' })], 0),
        );
      }),
    );
    const result = await listUiRunPage('team', {
      pageSize: 10,
      archived: false,
      experiment: experiment as any,
    });
    expect(result.runs).toHaveLength(1);
    expect(result.next).toBe('');
    expect(result.total).toBe(1);
    const query = new URLSearchParams(
      calls.find((path) => path.includes('/argo/api/v1/workflows/team'))!.split('?')[1],
    );
    expect(query.get('listOptions.labelSelector')).toBe(
      [
        'pipelines.kubeflow.org/pipeline',
        'pipelines.kubeflow.org/experiment in (exp-uid,exp)',
        'pipelines.kubeflow.org/storage-state!=ARCHIVED',
        'pipelines.kubeflow.org/experiment notin (old-uid,old)',
      ].join(','),
    );
    // The archived view with an archived experiment is a union: the inventory.
    calls.length = 0;
    const archived = await listUiRunPage('team', { pageSize: 10, archived: true });
    expect(archived.runs).toEqual([]);
    expect(calls.some((path) => path.includes('/kubernetes/apis/argoproj.io'))).toBe(true);
  });
  it('opens a run without walking the inventory: live by name, otherwise the archive by uid', async () => {
    const calls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        calls.push(path);
        if (path.includes('/experiments')) return response({ items: [] });
        if (path.includes('/kubernetes/apis/argoproj.io'))
          return response({ items: [{ metadata: run.metadata }] });
        if (path.includes('/archived-workflows/gone')) return response({}, 404);
        if (path.includes('/archived-workflows/old-uid'))
          return response({
            ...run,
            metadata: {
              ...run.metadata,
              uid: 'old-uid',
              resourceVersion: undefined,
              labels: { 'pipelines.kubeflow.org/storage-state': 'ARCHIVED' },
            },
            status: { phase: 'Succeeded', nodes: {} },
          });
        return response({ ...run, status: { phase: 'Running', nodes: {} } });
      }),
    );
    const live = await getUiRun('team', 'live-uid');
    expect(live.live).toBe(true);
    expect(calls.some((path) => path.includes('/argo/api/v1/workflows/team/same-name'))).toBe(true);
    expect(calls.some((path) => path.includes('/argo/api/v1/workflows/team?'))).toBe(false);
    const old = await getUiRun('team', 'old-uid');
    expect(old.live).toBe(false);
    expect(old.storageState).toBe('ARCHIVED');
    await expect(getUiRun('team', 'gone')).rejects.toThrow('Run not found in this namespace');
  });
});

describe('experiment and artifact listings stay off the inventory (U43)', () => {
  const page = (items: unknown[], remaining = 0, next = '') => ({
    metadata: { remainingItemCount: remaining, ...(next ? { continue: next } : {}) },
    items,
  });
  const row = (uid: string, experiment: string, created: string) => ({
    metadata: {
      name: uid,
      namespace: 'team',
      uid,
      labels: { 'pipelines.kubeflow.org/experiment': experiment },
      creationTimestamp: created,
    },
    status: { phase: 'Succeeded' },
  });
  const experiments = [
    { metadata: { name: 'a', uid: 'a-uid', namespace: 'team' }, spec: {} },
    { metadata: { name: 'b', uid: 'b-uid', namespace: 'team' }, spec: {} },
  ];
  it('reads each experiment’s newest runs as one Argo page, sharing the namespace lookups', async () => {
    const calls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        calls.push(path);
        if (path.includes('/experiments')) return response({ items: experiments });
        if (path.startsWith('/kubernetes/apis/argoproj.io')) return response({ items: [] });
        const selector = new URLSearchParams(path.split('?')[1]).get('listOptions.labelSelector')!;
        const experiment = /experiment in \((\w+)-uid/.exec(selector)![1];
        return response(
          page(
            [
              row(`${experiment}-old`, `${experiment}-uid`, '2026-01-01T00:00:00Z'),
              row(`${experiment}-new`, `${experiment}-uid`, '2026-02-01T00:00:00Z'),
            ],
            3,
            '2',
          ),
        );
      }),
    );
    const recent = await recentExperimentRuns('team', experiments as never, 5);
    expect([...recent.keys()]).toEqual(['a-uid', 'b-uid']);
    expect(recent.get('a-uid')!.map((run) => run.metadata.uid)).toEqual(['a-new', 'a-old']);
    expect(recent.get('b-uid')!.every((run) => !run.live && run.storageState === 'AVAILABLE')).toBe(
      true,
    );
    expect(calls.filter((path) => path.includes('/experiments'))).toHaveLength(1);
    expect(calls.filter((path) => path.startsWith('/kubernetes/apis/argoproj.io'))).toHaveLength(1);
    const lists = calls
      .filter((path) => path.includes('/argo/api/v1/workflows/team'))
      .map((path) => new URLSearchParams(path.split('?')[1]));
    expect(lists.map((query) => query.get('listOptions.labelSelector'))).toEqual([
      'pipelines.kubeflow.org/pipeline,pipelines.kubeflow.org/experiment in (a-uid,a),pipelines.kubeflow.org/storage-state!=ARCHIVED',
      'pipelines.kubeflow.org/pipeline,pipelines.kubeflow.org/experiment in (b-uid,b),pipelines.kubeflow.org/storage-state!=ARCHIVED',
    ]);
    expect(lists.map((query) => query.get('listOptions.limit'))).toEqual(['5', '5']);
  });
  it('pages runs of every storage state when the request names none', async () => {
    const calls: string[] = [];
    vi.stubGlobal(
      'fetch',
      vi.fn(async (path: string) => {
        calls.push(path);
        if (path.includes('/experiments')) return response({ items: [] });
        if (path.startsWith('/kubernetes/apis/argoproj.io')) return response({ items: [] });
        return response(page([row('r1', 'a-uid', '2026-01-01T00:00:00Z')], 60, '50'));
      }),
    );
    const result = await listUiRunPage('team', { pageSize: 50 });
    expect(result.runs.map((run) => run.metadata.uid)).toEqual(['r1']);
    expect(result.next).toBe('50');
    const query = new URLSearchParams(
      calls.find((path) => path.includes('/argo/api/v1/workflows/team'))!.split('?')[1],
    );
    expect(query.get('listOptions.labelSelector')).toBe('pipelines.kubeflow.org/pipeline');
    expect(query.get('listOptions.limit')).toBe('50');
  });
});
