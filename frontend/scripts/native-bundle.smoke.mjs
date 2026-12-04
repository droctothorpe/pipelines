// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import assert from 'node:assert/strict';
import { mkdir, readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { chromium } from 'playwright';

const views = [
  [
    'pipelines',
    'Pipelines',
    ['Pipeline name', 'Description', 'Uploaded on'],
    'No pipelines found. Click "Upload pipeline" to start.',
  ],
  [
    'runs',
    'Runs',
    [
      'Run name',
      'Status',
      'Duration',
      'Experiment',
      'Pipeline Version',
      'Recurring Run',
      'Start time',
    ],
    'No available runs found.',
  ],
  [
    'experiments',
    'Experiments',
    ['Experiment name', 'Description', 'Last 5 runs'],
    'No experiments found. Click "Create experiment" to start.',
  ],
  [
    'recurringRuns',
    'Recurring Runs',
    [
      'Recurring Run Name',
      'Status',
      'Trigger',
      'Start Time',
      'End Time',
      'Schedule Status',
      'Experiment',
      'Created at',
    ],
    'No available recurring runs found.',
  ],
  [
    'artifacts',
    'Artifacts',
    ['Name', 'ID', 'Type', 'URI', 'Namespace', 'Created at'],
    'No artifacts found.',
  ],
];
const token = 'namespace-test-token';

/** Kubernetes label-selector semantics for `=`, `!=`, `in` and `notin`, as Argo applies them. */
function labelSelected(labels, selector) {
  for (const requirement of selector
    .split(/,(?![^()]*\))/)
    .map((part) => part.trim())
    .filter(Boolean)) {
    let match;
    if ((match = requirement.match(/^(\S+) notin \((.*)\)$/))) {
      if (match[2].split(',').includes(labels[match[1]])) return false;
    } else if ((match = requirement.match(/^(\S+) in \((.*)\)$/))) {
      if (!match[2].split(',').includes(labels[match[1]])) return false;
    } else if ((match = requirement.match(/^(\S+)!=(.*)$/))) {
      if (labels[match[1]] === match[2]) return false;
    } else if ((match = requirement.match(/^(\S+)=(.*)$/))) {
      if (labels[match[1]] !== match[2]) return false;
    }
    // A bare key (`pipelines.kubeflow.org/pipeline`) asks for existence; every fixture run is a pipeline run.
  }
  return true;
}

async function mount(browser, entry, inventory = {}, authMode = 'token') {
  const page = await browser.newPage({ viewport: { width: 1280, height: 720 } });
  const errors = [],
    requests = [],
    urls = [],
    prefixed = [];
  page.on('pageerror', (error) => errors.push(error.message));
  await page.route('**/*', async (route) => {
    const request = route.request(),
      url = new URL(request.url());
    assert.equal(url.origin, 'http://localhost');
    // The proxy serves the same tree under the dashboard's /pipeline/ prefix.
    if (url.pathname.startsWith('/pipeline/')) {
      prefixed.push(url.pathname);
      url.pathname = url.pathname.slice('/pipeline'.length);
    }
    if (url.pathname.endsWith('.html') || url.pathname.startsWith('/static/')) {
      const file = url.pathname.slice(1);
      const type = file.endsWith('.js')
        ? 'text/javascript'
        : file.endsWith('.css')
          ? 'text/css'
          : file.endsWith('.png')
            ? 'image/png'
            : 'text/html';
      return route.fulfill({
        body: await readFile(new URL(`../build/${file}`, import.meta.url)),
        contentType: type,
      });
    }
    if (url.pathname === '/config.json') {
      // Token-mode deployments may predate the config endpoint; single-user
      // proxies publish their mode so the UI skips the login dialog.
      return authMode === 'token'
        ? route.fulfill({ status: 404 })
        : route.fulfill({
            contentType: 'application/json',
            body: JSON.stringify({
              authMode,
              namespace: authMode === 'single-user' ? 'team' : '',
            }),
          });
    }
    requests.push(url.pathname);
    urls.push(url.pathname + url.search);
    assert.ok(
      /^\/(argo|kubernetes)\//.test(url.pathname),
      `Retired backend request: ${url.pathname}`,
    );
    assert.equal(
      request.headers().authorization,
      authMode === 'token' ? `Bearer ${token}` : undefined,
    );
    const handled = await inventory.handleRequest?.(request, url);
    if (handled) return route.fulfill(handled);
    let body = { items: [] };
    if (url.pathname === '/kubernetes/apis/argoproj.io/v1alpha1/namespaces/team/workflows') {
      assert.ok(request.headers().accept.includes('as=PartialObjectMetadataList'));
      body = {
        items: (inventory.runs || []).map((run) => ({
          metadata: { resourceVersion: '1', ...run.metadata },
        })),
      };
    } else if (url.pathname === '/argo/api/v1/workflows/team') {
      assert.equal(
        url.searchParams.get('listOptions.fieldSelector'),
        'ext.showRemainingItemCount=true',
      );
      assert.ok(url.searchParams.get('fields').includes('items.status.phase'));
      assert.ok(!url.searchParams.get('fields').includes('items.status.nodes'));
      // Argo selects by label and pages by offset; the UI's run pages rely on both.
      const selected = (inventory.runs || []).filter((run) =>
        labelSelected(
          run.metadata.labels || {},
          url.searchParams.get('listOptions.labelSelector') || '',
        ),
      );
      const offset = Number(url.searchParams.get('listOptions.continue') || 0);
      const limit = Number(url.searchParams.get('listOptions.limit') || 0) || selected.length;
      const pageItems = selected.slice(offset, offset + limit);
      body = {
        metadata: {
          remainingItemCount: Math.max(selected.length - offset - pageItems.length, 0),
          ...(offset + pageItems.length < selected.length
            ? { continue: String(offset + pageItems.length) }
            : {}),
        },
        items: pageItems.map((run) => ({
          metadata: { resourceVersion: '1', ...run.metadata },
          spec: { shutdown: run.spec?.shutdown },
          status: {
            phase: run.status?.phase,
            startedAt: run.status?.startedAt,
            finishedAt: run.status?.finishedAt,
            message: run.status?.message,
          },
        })),
      };
    } else if (url.pathname.endsWith('/namespaces/team/pipelineversions'))
      body = { items: inventory.versions || [] };
    else if (url.pathname.endsWith('/log'))
      return route.fulfill({
        contentType: 'application/json',
        body: '{"result":{"content":"epoch 1"}}\n{"result":{"content":"epoch 2"}}\n',
      });
    else if (url.pathname.includes('/workflows/team/'))
      body =
        inventory.runs?.find(
          (run) => run.metadata.name === decodeURIComponent(url.pathname.split('/').pop()),
        ) || {};
    else if (url.pathname.endsWith('/kfp-metadata')) body = inventory.metadata || {};
    else if (url.pathname.endsWith('/main-logs'))
      return route.fulfill({ contentType: 'text/plain', body: 'training complete\n' });
    else if (url.pathname.endsWith('/pods'))
      body = {
        items: [
          {
            metadata: {
              name: 'train-pod',
              annotations: { 'workflows.argoproj.io/node-id': 'train' },
            },
          },
        ],
      };
    else if (url.pathname.endsWith('/dataset'))
      return route.fulfill({ contentType: 'text/plain', body: 'x,y\n1,2\n' });
    return route.fulfill({ contentType: 'application/json', body: JSON.stringify(body) });
  });
  // Single-user proxies publish their namespace, so the URL needs none. A
  // multi-user proxy is reached through the dashboard prefix.
  const prefix = authMode === 'multi-user' ? 'pipeline/' : '';
  await page.goto(
    `http://localhost/${prefix}${entry}${authMode === 'single-user' ? '' : '?namespace=team'}`,
  );
  if (authMode === 'token') {
    await page.getByLabel('Kubernetes bearer token').fill(token);
    await page.getByRole('button', { name: 'Connect', exact: true }).click();
    await page.getByRole('dialog').waitFor({ state: 'hidden' });
  }
  return { page, errors, requests, urls, prefixed };
}

test('multi-user proxies under /pipeline/ resolve every request there and send no browser credentials', async () => {
  const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL || undefined });
  try {
    const { page, errors, requests, prefixed } = await mount(
      browser,
      'argo.html',
      {},
      'multi-user',
    );
    await page.getByText('No pipelines found.', { exact: false }).waitFor();
    assert.equal(await page.getByRole('dialog').count(), 0);
    assert.ok(requests.some((path) => path.startsWith('/kubernetes/')));
    assert.ok(prefixed.includes('/pipeline/config.json'));
    assert.ok(prefixed.some((path) => path.startsWith('/pipeline/static/')));
    assert.ok(prefixed.some((path) => path.startsWith('/pipeline/kubernetes/')));
    assert.ok(prefixed.some((path) => path.startsWith('/pipeline/argo/')));
    assert.ok(prefixed.every((path) => !path.startsWith('/pipeline/pipeline/')));
    await page.goto('http://localhost/pipeline/argo.html#/runs');
    await page.getByLabel('Namespace').waitFor();
    assert.equal(
      await page.getByRole('button', { name: 'Connect', exact: true }).isEnabled(),
      false,
    );
    await page.getByLabel('Namespace').fill('team');
    await page.getByRole('button', { name: 'Connect', exact: true }).click();
    await page.getByText('No available runs found.', { exact: true }).waitFor();
    assert.deepEqual(errors, []);
    await page.close();
  } finally {
    await browser.close();
  }
});

test('single-user proxies skip the token dialog, default the namespace and send no browser credentials', async () => {
  const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL || undefined });
  try {
    const { page, errors, requests } = await mount(browser, 'argo.html', {}, 'single-user');
    await page.getByText('No pipelines found.', { exact: false }).waitFor();
    assert.equal(await page.getByRole('dialog').count(), 0);
    assert.equal(await page.getByLabel('Kubernetes bearer token').count(), 0);
    assert.ok(requests.some((path) => path.startsWith('/kubernetes/')));
    await page.reload();
    await page.getByText('No pipelines found.', { exact: false }).waitFor();
    assert.equal(await page.getByRole('dialog').count(), 0);
    assert.deepEqual(errors, []);
    await page.close();
  } finally {
    await browser.close();
  }
});

test(
  'production entrypoints retain stock navigation, list columns and forms at desktop and mobile sizes',
  { timeout: 90000 },
  async () => {
    const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL || undefined });
    try {
      for (const entry of ['index.html', 'argo.html']) {
        const { page, errors, requests } = await mount(browser, entry);
        for (const [id, title, columns, empty] of views) {
          await page.locator(`#${id}Btn`).click();
          await page.getByText(empty, { exact: true }).waitFor();
          assert.equal(await page.getByTestId('page-title').innerText(), title);
          for (const column of columns) await page.getByText(column, { exact: true }).waitFor();
          assert.equal(
            await page.locator('#sideNav').evaluate((el) => el.getBoundingClientRect().width),
            220,
          );
          assert.ok(!(await page.locator('body').innerText()).includes('Argo prototype'));
        }
        await page.locator('#pipelinesBtn').click();
        await page.getByRole('button', { name: 'Upload pipeline', exact: true }).click();
        await page.getByLabel('Pipeline Name', { exact: false }).waitFor();
        assert.equal(await page.getByTestId('page-title').innerText(), 'New Pipeline');
        await page.getByRole('button', { name: 'Cancel', exact: true }).click();
        await page.locator('#experimentsBtn').click();
        await page.getByRole('button', { name: 'Create experiment', exact: true }).click();
        await page.getByLabel('Experiment name', { exact: false }).waitFor();
        assert.equal(await page.getByTestId('page-title').innerText(), 'New experiment');
        await page.getByRole('button', { name: 'Cancel', exact: true }).click();
        await page.locator('#runsBtn').click();
        await page.getByRole('button', { name: 'Create run', exact: true }).click();
        await page.getByLabel('Run name', { exact: false }).waitFor();
        assert.equal(await page.getByTestId('page-title').innerText(), 'Start a new run');
        await page.setViewportSize({ width: 390, height: 844 });
        await page.waitForFunction(
          () => document.querySelector('#sideNav').getBoundingClientRect().width === 72,
        );
        await page.locator('#runsBtn').click();
        await page.getByText('No available runs found.', { exact: true }).waitFor();
        assert.ok(
          requests.some((path) =>
            path.startsWith(
              '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1/namespaces/team/experiments',
            ),
          ),
        );
        const stored = await page.evaluate(() => JSON.stringify([localStorage, sessionStorage]));
        assert.ok(!stored.includes(token), 'A bearer token was persisted');
        assert.ok(!page.url().includes(token));
        await page.reload();
        await page.getByLabel('Kubernetes bearer token').waitFor();
        assert.equal(await page.getByLabel('Kubernetes bearer token').inputValue(), '');
        assert.deepEqual(errors, []);
        await page.close();
      }
    } finally {
      await browser.close();
    }
  },
);

test(
  'production run graph has stock tabs, typed artifacts, downloads, task logs and timeline',
  { timeout: 60000 },
  async () => {
    const run = {
      metadata: {
        name: 'run-one',
        namespace: 'team',
        uid: 'uid-one',
        creationTimestamp: '2026-01-01T00:00:00Z',
      },
      spec: { arguments: { parameters: [{ name: 'factor', value: '1' }] } },
      status: {
        phase: 'Succeeded',
        startedAt: '2026-01-01T00:00:00Z',
        finishedAt: '2026-01-01T00:01:00Z',
        nodes: {
          root: { id: 'run-one', displayName: 'run-one', type: 'DAG', children: ['prepare'] },
          prepare: {
            id: 'prepare',
            displayName: 'prepare',
            type: 'Pod',
            boundaryID: 'run-one',
            phase: 'Succeeded',
            startedAt: '2026-01-01T00:00:00Z',
            finishedAt: '2026-01-01T00:01:00Z',
            children: ['train'],
            outputs: {
              artifacts: [{ name: 'dataset' }, { name: 'kfp-metadata' }, { name: 'main-logs' }],
            },
          },
          train: {
            id: 'train',
            displayName: 'train',
            type: 'Pod',
            boundaryID: 'run-one',
            phase: 'Running',
            startedAt: '2026-01-01T00:01:00Z',
          },
        },
      },
    };
    const producer = { run: 'uid-one', task: 'prepare', namespace: 'team' };
    const metadata = {
      schema: 'kfp-argo/v1',
      producer,
      inputs: [],
      metrics: { score: 0.75 },
      artifacts: [
        {
          port: 'dataset',
          type: 'system.Dataset@0.0.1',
          uri: 's3://data/dataset',
          producer,
          metadata: { nested: { rows: 4 } },
        },
      ],
    };
    const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL || undefined });
    try {
      const { page, errors, requests, urls } = await mount(browser, 'argo.html', {
        runs: [run],
        metadata,
      });
      await page.locator('#runsBtn').click();
      await page.getByRole('link', { name: 'run-one', exact: true }).click();
      for (const tab of ['Graph', 'Timeline', 'Detail', 'Pipeline Spec'])
        await page.getByRole('button', { name: tab, exact: true }).waitFor();
      await page.getByRole('button', { name: 'prepare', exact: true }).click();
      assert.equal(await page.getByRole('button', { name: 'System Logs', exact: true }).count(), 0);
      await page.getByRole('link', { name: 'system.Dataset@0.0.1', exact: true }).waitFor();
      assert.ok(!(await page.locator('body').innerText()).includes('[object Object]'));
      const downloading = page.waitForEvent('download');
      await page.getByRole('button', { name: 'Download', exact: true }).click();
      assert.equal(await readFile(await (await downloading).path(), 'utf8'), 'x,y\n1,2\n');
      await page.getByRole('button', { name: 'Logs', exact: true }).click();
      await page.getByText('training complete', { exact: true }).waitFor();
      assert.equal(await page.getByTestId('log-status').innerText(), 'Archived logs');
      // A running task streams from its pod with follow enabled and no tail limit.
      await page.getByRole('button', { name: 'train', exact: true }).click();
      await page.getByRole('button', { name: 'Logs', exact: true }).click();
      await page.getByText('epoch 2', { exact: true }).waitFor();
      assert.equal(await page.getByTestId('log-status').innerText(), 'Live log stream ended');
      const live = urls.find((path) => path.includes('/log?'));
      assert.ok(
        live.includes('podName=train-pod') && live.includes('logOptions.follow=true'),
        live,
      );
      assert.ok(!live.includes('tailLines'), live);
      await page.getByRole('button', { name: 'prepare', exact: true }).click();
      await page.getByRole('button', { name: 'dataset', exact: true }).click();
      await page.getByRole('button', { name: 'Visualization', exact: true }).waitFor();
      await page.getByText('nested', { exact: true }).waitFor();
      await page.getByRole('button', { name: 'Timeline', exact: true }).click();
      await page.getByText('prepare', { exact: true }).first().waitFor();
      await page.getByRole('button', { name: 'Detail', exact: true }).click();
      await page.getByText('uid-one', { exact: true }).waitFor();
      assert.ok(!requests.some((path) => path.endsWith('worker-json.js')));
      assert.deepEqual(errors, []);
      await page.close();
    } finally {
      await browser.close();
    }
  },
);

test(
  'production experiment archival refreshes children without stopping runs',
  { timeout: 60000 },
  async () => {
    const experimentLabel = 'pipelines.kubeflow.org/experiment';
    // Experiments live in the aggregated API; archival derives to their runs.
    const experiments = new Map([
      [
        'experiment-map',
        {
          apiVersion: 'pipelines.kubeflow.org/v1alpha1',
          kind: 'Experiment',
          metadata: {
            name: 'experiment-map',
            uid: 'experiment-id',
            namespace: 'team',
            resourceVersion: '1',
          },
          spec: {
            displayName: 'Archive verification',
            description: 'Owned test fixture; no real cluster requests.',
            storageState: 'AVAILABLE',
          },
        },
      ],
    ]);
    let schedule = {
      apiVersion: 'argoproj.io/v1alpha1',
      kind: 'CronWorkflow',
      metadata: {
        name: 'training-daily',
        uid: 'schedule-id',
        namespace: 'team',
        resourceVersion: '1',
      },
      spec: {
        suspend: false,
        workflowMetadata: { labels: { [experimentLabel]: 'experiment-id' } },
      },
    };
    const run = {
      metadata: {
        name: 'training-run',
        uid: 'run-id',
        namespace: 'team',
        creationTimestamp: '2026-11-20T11:59:00Z',
        labels: { [experimentLabel]: 'experiment-id' },
      },
      spec: {},
      status: { phase: 'Running' },
    };
    const writes = [];
    const json = (body, status = 200) => ({
      status,
      contentType: 'application/json',
      body: JSON.stringify(body),
    });
    const browser = await chromium.launch({ channel: process.env.PLAYWRIGHT_CHANNEL || undefined });
    try {
      const { page, errors } = await mount(browser, 'argo.html', {
        runs: [run],
        handleRequest: async (request, url) => {
          const method = request.method(),
            path = url.pathname;
          if (method !== 'GET') writes.push({ method, path });
          if (path === '/argo/api/v1/cron-workflows/team') return json({ items: [schedule] });
          if (path === '/argo/api/v1/cron-workflows/team/training-daily' && method === 'PUT') {
            const body = request.postDataJSON().cronWorkflow;
            assert.equal(body.metadata.uid, schedule.metadata.uid);
            assert.equal(body.metadata.resourceVersion, schedule.metadata.resourceVersion);
            schedule = {
              ...body,
              metadata: {
                ...body.metadata,
                resourceVersion: String(Number(body.metadata.resourceVersion) + 1),
              },
            };
            return json(schedule);
          }
          const root =
            '/kubernetes/apis/pipelines.kubeflow.org/v1alpha1/namespaces/team/experiments';
          if (path === root) return json({ items: [...experiments.values()] });
          if (path.startsWith(root + '/')) {
            const name = decodeURIComponent(path.slice(root.length + 1));
            const stored = experiments.get(name);
            if (!stored) return json({}, 404);
            if (method === 'PUT') {
              const body = request.postDataJSON();
              assert.equal(body.metadata.uid, stored.metadata.uid);
              assert.equal(body.metadata.resourceVersion, stored.metadata.resourceVersion);
              body.metadata.resourceVersion = String(Number(body.metadata.resourceVersion) + 1);
              experiments.set(name, body);
              return json(body);
            }
            return json(stored);
          }
          return undefined;
        },
      });
      await page.clock.setFixedTime(new Date('2026-11-20T12:00:00Z'));
      await page.setViewportSize({ width: 1280, height: 900 });
      await page.locator('#experimentsBtn').click();
      await page.getByRole('link', { name: 'Archive verification', exact: true }).click();
      await page.getByText('1 active', { exact: true }).waitFor();
      await page.getByRole('link', { name: 'training-run', exact: true }).waitFor();
      const evidence = process.env.KFP_UI_EVIDENCE_DIR;
      if (evidence) {
        await mkdir(evidence, { recursive: true });
        await page.screenshot({
          path: join(evidence, 'experiment-before-archive.png'),
          animations: 'disabled',
        });
      }
      await page.locator('#archiveBtn').click();
      await page
        .getByText('Archive this experiment and its runs, and disable recurring runs.', {
          exact: false,
        })
        .waitFor();
      if (evidence)
        await page.screenshot({
          path: join(evidence, 'experiment-archive-confirmation.png'),
          animations: 'disabled',
        });
      await page.getByRole('button', { name: 'Confirm', exact: true }).click();
      await page.getByRole('button', { name: 'Restore', exact: true }).waitFor();
      await page.getByText('0 active', { exact: true }).waitFor();
      await page.getByRole('link', { name: 'training-run', exact: true }).waitFor();
      assert.equal(experiments.get('experiment-map').spec.storageState, 'ARCHIVED');
      // Nothing is written to the run: its state derives from the experiment.
      assert.ok(!writes.some(({ path }) => path.includes('/runstoragestates')));
      assert.equal(schedule.spec.suspend, true);
      assert.equal(run.status.phase, 'Running');
      assert.equal(run.spec.shutdown, undefined);
      if (evidence)
        await page.screenshot({
          path: join(evidence, 'experiment-after-archive.png'),
          animations: 'disabled',
        });
      await page.locator('#experimentsBtn').click();
      await page.getByRole('button', { name: 'Archived', exact: true }).click();
      await page.getByRole('link', { name: 'Archive verification', exact: true }).waitFor();
      assert.equal(
        await page.getByRole('button', { name: 'Create experiment', exact: true }).count(),
        0,
      );
      assert.equal(await page.getByText('Last 5 runs', { exact: true }).count(), 0);
      await page.getByRole('button', { name: 'Expand', exact: true }).click();
      await page.getByRole('link', { name: 'training-run', exact: true }).waitFor();
      assert.equal(await page.locator('input[type="checkbox"]').count(), 0);
      assert.equal(await page.locator('[data-row-id="run-id"]').getAttribute('tabindex'), '-1');
      assert.equal(await page.getByLabel('Filter runs', { exact: true }).count(), 0);
      if (evidence)
        await page.screenshot({
          path: join(evidence, 'archived-experiments-expanded.png'),
          animations: 'disabled',
        });
      await page.getByRole('link', { name: 'Archive verification', exact: true }).click();
      await page.locator('#archiveBtn').click();
      await page
        .getByText('Its runs become visible again; recurring runs stay disabled.', {
          exact: false,
        })
        .waitFor();
      await page.getByRole('button', { name: 'Confirm', exact: true }).click();
      await page.getByRole('button', { name: 'Archive', exact: true }).waitFor();
      // Restoring the experiment restores its runs; the schedule stays suspended.
      await page.getByRole('link', { name: 'training-run', exact: true }).waitFor();
      assert.equal(experiments.get('experiment-map').spec.storageState, 'AVAILABLE');
      assert.equal(schedule.spec.suspend, true);
      await page.getByRole('button', { name: 'Archived', exact: true }).click();
      await page.locator('#refreshBtn').click();
      await page.getByText('No archived runs found.', { exact: true }).waitFor();
      assert.ok(
        !writes.some(({ method, path }) => method === 'DELETE' || path.endsWith('/terminate')),
      );
      assert.deepEqual(errors, []);
      await page.close();
    } finally {
      await browser.close();
    }
  },
);
