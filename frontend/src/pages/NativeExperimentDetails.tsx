// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { useState } from 'react';
import { Link, useNavigate, useParams } from 'react-router';
import {
  Button,
  Dialog,
  DialogTitle,
  DialogContent,
  DialogActions,
  Paper,
  Switch,
  Tooltip,
} from '@mui/material';
import PopOutIcon from '@mui/icons-material/OpenInNew';
import { classes, stylesheet } from 'typestyle';
import { color, commonCss, padding } from 'src/Css';
import NativePage from 'src/components/NativePage';
import { useQueryClient } from '@tanstack/react-query';
import NativeTable, { PagedTable, tablePage } from 'src/components/NativeTable';
import Toolbar from 'src/components/Toolbar';
import type { ListRequest } from 'src/lib/NativeViewTypes';
import MD2Tabs from 'src/atoms/MD2Tabs';
import { useInventory } from 'src/lib/NativeQueries';
import { useNativeUi } from 'src/lib/NativeUiContext';
import { setScheduleSuspended } from 'src/lib/ArgoResources';
import {
  EXPERIMENT,
  displayName,
  description,
  enc,
  resourceMatches,
  isRunArchived,
  isExperimentArchived,
  listUiRunPage,
  listUiRuns,
  setExperimentStorage,
} from 'src/lib/NativeUi';
import { action, createAction, runColumns, runRows } from './NativePages';

// The original ExperimentDetails card styles and two-level toolbar layout.
const css = stylesheet({
  card: {
    border: '1px solid #ddd',
    borderRadius: 8,
    height: 70,
    marginRight: 24,
    padding: '12px 20px 13px 24px',
  },
  cardActive: { border: `1px solid ${color.success}` },
  cardBtn: {
    $nest: { '&:hover': { backgroundColor: 'initial' } },
    color: color.theme,
    fontSize: 12,
    minHeight: 16,
    paddingLeft: 0,
    marginRight: 0,
  },
  cardContent: { color: color.secondaryText, fontSize: 16, lineHeight: '28px' },
  cardRow: {
    borderBottom: `1px solid ${color.lightGrey}`,
    display: 'flex',
    flexFlow: 'row',
    minHeight: 120,
  },
  cardTitle: {
    color: color.strong,
    display: 'flex',
    fontSize: 12,
    fontWeight: 'bold',
    height: 20,
    justifyContent: 'space-between',
    marginBottom: 6,
  },
  popOutIcon: { color: color.secondaryText, margin: -2, minWidth: 0, padding: 3 },
  recurringRunsActive: { color: '#0d652d' },
  recurringRunsCard: { width: 270 },
  recurringRunsDialog: { minWidth: 600 },
  runStatsCard: { width: 270 },
});
export default function NativeExperimentDetails() {
  const { experimentId = '' } = useParams();
  const { namespace, fail, confirm } = useNativeUi();
  const navigate = useNavigate();
  const client = useQueryClient();
  // Runs are paged on the server by experiment label; see runPage.
  const inventory = useInventory({ runs: false });
  const [tabSelection, setTabSelection] = useState<{ experimentId: string; index: number }>();
  const [selected, setSelected] = useState<string[]>([]);
  const [manager, setManager] = useState(false),
    [readMore, setReadMore] = useState(false);
  const experiment = inventory.experiments.data?.find((exp) => resourceMatches(exp, experimentId));
  const archived = isExperimentArchived(experiment);
  const tab = tabSelection?.experimentId === experimentId ? tabSelection.index : archived ? 1 : 0;
  const setTab = (index: number) => setTabSelection({ experimentId, index });
  const refresh = () =>
    Promise.all([
      inventory.experiments.refetch(),
      client.invalidateQueries({ queryKey: ['native', namespace, 'runs-page'] }),
      inventory.schedules.refetch(),
    ]);
  const schedules = (inventory.schedules.data || []).filter((schedule) =>
    resourceMatches(experiment, schedule.spec?.workflowMetadata?.labels?.[EXPERIMENT]),
  );
  const active = schedules.filter((schedule) => !schedule.spec?.suspend).length;
  const toggleSchedule = async (schedule: (typeof schedules)[number], suspend: boolean) => {
    try {
      await setScheduleSuspended(namespace, schedule, suspend);
      await inventory.schedules.refetch();
    } catch (error) {
      fail(error);
    }
  };
  const text = experiment ? description(experiment) : '';
  const withoutExperimentColumn = (rows: ReturnType<typeof runRows>) =>
    rows.map((row) => ({ ...row, otherFields: row.otherFields.filter((_, index) => index !== 3) }));
  // One page of this experiment's runs from Argo Server; a text filter or
  // another sort is answered from the inventory.
  const runPage = async (request: ListRequest) => {
    const archivedTab = tab !== 0;
    const filtered = request.filter
      ? JSON.parse(decodeURIComponent(request.filter)).predicates?.[0]?.string_value
      : '';
    const versions = inventory.versions.data || [],
      experiments = inventory.experiments.data || [];
    const [sortKey] = (request.sortBy || 'created_at').split(' ');
    if (filtered || request.orderAscending || sortKey !== 'created_at') {
      const all = (await listUiRuns(namespace)).filter(
        (run) =>
          resourceMatches(experiment, run.metadata.labels?.[EXPERIMENT]) &&
          isRunArchived(run) === archivedTab,
      );
      return tablePage(withoutExperimentColumn(runRows(all, versions, experiments)), request);
    }
    const page = await listUiRunPage(namespace, {
      pageSize: request.pageSize || 10,
      pageToken: request.pageToken,
      archived: archivedTab,
      experiment,
    });
    return {
      rows: withoutExperimentColumn(runRows(page.runs, versions, experiments)),
      next: page.next,
    };
  };
  return (
    <NativePage
      title={experiment ? displayName(experiment) : experimentId}
      breadcrumbs={[{ displayName: 'Experiments', href: '/experiments' }]}
      error={inventory.error}
      actions={{
        refresh: action('Refresh', () => refresh().catch(fail), {
          id: 'refreshBtn',
        }),
        archive: action(
          archived ? 'Restore' : 'Archive',
          () =>
            experiment &&
            confirm({
              title: archived ? 'Restore this experiment?' : 'Archive this experiment?',
              content: archived
                ? 'Restore this experiment. Its runs become visible again; recurring runs stay disabled.'
                : 'Archive this experiment and its runs, and disable recurring runs. Active runs continue; workflows and artifacts are preserved.',
              action: async () => {
                try {
                  await setExperimentStorage(
                    namespace,
                    experiment,
                    archived ? 'AVAILABLE' : 'ARCHIVED',
                  );
                  setTab(archived ? 0 : 1);
                  setSelected([]);
                } finally {
                  // Failed multi-resource operations may still have changed children.
                  await Promise.allSettled([
                    inventory.experiments.refetch(),
                    client.invalidateQueries({ queryKey: ['native', namespace, 'runs-page'] }),
                    inventory.schedules.refetch(),
                  ]);
                }
              },
            }),
          { id: 'archiveBtn', disabled: !experiment },
        ),
      }}
    >
      <div className={classes(commonCss.page, padding(20, 'lrt'))}>
        {experiment && (
          <div className={commonCss.page}>
            <div className={css.cardRow}>
              <Paper
                id='recurringRunsCard'
                className={classes(css.card, css.recurringRunsCard, !!active && css.cardActive)}
                elevation={0}
              >
                <div>
                  <div className={css.cardTitle}>
                    <span>Recurring run configs</span>
                    <Button
                      className={css.cardBtn}
                      id='manageExperimentRecurringRunsBtn'
                      disableRipple
                      onClick={() => setManager(true)}
                    >
                      Manage
                    </Button>
                  </div>
                  <div className={classes(css.cardContent, !!active && css.recurringRunsActive)}>
                    {active} active
                  </div>
                </div>
              </Paper>
              <Paper
                id='experimentDescriptionCard'
                className={classes(css.card, css.runStatsCard)}
                elevation={0}
              >
                <div className={css.cardTitle}>
                  <span>Experiment description</span>
                  <Button
                    id='expandExperimentDescriptionBtn'
                    onClick={() => setReadMore(true)}
                    className={classes(css.popOutIcon, 'popOutButton')}
                  >
                    <Tooltip title='Read more'>
                      <PopOutIcon style={{ fontSize: 18 }} />
                    </Tooltip>
                  </Button>
                </div>
                {text
                  .split('\n')
                  .slice(0, 2)
                  .map((line, i) => (
                    <div
                      key={i}
                      style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}
                    >
                      {line}
                    </div>
                  ))}
                {text.split('\n').length > 2 ? '...' : ''}
              </Paper>
            </div>
            <Toolbar
              pageTitle='Runs'
              topLevelToolbar={false}
              breadcrumbs={[]}
              actions={{
                create: createAction(
                  'Create run',
                  () => navigate(`/runs/new?experimentId=${enc(experimentId)}`),
                  'createNewRunBtn',
                  130,
                ),
                recurring: createAction(
                  'Create recurring run',
                  () => navigate(`/runs/new?experimentId=${enc(experimentId)}&recurring=1`),
                  'createNewRecurringRunBtn',
                  195,
                  false,
                ),
                compare: action(
                  'Compare runs',
                  () => navigate(`/compare?runlist=${selected.map(enc).join(',')}`),
                  {
                    disabled: selected.length < 2 || selected.length > 10,
                    style: { minWidth: 125 },
                    id: 'compareBtn',
                  },
                ),
                clone: action(
                  'Clone run',
                  () => navigate(`/runs/new?cloneFromRun=${enc(selected[0])}`),
                  { disabled: selected.length !== 1, style: { minWidth: 100 }, id: 'cloneBtn' },
                ),
              }}
            />
            <div className={classes(commonCss.page, padding(20, 't'))}>
              <MD2Tabs
                tabs={['Active', 'Archived']}
                selectedTab={tab}
                onSwitch={(value) => {
                  setTab(value);
                  setSelected([]);
                }}
              />
              <PagedTable
                key={`${experimentId}-${tab}`}
                page={runPage}
                pageKey={['native', namespace, 'runs-page', experimentId, tab !== 0]}
                columns={runColumns.filter((column) => column.label !== 'Experiment')}
                selected={selected}
                select={setSelected}
                filterLabel='Filter runs'
                emptyMessage={tab === 0 ? 'No available runs found.' : 'No archived runs found.'}
              />
            </div>
          </div>
        )}
      </div>
      <Dialog open={readMore} onClose={() => setReadMore(false)}>
        <DialogTitle>Experiment description</DialogTitle>
        <DialogContent className={commonCss.prewrap}>{text}</DialogContent>
        <DialogActions>
          <Button onClick={() => setReadMore(false)}>OK</Button>
        </DialogActions>
      </Dialog>
      <Dialog
        open={manager}
        onClose={() => setManager(false)}
        classes={{ paper: css.recurringRunsDialog }}
      >
        <DialogTitle>Recurring run configs</DialogTitle>
        <DialogContent style={{ minHeight: 250, display: 'flex' }}>
          <NativeTable
            rows={schedules.map((schedule) => ({
              id: schedule.metadata.name,
              name: displayName(schedule),
              otherFields: [
                <Link
                  className={commonCss.link}
                  to={`/recurringrun/details/${enc(schedule.metadata.name)}`}
                >
                  {displayName(schedule)}
                </Link>,
                <Switch
                  size='small'
                  color='primary'
                  checked={!schedule.spec?.suspend}
                  inputProps={{ 'aria-label': `Enable ${displayName(schedule)}` }}
                  onChange={(_, checked) => void toggleSchedule(schedule, !checked)}
                />,
                schedule.spec?.suspend ? 'Disabled' : 'Enabled',
              ],
            }))}
            columns={[
              { label: 'Recurring Run Name', customRenderer: ({ value }) => <>{value}</> },
              { label: 'Enabled', customRenderer: ({ value }) => <>{value}</> },
              { label: 'Status' },
            ]}
            filterLabel='Filter recurring runs'
            emptyMessage='No available recurring runs found.'
          />
        </DialogContent>
        <DialogActions>
          <Button onClick={() => setManager(false)}>Close</Button>
        </DialogActions>
      </Dialog>
    </NativePage>
  );
}
