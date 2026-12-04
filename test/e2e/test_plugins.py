# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Run plugins: the MLflow plugin configured for the namespace tracks a run as
stock's API server and launcher did, and ``plugins_output`` reports it."""

import json
import urllib.parse
import urllib.request
from typing import NamedTuple

import pytest
from kfp import dsl

from e2e import support
from e2e.support import COMPONENT


@dsl.component(**COMPONENT)
def train(lr: float, metrics: dsl.Output[dsl.Metrics]) -> str:
    import os

    metrics.log_metric('accuracy', 0.9)
    metrics.log_metric('loss', 0.1)
    # The nested run id reaches user code, so autolog-style code lands there.
    return os.environ.get('MLFLOW_RUN_ID', '')


@dsl.component(**COMPONENT)
def evaluate(model: str) -> str:
    return model


@dsl.component(**COMPONENT)
def fail():
    raise ValueError('deliberate failure')


@dsl.pipeline(name='native-plugins')
def tracked(lr: float = 0.01) -> str:
    trained = train(lr=lr).set_caching_options(False)
    return (
        evaluate(model=trained.outputs['Output'])
        .set_caching_options(False)
        .output
    )


@dsl.pipeline(name='native-plugins-failing')
def failing():
    fail().set_caching_options(False)


class MLflow(NamedTuple):
    endpoint: str

    def post(self, path, body):
        request = urllib.request.Request(
            f'{self.endpoint}/api/2.0/mlflow/{path}',
            data=json.dumps(body).encode(),
            headers={'Content-Type': 'application/json'},
        )
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.loads(response.read())

    def get(self, path, **query):
        with urllib.request.urlopen(
            f'{self.endpoint}/api/2.0/mlflow/{path}?'
            + urllib.parse.urlencode(query),
            timeout=30,
        ) as response:
            return json.loads(response.read())

    def runs(self, experiment_id, filter_string):
        return self.post(
            'runs/search',
            {'experiment_ids': [experiment_id], 'filter': filter_string},
        ).get('runs', [])


@pytest.fixture(scope='module')
def mlflow(settings):
    if not settings.mlflow:
        pytest.skip('KFP_TEST_MLFLOW names the deployment MLflow server.')
    return MLflow(settings.mlflow)


@pytest.fixture(scope='module')
def client(settings, mlflow):
    """The namespace whose ``kfp-launcher`` configures the plugin: CI
    configures it for the multi-user tenant only (``KFP_TEST_TENANT``), so the
    rest of the live suite runs untracked, as a tenant editor; locally the
    suite's own namespace."""
    import os

    import kfp

    tenant = os.environ.get('KFP_TEST_TENANT')
    return support.as_user(
        kfp.Client(
            host=settings.host,
            namespace=tenant or settings.namespace,
            existing_token=settings.token,
        )
    )


def _output(run):
    output = run.plugins_output['mlflow']
    return {key: value.value for key, value in output.entries.items()}, output


def _tags(run):
    return {t['key']: t['value'] for t in run['data'].get('tags', [])}


@pytest.mark.full
def test_configured_plugin_tracks_the_run_and_its_tasks(client, record, mlflow):
    """Stock enabled a configured plugin without any plugins_input: a parent
    MLflow run per pipeline run, a nested run per task with its parameters
    and scalar metrics, both closed with the run's status."""
    submitted, done = support.run_pipeline(client, tracked, {'lr': 0.5})
    raw = support.workflow(client, done)
    assert done.state == 'SUCCEEDED', support.phases(raw)
    run = client.get_run(submitted.run_id)
    entries, output = _output(run)
    assert output.state == 'PLUGIN_SUCCEEDED', output
    assert set(entries) == {
        'experiment_id',
        'experiment_name',
        'root_run_id',
        'run_url',
    }
    assert entries['experiment_name'] == 'KFP-Default'
    assert entries['run_url'].endswith(
        f'/#/experiments/{entries["experiment_id"]}/runs/{entries["root_run_id"]}'
    )
    # Hook nodes are plugin steps, not pipeline tasks.
    assert sorted(
        task.display_name or task.name for task in run.tasks if task.name
    ) == sorted(
        n['displayName']
        for n in support.nodes(raw)
        if '.hooks.' not in n['name']
    )
    parent = mlflow.get('runs/get', run_id=entries['root_run_id'])['run']
    assert parent['info']['status'] == 'FINISHED'
    assert _tags(parent)['kfp.pipeline_run_id'] == submitted.run_id
    nested = mlflow.runs(
        entries['experiment_id'],
        f"tags.`mlflow.parentRunId` = '{entries['root_run_id']}'",
    )
    by_name = {r['info']['run_name']: r for r in nested}
    assert sorted(by_name) == ['evaluate', 'train']
    assert all(r['info']['status'] == 'FINISHED' for r in nested), by_name
    training = by_name['train']
    metrics = {
        m['key']: m['value'] for m in training['data'].get('metrics', [])
    }
    assert metrics == {'accuracy': 0.9, 'loss': 0.1}
    params = {p['key']: p['value'] for p in training['data'].get('params', [])}
    assert params == {'lr': '0.5'}
    # injectUserEnvVars: the component saw its own nested run id.
    assert (
        support.node_output(support.node(raw, 'train'))
        == training['info']['run_id']
    )
    record(run_id=submitted.run_id, state=done.state)


@pytest.mark.full
def test_plugins_input_names_the_experiment_and_can_opt_out(
    client, record, mlflow
):
    submitted, done = support.run_pipeline(
        client,
        tracked,
        plugins_input={'mlflow': {'experiment_name': 'native-plugins-e2e'}},
    )
    assert done.state == 'SUCCEEDED'
    entries, output = _output(client.get_run(submitted.run_id))
    assert entries['experiment_name'] == 'native-plugins-e2e'
    experiment = mlflow.get(
        'experiments/get-by-name', experiment_name='native-plugins-e2e'
    )
    assert experiment['experiment']['experiment_id'] == entries['experiment_id']
    record(run_id=submitted.run_id, state=done.state)
    opted_out, done = support.run_pipeline(
        client, tracked, plugins_input={'mlflow': {'disabled': True}}
    )
    raw = support.workflow(client, done)
    assert done.state == 'SUCCEEDED'
    assert client.get_run(opted_out.run_id).plugins_output is None
    assert not any('.hooks.' in n['name'] for n in support.nodes(raw))
    record(run_id=opted_out.run_id, state=done.state)


@pytest.mark.full
def test_failed_run_closes_parent_and_nested_runs_as_failed(
    client, record, mlflow
):
    submitted, done = support.run_pipeline(client, failing)
    assert done.state == 'FAILED'
    entries, output = _output(client.get_run(submitted.run_id))
    assert output.state == 'PLUGIN_SUCCEEDED'
    parent = mlflow.get('runs/get', run_id=entries['root_run_id'])['run']
    assert parent['info']['status'] == 'FAILED'
    (nested,) = mlflow.runs(
        entries['experiment_id'],
        f"tags.`mlflow.parentRunId` = '{entries['root_run_id']}'",
    )
    assert nested['info']['run_name'] == 'fail'
    assert nested['info']['status'] == 'FAILED'
    record(run_id=submitted.run_id, state=done.state)
