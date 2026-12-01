# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""The MLflow plugin hooks against a fake MLflow REST server."""

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlparse

import pytest

from kfp.dsl import argo_plugins


class FakeMLflow(HTTPServer):
    """Enough of MLflow's REST API for the plugin: experiments by name or id,
    runs with tags, status updates, batches and tag searches."""

    def __init__(self):
        super().__init__(('127.0.0.1', 0), Handler)
        self.experiments = {}
        self.runs = {}
        self.batches = []
        self.requests = []
        self.next_id = 1
        self.thread = threading.Thread(target=self.serve_forever, daemon=True)
        self.thread.start()

    @property
    def endpoint(self):
        return f'http://127.0.0.1:{self.server_port}'

    def identifier(self):
        self.next_id += 1
        return str(self.next_id)


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def reply(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        store = self.server
        url = urlparse(self.path)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        store.requests.append((self.headers.get('Authorization'), url.path))
        if url.path.endswith('/experiments/get-by-name'):
            for experiment in store.experiments.values():
                if experiment['name'] == query['experiment_name']:
                    return self.reply(200, {'experiment': experiment})
            return self.reply(
                404, {'error_code': 'RESOURCE_DOES_NOT_EXIST', 'message': 'no'}
            )
        if url.path.endswith('/experiments/get'):
            experiment = store.experiments.get(query['experiment_id'])
            if experiment is None:
                return self.reply(
                    404,
                    {'error_code': 'RESOURCE_DOES_NOT_EXIST', 'message': 'no'},
                )
            return self.reply(200, {'experiment': experiment})
        self.reply(404, {'error_code': 'ENDPOINT_NOT_FOUND', 'message': url.path})

    def do_POST(self):
        store = self.server
        url = urlparse(self.path)
        store.requests.append((self.headers.get('Authorization'), url.path))
        length = int(self.headers.get('Content-Length', 0))
        body = json.loads(self.rfile.read(length) or b'{}')
        if url.path.endswith('/experiments/create'):
            identifier = store.identifier()
            store.experiments[identifier] = {
                'experiment_id': identifier,
                'name': body['name'],
                'tags': body.get('tags', []),
            }
            return self.reply(200, {'experiment_id': identifier})
        if url.path.endswith('/runs/create'):
            identifier = 'run-' + store.identifier()
            store.runs[identifier] = {
                'info': {
                    'run_id': identifier,
                    'experiment_id': body['experiment_id'],
                    'run_name': body.get('run_name'),
                    'status': 'RUNNING',
                    'start_time': body.get('start_time', 0),
                },
                'data': {'tags': body.get('tags', [])},
            }
            return self.reply(200, {'run': store.runs[identifier]})
        if url.path.endswith('/runs/update'):
            run = store.runs[body['run_id']]
            run['info']['status'] = body['status']
            run['info']['end_time'] = body.get('end_time')
            return self.reply(200, {'run_info': run['info']})
        if url.path.endswith('/runs/log-batch'):
            store.batches.append(body)
            return self.reply(200, {})
        if url.path.endswith('/runs/search'):
            return self.reply(200, {'runs': search(store, body)})
        self.reply(404, {'error_code': 'ENDPOINT_NOT_FOUND', 'message': url.path})


def search(store, body):
    """``tags.`k` = 'v'`` optionally ``and attributes.status = 'S'``."""
    clauses = body['filter'].split(' and ')
    results = []
    for run in store.runs.values():
        if run['info']['experiment_id'] not in body['experiment_ids']:
            continue
        tags = {t['key']: t['value'] for t in run['data']['tags']}
        ok = True
        for clause in clauses:
            left, value = clause.split(' = ')
            value = value.strip("'")
            if left.startswith('tags.'):
                ok &= tags.get(left[len('tags.') :].strip('`')) == value
            elif left == 'attributes.status':
                ok &= run['info']['status'] == value
        if ok:
            results.append(run)
    return results


@pytest.fixture
def mlflow():
    server = FakeMLflow()
    yield server
    server.shutdown()


def config(server, **settings):
    return {
        'endpoint': server.endpoint,
        'timeout': '5s',
        'settings': {'authType': 'none', **settings},
    }


RUN = {
    'uid': 'wf-uid-1',
    'namespace': 'team',
    'display_name': 'nightly training',
    'pipeline_id': 'pipe',
    'pipeline_version_id': 'pipe-v2',
}


def test_start_creates_the_experiment_and_parent_run_once(mlflow, tmp_path):
    outputs = argo_plugins.start(
        config(mlflow, kfpBaseURL='http://kfp.example'), RUN, str(tmp_path)
    )
    (experiment,) = mlflow.experiments.values()
    assert experiment['name'] == 'KFP-Default'
    assert experiment['tags'] == [
        {'key': 'mlflow.note.content', 'value': 'Created by Kubeflow Pipelines'}
    ]
    (run,) = mlflow.runs.values()
    tags = {t['key']: t['value'] for t in run['data']['tags']}
    assert tags == {
        'kfp.pipeline_run_id': 'wf-uid-1',
        'kfp.pipeline_run_url': 'http://kfp.example/#/runs/details/wf-uid-1',
        'mlflow.kfp.idempotencyKey': 'wf-uid-1',
        'kfp.pipeline_id': 'pipe',
        'kfp.pipeline_version_id': 'pipe-v2',
    }
    assert run['info']['run_name'] == 'nightly training'
    assert outputs == {
        'experiment_id': experiment['experiment_id'],
        'experiment_name': 'KFP-Default',
        'root_run_id': run['info']['run_id'],
        'run_url': f'{mlflow.endpoint}/#/experiments/{experiment["experiment_id"]}/runs/{run["info"]["run_id"]}',
    }
    for key, value in outputs.items():
        assert (tmp_path / key).read_text() == value
    # A retried hook finds the run it already opened.
    again = argo_plugins.start(config(mlflow), RUN, str(tmp_path))
    assert again['root_run_id'] == outputs['root_run_id']
    assert len(mlflow.runs) == 1


def test_experiment_input_precedence(mlflow, tmp_path):
    settings = config(mlflow, defaultExperimentName='team-default')
    argo_plugins.start(settings, RUN, str(tmp_path))
    assert [e['name'] for e in mlflow.experiments.values()] == ['team-default']
    named = {**settings, 'experiment_name': 'custom'}
    outputs = argo_plugins.start(named, {**RUN, 'uid': 'wf-2'}, str(tmp_path))
    assert outputs['experiment_name'] == 'custom'
    by_id = {**settings, 'experiment_id': outputs['experiment_id']}
    outputs = argo_plugins.start(by_id, {**RUN, 'uid': 'wf-3'}, str(tmp_path))
    assert outputs['experiment_name'] == 'custom'


def test_task_run_nests_under_the_parent_and_logs_metrics(
    mlflow, tmp_path, monkeypatch
):
    settings = config(mlflow, injectUserEnvVars=True)
    outputs = argo_plugins.start(settings, RUN, str(tmp_path))
    for name in ('MLFLOW_RUN_ID', 'MLFLOW_TRACKING_URI', 'MLFLOW_EXPERIMENT_ID'):
        monkeypatch.delenv(name, raising=False)
    task = argo_plugins.TaskRun(settings, RUN['uid'], 'train')
    nested = mlflow.runs[task.run_id]
    assert nested['info']['run_name'] == 'train'
    assert {t['key']: t['value'] for t in nested['data']['tags']} == {
        'mlflow.parentRunId': outputs['root_run_id'],
        'kfp.task_name': 'train',
    }
    import os

    assert os.environ['MLFLOW_RUN_ID'] == task.run_id
    assert os.environ['MLFLOW_TRACKING_URI'] == mlflow.endpoint
    assert os.environ['MLFLOW_EXPERIMENT_ID'] == outputs['experiment_id']
    assert 'MLFLOW_TRACKING_AUTH' not in os.environ
    task.finish(
        'SUCCEEDED',
        metrics={'accuracy': 0.9, 'epochs': 3, 'label': 'x', 'flag': True},
        parameters={'lr': 0.1, 'name': 'plain', 'nested': {'a': 1}},
    )
    (batch,) = mlflow.batches
    assert sorted((m['key'], m['value']) for m in batch['metrics']) == [
        ('accuracy', 0.9),
        ('epochs', 3.0),
    ]
    assert sorted((p['key'], p['value']) for p in batch['params']) == [
        ('lr', '0.1'),
        ('name', 'plain'),
        ('nested', '{"a": 1}'),
    ]
    assert nested['info']['status'] == 'FINISHED'
    assert nested['info']['end_time']


def test_exit_closes_open_children_and_the_parent(mlflow, tmp_path):
    settings = config(mlflow)
    argo_plugins.start(settings, RUN, str(tmp_path))
    open_task = argo_plugins.TaskRun(settings, RUN['uid'], 'stuck')
    done_task = argo_plugins.TaskRun(settings, RUN['uid'], 'done')
    done_task.finish('SUCCEEDED')
    argo_plugins.exit_hook(settings, RUN, 'Failed')
    statuses = {
        run['info']['run_name']: run['info']['status']
        for run in mlflow.runs.values()
    }
    assert statuses == {
        'nightly training': 'FAILED',
        'stuck': 'FAILED',
        'done': 'FINISHED',
    }
    assert mlflow.runs[open_task.run_id]['info']['end_time']


def test_task_start_is_not_fatal_without_a_parent(mlflow, monkeypatch):
    monkeypatch.setenv('KFP_ARGO_RUN_UID', 'never-started')
    monkeypatch.setattr(argo_plugins, 'PARENT_WAIT_SECONDS', 0)
    assert argo_plugins.task_start(config(mlflow), 'train') is None
    argo_plugins.task_end(None, 'SUCCEEDED')


def test_auth_headers(mlflow, tmp_path, monkeypatch):
    def authorization(**settings):
        mlflow.requests.clear()
        argo_plugins.client(config(mlflow, **settings)).experiment_by_name('x')
        return mlflow.requests[0][0]

    assert authorization(authType='none') is None
    monkeypatch.setenv('MLFLOW_TRACKING_TOKEN', 'tok')
    assert authorization(authType='bearer') == 'Bearer tok'
    monkeypatch.setenv('MLFLOW_TRACKING_USERNAME', 'admin')
    monkeypatch.setenv('MLFLOW_TRACKING_PASSWORD', 'password1234')
    assert authorization(authType='basic-auth') == 'Basic YWRtaW46cGFzc3dvcmQxMjM0'
    token = tmp_path / 'token'
    token.write_text('sa-token\n')
    monkeypatch.setenv('KFP_SERVICE_ACCOUNT_TOKEN', str(token))
    assert authorization(authType='kubernetes') == 'Bearer sa-token'
    with pytest.raises(ValueError, match='Unsupported MLflow auth type'):
        argo_plugins.client(config(mlflow, authType='magic'))


def test_user_environment_for_kubernetes_auth():
    settings = {
        'endpoint': 'https://mlflow',
        'settings': {
            'authType': 'kubernetes',
            'injectUserEnvVars': True,
            'workspacesEnabled': True,
            'workspace': 'team',
        },
    }
    assert argo_plugins.user_environment(settings, 'e1', 'r1') == {
        'MLFLOW_RUN_ID': 'r1',
        'MLFLOW_TRACKING_URI': 'https://mlflow',
        'MLFLOW_EXPERIMENT_ID': 'e1',
        'MLFLOW_WORKSPACE': 'team',
        'MLFLOW_TRACKING_AUTH': 'kubernetes-namespaced',
    }
    assert argo_plugins.user_environment({'endpoint': 'x', 'settings': {}}, 'e', 'r') == {}


@pytest.mark.parametrize(
    'text, seconds',
    [('30s', 30), ('1m', 60), ('1m30s', 90), ('500ms', 0.5), ('2h', 7200)],
)
def test_parse_duration(text, seconds):
    assert argo_plugins.parse_duration(text) == seconds


def test_parse_duration_rejects_garbage():
    with pytest.raises(ValueError):
        argo_plugins.parse_duration('soon')


def test_status_mapping_matches_stock():
    assert argo_plugins.mlflow_status('SUCCEEDED') == 'FINISHED'
    assert argo_plugins.mlflow_status('Succeeded') == 'FINISHED'
    assert argo_plugins.mlflow_status('CANCELED') == 'KILLED'
    assert argo_plugins.mlflow_status('Failed') == 'FAILED'
    assert argo_plugins.mlflow_status('Error') == 'FAILED'
