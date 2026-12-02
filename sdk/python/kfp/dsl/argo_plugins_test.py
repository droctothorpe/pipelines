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
        self.reply(
            404, {'error_code': 'ENDPOINT_NOT_FOUND', 'message': url.path}
        )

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
        self.reply(
            404, {'error_code': 'ENDPOINT_NOT_FOUND', 'message': url.path}
        )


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


MLFLOW_ENTRIES = {'experiment_id', 'experiment_name', 'root_run_id', 'run_url'}


def test_start_creates_the_experiment_and_parent_run_once(mlflow):
    handler = argo_plugins.MLflowHandler()
    entries = handler.run_start(
        config(mlflow, kfpBaseURL='http://kfp.example'), RUN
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
    assert entries == {
        'experiment_id': experiment['experiment_id'],
        'experiment_name': 'KFP-Default',
        'root_run_id': run['info']['run_id'],
        'run_url': f'{mlflow.endpoint}/#/experiments/{experiment["experiment_id"]}/runs/{run["info"]["run_id"]}',
    }
    # A retried hook finds the run it already opened.
    again = handler.run_start(config(mlflow), RUN)
    assert again['root_run_id'] == entries['root_run_id']
    assert len(mlflow.runs) == 1


def test_experiment_input_precedence(mlflow):
    handler = argo_plugins.MLflowHandler()
    settings = config(mlflow, defaultExperimentName='team-default')
    handler.run_start(settings, RUN)
    assert [e['name'] for e in mlflow.experiments.values()] == ['team-default']
    named = {**settings, 'experiment_name': 'custom'}
    entries = handler.run_start(named, {**RUN, 'uid': 'wf-2'})
    assert entries['experiment_name'] == 'custom'
    by_id = {**settings, 'experiment_id': entries['experiment_id']}
    entries = handler.run_start(by_id, {**RUN, 'uid': 'wf-3'})
    assert entries['experiment_name'] == 'custom'


def test_task_run_nests_under_the_parent_and_logs_metrics(mlflow, monkeypatch):
    handler = argo_plugins.MLflowHandler()
    settings = config(mlflow, injectUserEnvVars=True)
    entries = handler.run_start(settings, RUN)
    for name in (
        'MLFLOW_RUN_ID',
        'MLFLOW_TRACKING_URI',
        'MLFLOW_EXPERIMENT_ID',
    ):
        monkeypatch.delenv(name, raising=False)
    task = handler.task_start(settings, 'train', RUN['uid'])
    nested = mlflow.runs[task.run_id]
    assert nested['info']['run_name'] == 'train'
    assert {t['key']: t['value'] for t in nested['data']['tags']} == {
        'mlflow.parentRunId': entries['root_run_id'],
        'kfp.task_name': 'train',
    }
    import os

    assert os.environ['MLFLOW_RUN_ID'] == task.run_id
    assert os.environ['MLFLOW_TRACKING_URI'] == mlflow.endpoint
    assert os.environ['MLFLOW_EXPERIMENT_ID'] == entries['experiment_id']
    assert 'MLFLOW_TRACKING_AUTH' not in os.environ
    handler.task_end(
        task,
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


def test_exit_closes_open_children_and_the_parent(mlflow):
    handler = argo_plugins.MLflowHandler()
    settings = config(mlflow)
    handler.run_start(settings, RUN)
    open_task = handler.task_start(settings, 'stuck', RUN['uid'])
    done_task = handler.task_start(settings, 'done', RUN['uid'])
    handler.task_end(done_task, 'SUCCEEDED', None, None)
    handler.run_end(settings, RUN, 'Failed')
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
    assert argo_plugins.task_start({'mlflow': config(mlflow)}, 'train') == {}
    argo_plugins.task_end({}, 'SUCCEEDED')


class Echo(argo_plugins.Handler):
    """A second handler: what a plugin needs to implement to take part."""

    name = 'echo'
    url_entries = ('link',)

    def __init__(self):
        self.events = []

    def run_start(self, config, run):
        if config.get('fail'):
            raise RuntimeError('echo is down')
        self.events.append(('run_start', run['uid']))
        return {'link': 'http://echo/' + run['uid'], 'note': config['note']}

    def run_end(self, config, run, status):
        if config.get('fail'):
            raise RuntimeError('echo is down')
        self.events.append(('run_end', status))

    def task_start(self, config, task_name, run_uid):
        if config.get('fail'):
            raise RuntimeError('echo is down')
        self.events.append(('task_start', task_name))
        return task_name

    def task_end(self, handle, state, metrics, parameters):
        self.events.append(('task_end', handle, state, metrics, parameters))


@pytest.fixture
def echo(monkeypatch):
    handler = Echo()
    monkeypatch.setitem(argo_plugins.HANDLERS, 'echo', handler)
    return handler


def test_start_dispatches_to_every_configured_plugin_in_name_order(
    mlflow, echo, tmp_path
):
    """Stock's dispatcher ran handlers sorted by name; each plugin's output is
    one ``plugins_output`` entry, URL entries marked for rendering."""
    payload = {'mlflow': config(mlflow), 'echo': {'note': 'hi'}}
    outputs = argo_plugins.start(payload, RUN, str(tmp_path))
    assert list(outputs) == ['echo', 'mlflow']
    assert outputs['echo'] == {
        'entries': {
            'link': {'value': 'http://echo/wf-uid-1', 'renderType': 'URL'},
            'note': {'value': 'hi'},
        },
        'state': 'PLUGIN_SUCCEEDED',
        'stateMessage': '',
    }
    assert outputs['mlflow']['state'] == 'PLUGIN_SUCCEEDED'
    assert set(outputs['mlflow']['entries']) == MLFLOW_ENTRIES
    assert outputs['mlflow']['entries']['run_url']['renderType'] == 'URL'
    written = json.loads((tmp_path / argo_plugins.OUTPUT_PARAMETER).read_text())
    assert written == outputs


def test_a_failing_plugin_is_recorded_and_the_others_still_start(
    mlflow, echo, tmp_path
):
    """Stock continued run creation when a plugin failed to open its run and
    persisted a failed output for it; the hook does not fail the workflow."""
    payload = {'mlflow': config(mlflow), 'echo': {'fail': True}}
    outputs = argo_plugins.start(payload, RUN, str(tmp_path))
    assert outputs['echo'] == {
        'entries': {},
        'state': 'PLUGIN_FAILED',
        'stateMessage': 'RuntimeError: echo is down',
    }
    assert outputs['mlflow']['state'] == 'PLUGIN_SUCCEEDED'
    assert len(mlflow.runs) == 1


def test_unknown_plugin_names_fail_their_own_output(mlflow, tmp_path):
    outputs = argo_plugins.start(
        {'mystery': {}, 'mlflow': config(mlflow)}, RUN, str(tmp_path)
    )
    assert outputs['mystery'] == {
        'entries': {},
        'state': 'PLUGIN_FAILED',
        'stateMessage': "No handler for plugin 'mystery'; registered: ['mlflow'].",
    }
    assert outputs['mlflow']['state'] == 'PLUGIN_SUCCEEDED'


def test_exit_runs_every_handler_and_tolerates_failures(mlflow, echo, tmp_path):
    payload = {'mlflow': config(mlflow), 'echo': {'note': 'x'}}
    argo_plugins.start(payload, RUN, str(tmp_path))
    argo_plugins.exit_hook(
        {'mystery': {}, 'broken': {'fail': True}, **payload}, RUN, 'Failed'
    )
    assert ('run_end', 'Failed') in echo.events
    (parent,) = [
        r
        for r in mlflow.runs.values()
        if r['info']['run_name'] == 'nightly training'
    ]
    assert parent['info']['status'] == 'FAILED'


def test_task_dispatch_skips_a_handler_whose_start_failed(
    mlflow, echo, tmp_path, monkeypatch
):
    """As stock's task dispatcher: a handler whose start failed gets no end
    call, and the others carry on."""
    monkeypatch.setenv('KFP_ARGO_RUN_UID', RUN['uid'])
    argo_plugins.start({'mlflow': config(mlflow)}, RUN, str(tmp_path))
    payload = {'mlflow': config(mlflow), 'echo': {'fail': True}}
    handles = argo_plugins.task_start(payload, 'train')
    assert list(handles) == ['mlflow']
    argo_plugins.task_end(handles, 'SUCCEEDED', {'acc': 1.0}, {'lr': 0.1})
    assert echo.events == []
    (nested,) = [
        r for r in mlflow.runs.values() if r['info']['run_name'] == 'train'
    ]
    assert nested['info']['status'] == 'FINISHED'
    handles = argo_plugins.task_start({'echo': {'note': 'n'}}, 'train')
    argo_plugins.task_end(handles, 'FAILED')
    assert echo.events == [
        ('task_start', 'train'),
        ('task_end', 'train', 'FAILED', None, None),
    ]


def test_configuration_is_the_whole_payload(monkeypatch):
    monkeypatch.setenv(
        'KFP_PLUGINS', json.dumps({'echo': {'a': 1}, 'mlflow': {}})
    )
    assert argo_plugins.configuration() == {'echo': {'a': 1}, 'mlflow': {}}
    monkeypatch.setenv('KFP_PLUGINS', '')
    assert argo_plugins.configuration() is None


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
    assert (
        authorization(authType='basic-auth') == 'Basic YWRtaW46cGFzc3dvcmQxMjM0'
    )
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
    assert (
        argo_plugins.user_environment(
            {'endpoint': 'x', 'settings': {}}, 'e', 'r'
        )
        == {}
    )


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
