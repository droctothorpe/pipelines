# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Run and task plugin hooks for native execution, standard library only.

Stock KFP registered plugin handlers in-process (``RegisterHandlerFactory``,
compiled into the API server, driver and launcher) and dispatched run start,
run end, task start and task end to every enabled handler in name order; MLflow
is the only handler it ships. Here ``HANDLERS`` is that registry, compiled into
the runtime blob: two Argo workflow hooks (``start`` and ``exit``, pods running
this module) dispatch the run half and the embedded bridge dispatches the task
half around the user function. The bound configuration of every plugin travels
on the workflow annotation ``pipelines.kubeflow.org/plugins``, keyed by plugin
name, and reaches every pod as the ``KFP_PLUGINS`` environment variable.

The MLflow handler does what stock's did: a parent run per pipeline run, a
nested run per task with ``MLFLOW_*`` injected into the user container and the
task's status, parameters and scalar metrics logged.
"""

import base64
import json
import logging
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ANNOTATION = 'pipelines.kubeflow.org/plugins'
ENV = 'KFP_PLUGINS'
# Marks the compiled hook templates so run and task listings skip their nodes.
STEP_ANNOTATION = 'pipelines.kubeflow.org/plugin-step'
START_HOOK = 'kfp-plugins-start'
EXIT_HOOK = 'exit'
START_TEMPLATE = 'kfp-plugins-start'
EXIT_TEMPLATE = 'kfp-plugins-exit'
CREDENTIAL_SECRET = 'kfp-mlflow-credentials'
OUTPUT_DIRECTORY = '/tmp/kfp_plugins'
# The start hook's one output parameter: the plugins_output map as JSON.
OUTPUT_PARAMETER = 'plugins-output'

# Stock's tag and entry names, so MLflow content is indistinguishable.
TAG_RUN_ID = 'kfp.pipeline_run_id'
TAG_RUN_URL = 'kfp.pipeline_run_url'
TAG_PIPELINE_ID = 'kfp.pipeline_id'
TAG_PIPELINE_VERSION_ID = 'kfp.pipeline_version_id'
TAG_IDEMPOTENCY = 'mlflow.kfp.idempotencyKey'
TAG_PARENT = 'mlflow.parentRunId'
TAG_RUN_NAME = 'mlflow.runName'
DEFAULT_EXPERIMENT = 'KFP-Default'
DEFAULT_DESCRIPTION = 'Created by Kubeflow Pipelines'
SERVICE_ACCOUNT_TOKEN = '/var/run/secrets/kubernetes.io/serviceaccount/token'
PARENT_WAIT_SECONDS = 120

log = logging.getLogger('kfp.plugins')


class MLflowError(RuntimeError):
    def __init__(self, status, code, message):
        super().__init__(f'MLflow {status} {code}: {message}')
        self.status = status
        self.code = code


class MLflow:
    """The handful of MLflow REST calls the plugin needs."""

    def __init__(self, endpoint, headers=None, timeout=30, insecure=False):
        self.endpoint = endpoint.rstrip('/')
        self.headers = {'Content-Type': 'application/json', **(headers or {})}
        self.timeout = timeout
        self.context = None
        if insecure:
            self.context = ssl.create_default_context()
            self.context.check_hostname = False
            self.context.verify_mode = ssl.CERT_NONE

    def call(self, method, path, body=None, query=None):
        url = self.endpoint + '/api/2.0/mlflow/' + path
        if query:
            url += '?' + urllib.parse.urlencode(query)
        request = urllib.request.Request(
            url,
            data=json.dumps(body).encode() if body is not None else None,
            headers=self.headers,
            method=method,
        )
        try:
            with urllib.request.urlopen(
                request, timeout=self.timeout, context=self.context
            ) as response:
                text = response.read().decode()
        except urllib.error.HTTPError as error:
            text = error.read().decode(errors='replace')
            try:
                payload = json.loads(text)
            except ValueError:
                payload = {}
            raise MLflowError(
                error.code,
                payload.get('error_code', ''),
                payload.get('message', text),
            ) from None
        return json.loads(text) if text else {}

    def experiment_by_name(self, name):
        try:
            return self.call(
                'GET',
                'experiments/get-by-name',
                query={'experiment_name': name},
            )['experiment']
        except MLflowError as error:
            if error.code == 'RESOURCE_DOES_NOT_EXIST':
                return None
            raise

    def experiment(self, experiment_id):
        return self.call(
            'GET', 'experiments/get', query={'experiment_id': experiment_id}
        )['experiment']

    def create_experiment(self, name, description):
        try:
            return self.call(
                'POST',
                'experiments/create',
                {
                    'name': name,
                    'tags': [
                        {'key': 'mlflow.note.content', 'value': description}
                    ],
                },
            )['experiment_id']
        except MLflowError as error:
            if error.code != 'RESOURCE_ALREADY_EXISTS':
                raise
            return self.experiment_by_name(name)['experiment_id']

    def create_run(self, experiment_id, name, tags):
        run = self.call(
            'POST',
            'runs/create',
            {
                'experiment_id': experiment_id,
                'run_name': name,
                'start_time': now_ms(),
                'tags': [{'key': k, 'value': v} for k, v in tags.items()],
            },
        )['run']
        return run['info']['run_id']

    def update_run(self, run_id, status, end_time=None):
        body = {'run_id': run_id, 'status': status}
        if end_time is not None:
            body['end_time'] = end_time
        self.call('POST', 'runs/update', body)

    def log_batch(self, run_id, metrics=None, params=None, tags=None):
        if not (metrics or params or tags):
            return
        stamp = now_ms()
        self.call(
            'POST',
            'runs/log-batch',
            {
                'run_id': run_id,
                'metrics': [
                    {'key': k, 'value': v, 'timestamp': stamp, 'step': 0}
                    for k, v in (metrics or {}).items()
                ],
                'params': [
                    {'key': k, 'value': v} for k, v in (params or {}).items()
                ],
                'tags': [
                    {'key': k, 'value': v} for k, v in (tags or {}).items()
                ],
            },
        )

    def search_runs(self, experiment_id, filter_string, max_results=100):
        return self.call(
            'POST',
            'runs/search',
            {
                'experiment_ids': [experiment_id],
                'filter': filter_string,
                'max_results': max_results,
            },
        ).get('runs', [])

    def run_by_tag(self, experiment_id, key, value):
        runs = self.search_runs(
            experiment_id, f"tags.`{key}` = '{escape(value)}'", 2
        )
        # Prefer the oldest when retries ever produced two.
        runs.sort(key=lambda run: run['info'].get('start_time', 0))
        return runs[0] if runs else None


def now_ms():
    return int(time.time() * 1000)


def escape(value):
    return str(value).replace("'", "\\'")


def configuration(text=None):
    """The bound plugins from the annotation payload, keyed by name, or None
    when the run uses no plugin."""
    text = os.environ.get(ENV, '') if text is None else text
    if not text:
        return None
    return json.loads(text) or None


def client(config):
    settings = config.get('settings') or {}
    auth = settings.get('authType') or 'kubernetes'
    headers = {}
    if auth == 'kubernetes':
        headers['Authorization'] = (
            'Bearer '
            + Path(
                os.environ.get(
                    'KFP_SERVICE_ACCOUNT_TOKEN', SERVICE_ACCOUNT_TOKEN
                )
            )
            .read_text()
            .strip()
        )
    elif auth == 'bearer':
        headers['Authorization'] = 'Bearer ' + required_env(
            'MLFLOW_TRACKING_TOKEN'
        )
    elif auth == 'basic-auth':
        credentials = (
            required_env('MLFLOW_TRACKING_USERNAME')
            + ':'
            + required_env('MLFLOW_TRACKING_PASSWORD')
        )
        headers['Authorization'] = (
            'Basic ' + base64.b64encode(credentials.encode()).decode()
        )
    elif auth != 'none':
        raise ValueError(f'Unsupported MLflow auth type {auth!r}.')
    if settings.get('workspacesEnabled') and settings.get('workspace'):
        headers['X-MLflow-Workspace'] = settings['workspace']
    timeout = parse_duration(config.get('timeout') or '30s')
    insecure = bool((config.get('tls') or {}).get('insecureSkipVerify'))
    return MLflow(config['endpoint'], headers, timeout, insecure)


def required_env(name):
    value = os.environ.get(name, '').strip()
    if not value:
        raise ValueError(f'{name} is empty for MLflow auth.')
    return value


def parse_duration(text):
    """Go duration strings as stock wrote them: ``30s``, ``1m``, ``1m30s``."""
    units = {'h': 3600, 'm': 60, 's': 1, 'ms': 0.001}
    total, number = 0.0, ''
    index = 0
    while index < len(text):
        char = text[index]
        if char.isdigit() or char == '.':
            number += char
            index += 1
            continue
        unit = char
        if text[index : index + 2] == 'ms':
            unit = 'ms'
        if not number or unit not in units:
            raise ValueError(f'Invalid duration {text!r}.')
        total += float(number) * units[unit]
        number = ''
        index += len(unit)
    if number:
        raise ValueError(f'Invalid duration {text!r}.')
    return total or 30


def user_environment(config, experiment_id, run_id):
    """What stock injected into the user container when ``injectUserEnvVars``
    was set."""
    settings = config.get('settings') or {}
    if not settings.get('injectUserEnvVars'):
        return {}
    env = {
        'MLFLOW_RUN_ID': run_id,
        'MLFLOW_TRACKING_URI': config['endpoint'],
        'MLFLOW_EXPERIMENT_ID': experiment_id,
    }
    if settings.get('workspacesEnabled') and settings.get('workspace'):
        env['MLFLOW_WORKSPACE'] = settings['workspace']
    auth = settings.get('authType') or 'kubernetes'
    if auth == 'kubernetes':
        env['MLFLOW_TRACKING_AUTH'] = (
            'kubernetes-namespaced'
            if settings.get('workspacesEnabled')
            else 'kubernetes'
        )
    return env


def mlflow_status(state):
    return {
        'SUCCEEDED': 'FINISHED',
        'Succeeded': 'FINISHED',
        'CACHED': 'FINISHED',
        'SKIPPED': 'FINISHED',
        'CANCELED': 'KILLED',
        'CANCELING': 'KILLED',
    }.get(state, 'FAILED')


def run_url(config, experiment_id, run_id):
    settings = config.get('settings') or {}
    base = (settings.get('mlflowBaseURL') or config['endpoint']).rstrip('/')
    prefix = settings.get('mlflowUIPathPrefix') or ''
    if prefix and not prefix.startswith('/'):
        prefix = '/' + prefix
    path = f'/experiments/{urllib.parse.quote(experiment_id, safe="")}/runs/{urllib.parse.quote(run_id, safe="")}'
    if settings.get('workspacesEnabled') and settings.get('workspace'):
        path += '?workspace=' + urllib.parse.quote(
            settings['workspace'].lower()
        )
    return base + prefix.rstrip('/') + '/#' + path


def kfp_run_url(settings, run_id, namespace):
    base = (settings.get('kfpBaseURL') or '').rstrip('/')
    if not base:
        return ''
    template = (
        settings.get('kfpRunURLPathTemplate') or '/#/runs/details/{run_id}'
    )
    return base + template.replace('{run_id}', run_id).replace(
        '{namespace}', namespace
    )


def ensure_experiment(api, config):
    """Stock's precedence: an explicit experiment id, else a name that is
    created when missing, else the namespace default."""
    settings = config.get('settings') or {}
    if config.get('experiment_id'):
        experiment = api.experiment(config['experiment_id'])
        return experiment['experiment_id'], experiment['name']
    name = (
        config.get('experiment_name')
        or settings.get('defaultExperimentName')
        or DEFAULT_EXPERIMENT
    )
    experiment = api.experiment_by_name(name)
    if experiment:
        return experiment['experiment_id'], experiment['name']
    description = settings.get('experimentDescription') or DEFAULT_DESCRIPTION
    return api.create_experiment(name, description), name


def mlflow_start(config, run):
    """Open the parent MLflow run for a pipeline run and return stock's four
    ``plugins_output`` entries."""
    api = client(config)
    experiment_id, experiment_name = ensure_experiment(api, config)
    settings = config.get('settings') or {}
    tags = {
        TAG_RUN_ID: run['uid'],
        TAG_RUN_URL: kfp_run_url(settings, run['uid'], run['namespace']),
        TAG_IDEMPOTENCY: run['uid'],
    }
    if run.get('pipeline_id'):
        tags[TAG_PIPELINE_ID] = run['pipeline_id']
    if run.get('pipeline_version_id'):
        tags[TAG_PIPELINE_VERSION_ID] = run['pipeline_version_id']
    existing = api.run_by_tag(experiment_id, TAG_RUN_ID, run['uid'])
    run_id = (
        existing['info']['run_id']
        if existing
        else api.create_run(experiment_id, run['display_name'], tags)
    )
    return {
        'experiment_id': experiment_id,
        'experiment_name': experiment_name,
        'root_run_id': run_id,
        'run_url': run_url(config, experiment_id, run_id),
    }


def mlflow_exit(config, run, status):
    """Mark the parent run terminal and close any task run left open, as
    stock's run-end hook did."""
    api = client(config)
    experiment_id, _ = ensure_experiment(api, config)
    parent = api.run_by_tag(experiment_id, TAG_RUN_ID, run['uid'])
    if parent is None:
        log.warning(
            'No MLflow parent run for %s; nothing to close.', run['uid']
        )
        return
    end = now_ms()
    terminal = mlflow_status(status)
    for child in api.search_runs(
        experiment_id,
        f"tags.`{TAG_PARENT}` = '{parent['info']['run_id']}' and attributes.status = 'RUNNING'",
    ):
        api.update_run(child['info']['run_id'], terminal, end)
    api.update_run(parent['info']['run_id'], terminal, end)


class TaskRun:
    """The nested MLflow run around one task, stock's launcher hooks."""

    def __init__(self, config, run_uid, task_name):
        self.config = config
        self.api = client(config)
        self.experiment_id, _ = ensure_experiment(self.api, config)
        parent = self.wait_for_parent(run_uid)
        self.run_id = self.api.create_run(
            self.experiment_id,
            task_name,
            {TAG_PARENT: parent['info']['run_id'], 'kfp.task_name': task_name},
        )
        os.environ.update(
            user_environment(config, self.experiment_id, self.run_id)
        )

    def wait_for_parent(self, run_uid, deadline=None):
        # The start hook runs concurrently with the first tasks.
        deadline = PARENT_WAIT_SECONDS if deadline is None else deadline
        waited = 0.0
        while True:
            parent = self.api.run_by_tag(
                self.experiment_id, TAG_RUN_ID, run_uid
            )
            if parent:
                return parent
            if waited >= deadline:
                raise RuntimeError(
                    f'MLflow parent run for {run_uid} did not appear within {deadline}s.'
                )
            time.sleep(min(2.0, deadline - waited))
            waited += 2.0

    def finish(self, state, metrics=None, parameters=None):
        self.api.log_batch(
            self.run_id,
            metrics={
                key: float(value)
                for key, value in (metrics or {}).items()
                if isinstance(value, (int, float))
                and not isinstance(value, bool)
            },
            params={
                key: (
                    value
                    if isinstance(value, str)
                    else json.dumps(value, allow_nan=False)
                )[:6000]
                for key, value in (parameters or {}).items()
            },
        )
        self.api.update_run(self.run_id, mlflow_status(state), now_ms())


class Handler:
    """A run plugin, stock's ``RunPluginHandler`` and ``TaskPluginHandler`` in
    one in-process class. Register an instance in ``HANDLERS`` under its name;
    the submitter must know the same name (``kfp/client/_plugins.py``).

    ``config`` is the block the submitter bound for this plugin, ``run`` the
    dict ``main`` builds from the hook pod's environment. Entries returned by
    ``run_start`` become ``plugins_output[name]``; names in ``url_entries``
    render as links. ``task_start`` returns a handle ``task_end`` receives, and
    may set environment variables for the user function.
    """

    name = ''
    url_entries = ()

    def run_start(self, config, run):
        return {}

    def run_end(self, config, run, status):
        pass

    def task_start(self, config, task_name, run_uid):
        return None

    def task_end(self, handle, state, metrics, parameters):
        pass


class MLflowHandler(Handler):
    name = 'mlflow'
    url_entries = ('run_url',)

    def run_start(self, config, run):
        return mlflow_start(config, run)

    def run_end(self, config, run, status):
        mlflow_exit(config, run, status)

    def task_start(self, config, task_name, run_uid):
        return TaskRun(config, run_uid, task_name)

    def task_end(self, handle, state, metrics, parameters):
        handle.finish(state, metrics, parameters)


HANDLERS = {MLflowHandler.name: MLflowHandler()}


def _handler(name):
    handler = HANDLERS.get(name)
    if handler is None:
        raise LookupError(
            f'No handler for plugin {name!r}; registered: {sorted(HANDLERS)}.'
        )
    return handler


def _failure(error):
    if isinstance(error, LookupError):
        return str(error.args[0]) if error.args else str(error)
    return f'{type(error).__name__}: {error}'


def _ordered(payload):
    # Stock's dispatcher ran handlers sorted by name.
    return sorted(payload.items())


def start(payload, run, output_directory=OUTPUT_DIRECTORY):
    """The start hook: open every bound plugin's run. A plugin that fails is
    recorded as ``PLUGIN_FAILED`` and the pipeline run proceeds, as stock's
    run creation continued past a failing plugin. Writes the
    ``plugins_output`` map for the hook's output parameter."""
    outputs = {}
    for name, config in _ordered(payload):
        try:
            handler = _handler(name)
            entries = handler.run_start(config, run)
            outputs[name] = {
                'entries': {
                    key: (
                        {'value': value, 'renderType': 'URL'}
                        if key in handler.url_entries
                        else {'value': value}
                    )
                    for key, value in entries.items()
                },
                'state': 'PLUGIN_SUCCEEDED',
                'stateMessage': '',
            }
            log.info('Plugin %s started: %s', name, entries)
        except Exception as error:  # noqa: BLE001
            log.error('Plugin %s failed to start: %s', name, error)
            outputs[name] = {
                'entries': {},
                'state': 'PLUGIN_FAILED',
                'stateMessage': _failure(error),
            }
    directory = Path(output_directory)
    directory.mkdir(parents=True, exist_ok=True)
    (directory / OUTPUT_PARAMETER).write_text(json.dumps(outputs))
    return outputs


def exit_hook(payload, run, status):
    """The exit hook: close every bound plugin's run with the workflow's
    status. Failures are logged, as stock logged run-end errors."""
    for name, config in _ordered(payload):
        try:
            _handler(name).run_end(config, run, status)
        except Exception as error:  # noqa: BLE001
            log.error('Plugin %s failed to finish the run: %s', name, error)


def task_start(payload, task_name):
    """Start every bound plugin's task hook around the user function; returns
    the handles of those that started.

    Non-fatal like stock: a plugin
    failure is logged and the task still runs.
    """
    handles = {}
    for name, config in _ordered(payload):
        try:
            handles[name] = _handler(name).task_start(
                config, task_name, os.environ['KFP_ARGO_RUN_UID']
            )
        except Exception as error:  # noqa: BLE001
            log.error('Plugin %s failed to start the task: %s', name, error)
    return handles


def task_end(handles, state, metrics=None, parameters=None):
    """Finish the task hooks that started, as stock's dispatcher skipped
    handlers whose start had failed."""
    for name, handle in handles.items():
        try:
            _handler(name).task_end(handle, state, metrics, parameters)
        except Exception as error:  # noqa: BLE001
            log.error('Plugin %s failed to finish the task: %s', name, error)


def main(argv=None):
    """Entry point of the compiled hook templates: ``start`` or ``exit STATUS``."""
    logging.basicConfig(level=logging.INFO)
    argv = sys.argv[1:] if argv is None else argv
    payload = configuration()
    if payload is None:
        raise SystemExit('KFP_PLUGINS is empty; the hook has nothing to do.')
    run = {
        'uid': os.environ['KFP_ARGO_RUN_UID'],
        'namespace': os.environ['KFP_ARGO_NAMESPACE'],
        'display_name': os.environ.get('KFP_RUN_DISPLAY_NAME')
        or os.environ.get('KFP_ARGO_WORKFLOW_NAME', ''),
        'pipeline_id': os.environ.get('KFP_PIPELINE_ID', ''),
        'pipeline_version_id': os.environ.get('KFP_PIPELINE_VERSION_ID', ''),
    }
    if argv[:1] == ['start']:
        start(payload, run)
    elif argv[:1] == ['exit']:
        exit_hook(payload, run, argv[1] if len(argv) > 1 else 'Failed')
    else:
        raise SystemExit(f'Unknown plugin hook {argv!r}.')


if __name__ == '__main__':
    main()
