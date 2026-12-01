# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Run and task plugin hooks for native execution, standard library only.

Stock KFP's API server opened an MLflow parent run when a run was created and
closed it when the run ended; its launcher opened a nested run around every
task, injected ``MLFLOW_*`` variables into the user container and logged the
task's status, parameters and scalar metrics. Here the same three jobs are done
by two Argo workflow hooks (``start`` and ``exit``, pods running this module)
and by the embedded bridge around the user function. The resolved plugin
configuration travels on the workflow annotation ``pipelines.kubeflow.org/plugins``
and reaches every pod as the ``KFP_PLUGINS`` environment variable.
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
OUTPUTS = ('experiment_id', 'experiment_name', 'root_run_id', 'run_url')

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
                'GET', 'experiments/get-by-name', query={'experiment_name': name}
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
                'tags': [{'key': k, 'value': v} for k, v in (tags or {}).items()],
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
    """The MLflow plugin block from the annotation payload, or None when the
    run does not use the plugin."""
    text = os.environ.get(ENV, '') if text is None else text
    if not text:
        return None
    payload = json.loads(text)
    mlflow = payload.get('mlflow')
    return mlflow or None


def client(config):
    settings = config.get('settings') or {}
    auth = settings.get('authType') or 'kubernetes'
    headers = {}
    if auth == 'kubernetes':
        headers['Authorization'] = 'Bearer ' + Path(
            os.environ.get('KFP_SERVICE_ACCOUNT_TOKEN', SERVICE_ACCOUNT_TOKEN)
        ).read_text().strip()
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
        headers['Authorization'] = 'Basic ' + base64.b64encode(
            credentials.encode()
        ).decode()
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
    """What stock injected into the user container when
    ``injectUserEnvVars`` was set."""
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


def start(config, run, output_directory=OUTPUT_DIRECTORY):
    """Open the parent MLflow run for a pipeline run; writes the four stock
    ``plugins_output`` entries as files for the hook's output parameters."""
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
    outputs = {
        'experiment_id': experiment_id,
        'experiment_name': experiment_name,
        'root_run_id': run_id,
        'run_url': run_url(config, experiment_id, run_id),
    }
    directory = Path(output_directory)
    directory.mkdir(parents=True, exist_ok=True)
    for key, value in outputs.items():
        (directory / key).write_text(value)
    return outputs


def exit_hook(config, run, status):
    """Mark the parent run terminal and close any task run left open, as
    stock's run-end hook did."""
    api = client(config)
    experiment_id, _ = ensure_experiment(api, config)
    parent = api.run_by_tag(experiment_id, TAG_RUN_ID, run['uid'])
    if parent is None:
        log.warning('No MLflow parent run for %s; nothing to close.', run['uid'])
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
            parent = self.api.run_by_tag(self.experiment_id, TAG_RUN_ID, run_uid)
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


def task_start(config, task_name):
    """Non-fatal like stock: a plugin failure is logged, the task still runs."""
    try:
        return TaskRun(config, os.environ['KFP_ARGO_RUN_UID'], task_name)
    except Exception as error:  # noqa: BLE001
        log.error('MLflow task plugin failed to start: %s', error)
        return None


def task_end(task_run, state, metrics=None, parameters=None):
    if task_run is None:
        return
    try:
        task_run.finish(state, metrics, parameters)
    except Exception as error:  # noqa: BLE001
        log.error('MLflow task plugin failed to finish: %s', error)


def main(argv=None):
    """Entry point of the compiled hook templates: ``start`` or ``exit STATUS``."""
    logging.basicConfig(level=logging.INFO)
    argv = sys.argv[1:] if argv is None else argv
    config = configuration()
    if config is None:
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
        # A plugin that cannot open the run fails the run, as stock's run
        # creation failed when the plugin could not be resolved.
        outputs = start(config, run)
        log.info('Opened MLflow run %s', outputs['run_url'])
    elif argv[:1] == ['exit']:
        # Stock logged run-end plugin errors without failing the run; an
        # exit hook that failed would mark the whole workflow failed.
        try:
            exit_hook(config, run, argv[1] if len(argv) > 1 else 'Failed')
        except Exception as error:  # noqa: BLE001
            log.error('MLflow run-end plugin failed: %s', error)
    else:
        raise SystemExit(f'Unknown plugin hook {argv!r}.')


if __name__ == '__main__':
    main()
