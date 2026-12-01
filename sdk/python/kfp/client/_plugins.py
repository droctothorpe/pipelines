# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Bind a run's plugin configuration at submission, as stock's API server did.

Stock resolved the MLflow plugin from its own config plus the namespace's
``kfp-launcher`` ConfigMap (key ``plugins.mlflow``) when a run was created,
enabled unless ``plugins_input.mlflow.disabled`` said otherwise. Here the
namespace ConfigMap is the only source. The resolved configuration becomes the
``pipelines.kubeflow.org/plugins`` annotation the compiled pod patch reads, and
two Argo hooks run the shared ``kfp-plugins`` templates for the parent run.
"""

import json
import warnings

from kfp.compiler import argo_plugins as compiled
from kfp.dsl import argo_plugins as runtime
from kfp.server_api import ApiException

LAUNCHER = 'kfp-launcher'
KEY = 'plugins.mlflow'
ANNOTATION = runtime.ANNOTATION
AUTH_TYPES = ('kubernetes', 'bearer', 'basic-auth', 'none')
INPUT_KEYS = ('experiment_name', 'experiment_id', 'disabled')


def _invalid(message):
    return ApiException(status=400, reason=message)


def namespace_config(get_config_map):
    """The ``plugins.mlflow`` block of the namespace's launcher ConfigMap, or
    None when the plugin is not configured there."""
    try:
        config = get_config_map(LAUNCHER)
    except ApiException as error:
        if error.status != 404:
            raise
        return None
    text = (config.get('data') or {}).get(KEY)
    if not text:
        return None
    try:
        parsed = json.loads(text)
    except ValueError as error:
        raise _invalid(f'{LAUNCHER}/{KEY} is not JSON: {error}') from error
    if not isinstance(parsed, dict) or not isinstance(
        parsed.get('endpoint'), str
    ):
        raise _invalid(
            f'{LAUNCHER}/{KEY} must be an object with an "endpoint"; '
            'the native stack has no API-server config to fall back on.'
        )
    return parsed


def mlflow_input(plugins_input):
    value = (plugins_input or {}).get('mlflow') or {}
    if not isinstance(value, dict):
        raise _invalid('plugins_input.mlflow must be an object.')
    unknown = set(value) - set(INPUT_KEYS)
    if unknown:
        raise _invalid(
            f'Unsupported plugins_input.mlflow keys: {sorted(unknown)}'
        )
    for key in ('experiment_name', 'experiment_id'):
        if key in value and not isinstance(value[key], str):
            raise _invalid(f'plugins_input.mlflow.{key} must be a string.')
    return value


def credential_env(settings):
    """Env entries reading stock's fixed ``kfp-mlflow-credentials`` Secret,
    the keys named by ``credentialSecretRef``."""
    auth = settings['authType']
    reference = settings.get('credentialSecretRef') or {}
    needed = {
        'bearer': [('MLFLOW_TRACKING_TOKEN', 'tokenKey')],
        'basic-auth': [
            ('MLFLOW_TRACKING_USERNAME', 'usernameKey'),
            ('MLFLOW_TRACKING_PASSWORD', 'passwordKey'),
        ],
    }.get(auth, [])
    env = []
    for name, key in needed:
        if not reference.get(key):
            raise _invalid(
                f'credentialSecretRef.{key} is required for auth type {auth!r}.'
            )
        env.append(
            {
                'name': name,
                'valueFrom': {
                    'secretKeyRef': {
                        'name': runtime.CREDENTIAL_SECRET,
                        'key': reference[key],
                    }
                },
            }
        )
    return env


def bind_plugins(get_config_map, plugins_input, namespace):
    """Annotations and hooks for a submission, or two empty dicts when the
    run uses no plugin."""
    requested = mlflow_input(plugins_input)
    if requested.get('disabled'):
        return {}, {}
    config = namespace_config(get_config_map)
    if config is None:
        if requested:
            raise _invalid(
                f'The MLflow plugin is not configured for namespace {namespace!r}: '
                f'add {KEY} to its {LAUNCHER} ConfigMap.'
            )
        return {}, {}
    settings = dict(config.get('settings') or {})
    settings.setdefault('authType', 'kubernetes')
    if settings['authType'] not in AUTH_TYPES:
        raise _invalid(f'Unsupported MLflow auth type {settings["authType"]!r}.')
    if settings.get('workspacesEnabled') is None:
        settings['workspacesEnabled'] = settings['authType'] == 'kubernetes'
    if settings['workspacesEnabled']:
        settings['workspace'] = namespace
    payload = {
        'endpoint': config['endpoint'],
        'settings': settings,
        'env': credential_env(settings),
    }
    for key in ('timeout', 'tls'):
        if config.get(key):
            payload[key] = config[key]
    for key in ('experiment_name', 'experiment_id'):
        if requested.get(key):
            payload[key] = requested[key]
    return {ANNOTATION: json.dumps({'mlflow': payload})}, compiled.hooks()


def warn_if_tasks_untracked(spec, display_name):
    """A pipeline compiled before the pod patch existed still gets its parent
    run; its tasks cannot report nested runs until it is recompiled."""
    if runtime.ENV not in str(spec.get('podSpecPatch', '')):
        warnings.warn(
            f'Pipeline for {display_name!r} was compiled without plugin support; '
            'its tasks will not be tracked in MLflow until it is recompiled.',
            stacklevel=3,
        )


def plugins_output(resource, models):
    """Stock's ``plugins_output`` from the start hook's node, for runs that
    carry the plugin annotation."""
    annotations = resource.get('metadata', {}).get('annotations', {})
    if ANNOTATION not in annotations:
        return None
    nodes = (resource.get('status') or {}).get('nodes') or {}
    hook = next(
        (
            node
            for node in nodes.values()
            if node.get('name', '').endswith('.hooks.' + runtime.START_HOOK)
        ),
        None,
    )
    state = {
        'Succeeded': 'PLUGIN_SUCCEEDED',
        'Failed': 'PLUGIN_FAILED',
        'Error': 'PLUGIN_FAILED',
    }.get((hook or {}).get('phase'), 'PLUGIN_RUNNING')
    entries = {}
    for parameter in ((hook or {}).get('outputs') or {}).get('parameters', []):
        if parameter['name'] in runtime.OUTPUTS and parameter.get('value'):
            entries[parameter['name']] = models.V2MetadataValue(
                value=parameter['value'],
                render_type='URL' if parameter['name'] == 'run_url' else None,
            )
    return {
        'mlflow': models.V2PluginOutput(
            entries=entries,
            state=state,
            state_message=(hook or {}).get('message') or '',
        )
    }
