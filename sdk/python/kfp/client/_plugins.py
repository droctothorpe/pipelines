# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Bind a run's plugins at submission, as stock's API server did.

Stock's run dispatcher walked its registered handlers in name order: each
resolved its block from the namespace's ``kfp-launcher`` ConfigMap (key
``plugins.<name>``), was enabled unless ``plugins_input[name].disabled`` said
otherwise, and could inject credential env into the run. Here the ConfigMap is
the only source, ``SUBMITTERS`` is the registry (one per runtime handler in
``kfp/dsl/argo_plugins.py``), the bound blocks become the
``pipelines.kubeflow.org/plugins`` annotation the compiled pod patch reads, and
two Argo hooks run the shared ``kfp-plugins`` templates for the run half.
"""

import json
import warnings

from kfp.compiler import argo_plugins as compiled
from kfp.dsl import argo_plugins as runtime
from kfp.server_api import ApiException

LAUNCHER = 'kfp-launcher'
KEY_PREFIX = 'plugins.'
ANNOTATION = runtime.ANNOTATION
AUTH_TYPES = ('kubernetes', 'bearer', 'basic-auth', 'none')


def _invalid(message):
    return ApiException(status=400, reason=message)


class Submitter:
    """The submission half of a plugin: validates ``plugins_input[name]`` and
    turns the namespace's block into the payload the runtime handler reads.
    ``bind`` returns that payload; its optional ``env`` list is applied to
    every pod of the run (credential references, typically).
    """

    name = ''
    input_keys = ()

    def bind(self, config, requested, namespace):
        return dict(config)


class MLflowSubmitter(Submitter):
    name = 'mlflow'
    input_keys = ('experiment_name', 'experiment_id')

    def bind(self, config, requested, namespace):
        if not isinstance(config.get('endpoint'), str):
            raise _invalid(
                f'{LAUNCHER}/{KEY_PREFIX}mlflow must have an "endpoint"; '
                'the native stack has no API-server config to fall back on.'
            )
        settings = dict(config.get('settings') or {})
        settings.setdefault('authType', 'kubernetes')
        if settings['authType'] not in AUTH_TYPES:
            raise _invalid(
                f'Unsupported MLflow auth type {settings["authType"]!r}.'
            )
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
        for key in self.input_keys:
            if key in requested and not isinstance(requested[key], str):
                raise _invalid(f'plugins_input.mlflow.{key} must be a string.')
            if requested.get(key):
                payload[key] = requested[key]
        return payload


SUBMITTERS = {MLflowSubmitter.name: MLflowSubmitter()}


def credential_env(settings):
    """Env entries reading stock's fixed ``kfp-mlflow-credentials`` Secret, the
    keys named by ``credentialSecretRef``."""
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


def namespace_configs(get_config_map):
    """The ``plugins.<name>`` blocks of the namespace's launcher ConfigMap."""
    try:
        config = get_config_map(LAUNCHER)
    except ApiException as error:
        if error.status != 404:
            raise
        return {}
    configs = {}
    for key, text in sorted((config.get('data') or {}).items()):
        if not key.startswith(KEY_PREFIX) or not text:
            continue
        name = key[len(KEY_PREFIX) :]
        if name not in SUBMITTERS:
            raise _invalid(
                f'{LAUNCHER}/{key} names a plugin with no handler in this SDK '
                f'(no handler for plugin {name!r}); registered: {sorted(SUBMITTERS)}.'
            )
        try:
            parsed = json.loads(text)
        except ValueError as error:
            raise _invalid(f'{LAUNCHER}/{key} is not JSON: {error}') from error
        if not isinstance(parsed, dict):
            raise _invalid(f'{LAUNCHER}/{key} must be a JSON object.')
        configs[name] = parsed
    return configs


def requested_inputs(plugins_input):
    requested = {}
    for name, value in (plugins_input or {}).items():
        if name not in SUBMITTERS:
            raise _invalid(
                f'plugins_input names a plugin with no handler in this SDK '
                f'(no handler for plugin {name!r}); registered: {sorted(SUBMITTERS)}.'
            )
        if not isinstance(value, dict):
            raise _invalid(f'plugins_input.{name} must be an object.')
        unknown = set(value) - set(SUBMITTERS[name].input_keys) - {'disabled'}
        if unknown:
            raise _invalid(
                f'Unsupported plugins_input.{name} keys: {sorted(unknown)}'
            )
        requested[name] = value
    return requested


def bind_plugins(get_config_map, plugins_input, namespace):
    """Annotations and hooks for a submission, or two empty dicts when the
    run uses no plugin: every plugin configured for the namespace, unless its
    input disables it, in name order."""
    requested = requested_inputs(plugins_input)
    configs = namespace_configs(get_config_map)
    for name in requested:
        if name not in configs and not requested[name].get('disabled'):
            raise _invalid(
                f'plugin {name!r} is not configured for namespace {namespace!r}: '
                f'add {KEY_PREFIX}{name} to its {LAUNCHER} ConfigMap.'
            )
    payload = {}
    seen = {}
    for name, config in configs.items():
        if requested.get(name, {}).get('disabled'):
            continue
        bound = SUBMITTERS[name].bind(
            config, requested.get(name, {}), namespace
        )
        env = []
        for entry in bound.get('env') or []:
            # Stock's dispatcher dropped a later handler's duplicate env var.
            if entry['name'] in seen:
                warnings.warn(
                    f'Env var {entry["name"]!r} from plugin {name!r} is already set '
                    f'by plugin {seen[entry["name"]]!r}; dropping the duplicate.',
                    stacklevel=3,
                )
                continue
            seen[entry['name']] = name
            env.append(entry)
        if 'env' in bound or env:
            bound['env'] = env
        payload[name] = bound
    if not payload:
        return {}, {}
    return {ANNOTATION: json.dumps(payload)}, compiled.hooks()


def warn_if_tasks_untracked(spec, display_name):
    """A pipeline compiled before the pod patch existed still gets its parent
    run; its tasks cannot report nested runs until it is recompiled."""
    if runtime.ENV not in str(spec.get('podSpecPatch', '')):
        warnings.warn(
            f'Pipeline for {display_name!r} was compiled without plugin support; '
            'its tasks will not be tracked by run plugins until it is recompiled.',
            stacklevel=3,
        )


def plugins_output(resource, models):
    """Stock's ``plugins_output`` from the start hook's node, one entry per
    plugin the run bound; running until the hook wrote its output, failed for
    every plugin when the hook pod died before writing it."""
    annotations = resource.get('metadata', {}).get('annotations', {})
    if ANNOTATION not in annotations:
        return None
    names = sorted(json.loads(annotations[ANNOTATION]) or {})
    nodes = (resource.get('status') or {}).get('nodes') or {}
    hook = next(
        (
            node
            for node in nodes.values()
            if node.get('name', '').endswith('.hooks.' + runtime.START_HOOK)
        ),
        {},
    )
    written = next(
        (
            json.loads(parameter['value'])
            for parameter in (hook.get('outputs') or {}).get('parameters', [])
            if parameter['name'] == runtime.OUTPUT_PARAMETER
            and parameter.get('value')
        ),
        None,
    )
    if written is None:
        state = (
            'PLUGIN_FAILED'
            if hook.get('phase') in ('Failed', 'Error')
            else 'PLUGIN_RUNNING'
        )
        written = {
            name: {
                'entries': {},
                'state': state,
                'stateMessage': hook.get('message') or '',
            }
            for name in names
        }
    return {
        name: models.V2PluginOutput(
            entries={
                key: models.V2MetadataValue(
                    value=entry['value'], render_type=entry.get('renderType')
                )
                for key, entry in output.get('entries', {}).items()
            },
            state=output['state'],
            state_message=output.get('stateMessage') or '',
        )
        for name, output in written.items()
    }
