# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Run plugins bound on admission, as stock's API server bound them on run
creation.

Every Workflow created in a pipelines namespace passes through the mutating
admission webhook this module serves. It reads the namespace's ``kfp-launcher``
ConfigMap (``plugins.<name>`` blocks), honours the submitter's
``pipelines.kubeflow.org/plugins-input`` annotation (stock's ``plugins_input``:
per-plugin ``disabled`` and the handler's input keys), and writes the bound
blocks into the ``pipelines.kubeflow.org/plugins`` annotation the compiled pod
patch reads, the two Argo hooks that run the run half, and the hook templates
themselves, inline. No submitter can skip it and no WorkflowTemplate has to be
installed: ``argo submit`` of a compiled package gets the same plugins the SDK
and the UI get.

``SUBMITTERS`` is the registry, one per runtime handler in
``kfp/dsl/argo_plugins.py``; the hook pods run that module, embedded in the
template command exactly as the bridge embeds the runtime.
"""

import base64
import copy
import json
import logging
import os
import zlib
from pathlib import Path

from .store import ApiError

log = logging.getLogger('kfp-apiserver.plugins')

LAUNCHER = 'kfp-launcher'
KEY_PREFIX = 'plugins.'
ANNOTATION = 'pipelines.kubeflow.org/plugins'
INPUT_ANNOTATION = 'pipelines.kubeflow.org/plugins-input'
# Marks the hook templates so run and task listings skip their nodes.
STEP_ANNOTATION = 'pipelines.kubeflow.org/plugin-step'
START_HOOK = 'kfp-plugins-start'
EXIT_HOOK = 'exit'
START_TEMPLATE = 'kfp-plugins-start'
EXIT_TEMPLATE = 'kfp-plugins-exit'
CREDENTIAL_SECRET = 'kfp-mlflow-credentials'
OUTPUT_DIRECTORY = '/tmp/kfp_plugins'
OUTPUT_PARAMETER = 'plugins-output'
ENV = 'KFP_PLUGINS'
# The PVC helper uses the same image, so clusters already have it.
IMAGE = 'python:3.11'
AUTH_TYPES = ('kubernetes', 'bearer', 'basic-auth', 'none')
WEBHOOK_PATH = '/webhooks/workflows'


def _invalid(message):
    return ApiError(400, 'Invalid', message)


# -- the registry


class Submitter:
    """The submission half of a plugin: validates ``plugins_input[name]`` and
    turns the namespace's block into the payload the runtime handler reads.
    ``bind`` returns that payload; its optional ``env`` list is applied to
    every pod of the run (credential references, typically)."""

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
                        'name': CREDENTIAL_SECRET,
                        'key': reference[key],
                    }
                },
            }
        )
    return env


def namespace_configs(data):
    """The ``plugins.<name>`` blocks of a launcher ConfigMap's ``data``."""
    configs = {}
    for key, text in sorted((data or {}).items()):
        if not key.startswith(KEY_PREFIX) or not text:
            continue
        name = key[len(KEY_PREFIX) :]
        if name not in SUBMITTERS:
            raise _invalid(
                f'{LAUNCHER}/{key} names a plugin with no handler in this '
                f'deployment (no handler for plugin {name!r}); registered: '
                f'{sorted(SUBMITTERS)}.'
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
    if plugins_input is None:
        return {}
    if not isinstance(plugins_input, dict):
        raise _invalid('plugins_input must be an object keyed by plugin name.')
    requested = {}
    for name, value in plugins_input.items():
        if name not in SUBMITTERS:
            raise _invalid(
                f'plugins_input names a plugin with no handler in this '
                f'deployment (no handler for plugin {name!r}); registered: '
                f'{sorted(SUBMITTERS)}.'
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


def bind_plugins(data, plugins_input, namespace):
    """The bound blocks keyed by plugin name, or an empty dict when the run
    uses no plugin: every plugin configured for the namespace, unless its
    input disables it, in name order."""
    requested = requested_inputs(plugins_input)
    configs = namespace_configs(data)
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
                log.warning(
                    'env var %r from plugin %r is already set by plugin %r; '
                    'dropping the duplicate',
                    entry['name'],
                    name,
                    seen[entry['name']],
                )
                continue
            seen[entry['name']] = name
            env.append(entry)
        if 'env' in bound or env:
            bound['env'] = env
        payload[name] = bound
    return payload


# -- the hook templates


def runtime_locations():
    """Where ``kfp/dsl/argo_plugins.py`` may be: ``KFP_PLUGIN_RUNTIME``, the
    copy next to this module in the image, or the checkout's SDK."""
    here = Path(__file__).resolve()
    override = os.environ.get('KFP_PLUGIN_RUNTIME')
    candidates = [Path(override)] if override else []
    candidates.append(here.with_name('argo_plugins_runtime.py'))
    if len(here.parents) > 3:
        candidates.append(
            here.parents[3]
            / 'sdk'
            / 'python'
            / 'kfp'
            / 'dsl'
            / 'argo_plugins.py'
        )
    return candidates


def runtime_source():
    """``kfp/dsl/argo_plugins.py``: copied next to this module in the image,
    read from the checkout otherwise (``KFP_PLUGIN_RUNTIME`` overrides)."""
    for path in runtime_locations():
        if path.is_file():
            return path.read_bytes()
    raise FileNotFoundError(
        'the plugin runtime module (kfp/dsl/argo_plugins.py) was not found; '
        'set KFP_PLUGIN_RUNTIME'
    )


def _bootstrap():
    encoded = base64.b64encode(zlib.compress(runtime_source())).decode('ascii')
    return (
        'import base64,zlib;exec(compile(zlib.decompress(base64.b64decode('
        + repr(encoded)
        + ")), '<kfp-plugins>', 'exec'))"
    )


def _label(key):
    return '{{=fromJSON(workflow.labels.json)[' + json.dumps(key) + "] ?? ''}}"


def hook_templates():
    """The start and exit hook pods, running the runtime module standalone."""
    bootstrap = _bootstrap()
    env = [
        {'name': 'KFP_ARGO_RUN_UID', 'value': '{{workflow.uid}}'},
        {'name': 'KFP_ARGO_WORKFLOW_NAME', 'value': '{{workflow.name}}'},
        {'name': 'KFP_ARGO_NAMESPACE', 'value': '{{workflow.namespace}}'},
        {
            'name': 'KFP_RUN_DISPLAY_NAME',
            'value': '{{=fromJSON(workflow.annotations.json)'
            "['pipelines.kubeflow.org/display-name'] ?? workflow.name}}",
        },
        {
            'name': 'KFP_PIPELINE_ID',
            'value': _label('pipelines.kubeflow.org/pipeline'),
        },
        {
            'name': 'KFP_PIPELINE_VERSION_ID',
            'value': _label('pipelines.kubeflow.org/version-id'),
        },
    ]

    def template(name, arguments, outputs=None):
        result = {
            'name': name,
            'metadata': {'annotations': {STEP_ANNOTATION: 'true'}},
            # The workspace patch reads this input on every pod; hooks mount nothing.
            'inputs': {
                'parameters': [
                    {'name': 'kfp-workspace-strings', 'default': '[]'}
                ]
            },
            'container': {
                'image': IMAGE,
                'command': ['python', '-c', bootstrap, *arguments],
                'env': env,
            },
        }
        if outputs:
            result['outputs'] = {'parameters': outputs}
        return result

    return [
        template(
            START_TEMPLATE,
            ['start'],
            [
                {
                    'name': OUTPUT_PARAMETER,
                    'valueFrom': {
                        'path': f'{OUTPUT_DIRECTORY}/{OUTPUT_PARAMETER}'
                    },
                }
            ],
        ),
        template(EXIT_TEMPLATE, ['exit', '{{workflow.status}}']),
    ]


def hooks():
    """``spec.hooks`` running the inline templates."""
    return {
        START_HOOK: {
            'expression': 'workflow.status == "Running"',
            'template': START_TEMPLATE,
        },
        EXIT_HOOK: {'template': EXIT_TEMPLATE},
    }


# -- the admission webhook


class Webhook:
    """Mutating admission for Workflow creation in pipelines namespaces."""

    def __init__(self, kubernetes):
        self.kubernetes = kubernetes
        self._templates = None

    def templates(self):
        if self._templates is None:
            self._templates = hook_templates()
        return copy.deepcopy(self._templates)

    def admit(self, review):
        request = (review or {}).get('request') or {}
        uid = request.get('uid', '')
        try:
            if (review or {}).get('kind') != 'AdmissionReview':
                raise ApiError(
                    400, 'BadRequest', 'the body must be an AdmissionReview'
                )
            workflow = request.get('object') or {}
            if workflow.get('kind') != 'Workflow':
                return self._response(uid)
            namespace = request.get('namespace') or workflow.get(
                'metadata', {}
            ).get('namespace')
            patched, warnings = self.mutate(namespace, workflow)
            return self._response(uid, patch(workflow, patched), warnings)
        except ApiError as error:
            return {
                'apiVersion': 'admission.k8s.io/v1',
                'kind': 'AdmissionReview',
                'response': {
                    'uid': uid,
                    'allowed': False,
                    'status': {
                        'code': error.code,
                        'reason': error.reason,
                        'message': error.message,
                    },
                },
            }

    def mutate(self, namespace, workflow):
        """The workflow as it should be stored, and admission warnings."""
        result = copy.deepcopy(workflow)
        metadata = result.setdefault('metadata', {})
        annotations = metadata.setdefault('annotations', {}) or {}
        metadata['annotations'] = annotations
        spec = result.setdefault('spec', {})
        plugins_input = None
        if annotations.get(INPUT_ANNOTATION):
            try:
                plugins_input = json.loads(annotations[INPUT_ANNOTATION])
            except ValueError as error:
                raise _invalid(
                    f'{INPUT_ANNOTATION} is not JSON: {error}'
                ) from error
        config_map = self.kubernetes.get_config_map(namespace, LAUNCHER)
        payload = bind_plugins(
            (config_map or {}).get('data'), plugins_input, namespace
        )
        # The bound annotation is the server's: a submitter cannot assert it.
        annotations.pop(ANNOTATION, None)
        if not payload:
            return result, []
        if spec.get('workflowTemplateRef'):
            raise _invalid(
                f'namespace {namespace!r} configures run plugins, which need '
                'an inline workflow spec; this workflow uses '
                'workflowTemplateRef. Submit the compiled spec inline or '
                f'disable the plugins with {INPUT_ANNOTATION}.'
            )
        annotations[ANNOTATION] = json.dumps(payload)
        templates = spec.setdefault('templates', [])
        ours = {START_TEMPLATE, EXIT_TEMPLATE}
        taken = [t.get('name') for t in templates if t.get('name') in ours]
        if taken:
            raise _invalid(
                f'template names {sorted(ours)} are reserved for the plugin '
                f'hooks; this workflow defines {sorted(taken)}.'
            )
        templates.extend(self.templates())
        spec['hooks'] = {**(spec.get('hooks') or {}), **hooks()}
        warnings = []
        if ENV not in str(spec.get('podSpecPatch', '')):
            warnings.append(
                'this pipeline was compiled without plugin support; its '
                'tasks will not be tracked by run plugins until it is '
                'recompiled'
            )
        return result, warnings

    @staticmethod
    def _response(uid, operations=None, warnings=None):
        response = {'uid': uid, 'allowed': True}
        if operations:
            response['patchType'] = 'JSONPatch'
            response['patch'] = base64.b64encode(
                json.dumps(operations).encode()
            ).decode('ascii')
        if warnings:
            response['warnings'] = warnings
        return {
            'apiVersion': 'admission.k8s.io/v1',
            'kind': 'AdmissionReview',
            'response': response,
        }


def patch(before, after):
    """JSON Patch operations replacing the top-level sections that changed:
    metadata.annotations, spec.hooks and spec.templates."""
    operations = []
    for section, key in (
        ('metadata', 'annotations'),
        ('spec', 'hooks'),
        ('spec', 'templates'),
    ):
        old = (before.get(section) or {}).get(key)
        new = (after.get(section) or {}).get(key)
        if (old or None) == (new or None):
            continue
        if section not in before:
            operations.append({'op': 'add', 'path': f'/{section}', 'value': {}})
        if new is None:
            operations.append({'op': 'remove', 'path': f'/{section}/{key}'})
        else:
            operations.append(
                {'op': 'add', 'path': f'/{section}/{key}', 'value': new}
            )
    return operations
