# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Compiled support for run plugins (stock's ``plugins_input``): the pod patch
that hands a run's plugin configuration to its pods, and the two hook templates
the deployment installs once per namespace as the ``kfp-plugins``
WorkflowTemplate.

Nothing here decides which plugins a run uses. The client or UI resolves
the namespace's ``kfp-launcher`` ConfigMap at submission and, when any
registered plugin is configured, sets the ``pipelines.kubeflow.org/plugins``
annotation (bound blocks keyed by plugin name) and Argo workflow hooks
referencing the shared templates; one hook pod dispatches to every bound
plugin. A run without the annotation gets no hook nodes and an empty patch.
"""

import base64
import json
import zlib
from pathlib import Path

from kfp.compiler import argo_workspace
from kfp.dsl import argo_plugins as runtime

ANNOTATION = runtime.ANNOTATION
STEP_ANNOTATION = runtime.STEP_ANNOTATION
START_TEMPLATE = runtime.START_TEMPLATE
EXIT_TEMPLATE = runtime.EXIT_TEMPLATE
# The shared WorkflowTemplate holding the hook templates in each namespace.
HOOKS_TEMPLATE = 'kfp-plugins'
# The PVC helper uses the same image, so clusters already have it.
IMAGE = 'python:3.11'
ANNOTATIONS = 'fromJSON(workflow.annotations.json)'
LABELS = 'fromJSON(workflow.labels.json)'


def _bootstrap():
    source = Path(runtime.__file__).read_bytes()
    encoded = base64.b64encode(zlib.compress(source)).decode('ascii')
    return (
        'import base64,zlib;exec(compile(zlib.decompress(base64.b64decode('
        + repr(encoded)
        + ")), '<kfp-plugins>', 'exec'))"
    )


def _label(key):
    return '{{=' + LABELS + '[' + json.dumps(key) + "] ?? ''}}"


def hook_templates():
    """The start and exit hook pods, running the runtime module standalone."""
    bootstrap = _bootstrap()
    env = [
        {'name': 'KFP_ARGO_RUN_UID', 'value': '{{workflow.uid}}'},
        {'name': 'KFP_ARGO_WORKFLOW_NAME', 'value': '{{workflow.name}}'},
        {'name': 'KFP_ARGO_NAMESPACE', 'value': '{{workflow.namespace}}'},
        {
            'name': 'KFP_RUN_DISPLAY_NAME',
            'value': '{{='
            + ANNOTATIONS
            + "['pipelines.kubeflow.org/display-name'] ?? workflow.name}}",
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
                    'name': runtime.OUTPUT_PARAMETER,
                    'valueFrom': {
                        'path': f'{runtime.OUTPUT_DIRECTORY}/{runtime.OUTPUT_PARAMETER}'
                    },
                }
            ],
        ),
        template(EXIT_TEMPLATE, ['exit', '{{workflow.status}}']),
    ]


def hooks():
    """What a submission sets on ``spec.hooks`` to run the shared templates."""
    return {
        runtime.START_HOOK: {
            'expression': 'workflow.status == "Running"',
            'templateRef': {'name': HOOKS_TEMPLATE, 'template': START_TEMPLATE},
        },
        runtime.EXIT_HOOK: {
            'templateRef': {'name': HOOKS_TEMPLATE, 'template': EXIT_TEMPLATE}
        },
    }


def workflow_template(namespace):
    """The ``kfp-plugins`` WorkflowTemplate a deployment installs."""
    return {
        'apiVersion': 'argoproj.io/v1alpha1',
        'kind': 'WorkflowTemplate',
        'metadata': {
            'name': HOOKS_TEMPLATE,
            'namespace': namespace,
            'labels': {'pipelines.kubeflow.org/resource': 'plugins'},
        },
        'spec': {'templates': hook_templates()},
    }


# The plugin configuration and the env entries the submission bound for every
# plugin, or nothing when the run carries no plugin annotation.
_PLUGIN_ANNOTATION = ANNOTATIONS + '[' + json.dumps(ANNOTATION) + ']'
_PLUGIN_ENV = (
    '('
    + json.dumps(ANNOTATION)
    + ' in '
    + ANNOTATIONS
    + ' ? concat([sprig.dict("name", "KFP_PLUGINS", "value", '
    + _PLUGIN_ANNOTATION
    + ')], flatten(map(values(fromJSON('
    + _PLUGIN_ANNOTATION
    + ')), {#.env ?? []}))) : [])'
)


def pod_patch(workspace=False):
    """The workflow-level pod patch: plugin env on the main container, plus
    the workspace volume and mount when the pipeline declares one.

    Argo applies this before template-level patches, so dynamic resource and
    staging patches are preserved.
    """
    main = ['"name", "main"', '"env", ' + _PLUGIN_ENV]
    if not workspace:
        return (
            '{{=toJson(sprig.dict("containers", [sprig.dict('
            + ', '.join(main)
            + ')]))}}'
        )
    mounted = 'sprig.dict("volumes", ' + argo_workspace.VOLUMES
    mounted += ', "containers", [sprig.dict('
    mounted += ', '.join(main + ['"volumeMounts", ' + argo_workspace.MOUNTS])
    mounted += ')])'
    plain = 'sprig.dict("containers", [sprig.dict(' + ', '.join(main) + ')])'
    return (
        '{{=toJson('
        + argo_workspace.USES_WORKSPACE
        + ' ? '
        + mounted
        + ' : '
        + plain
        + ')}}'
    )
