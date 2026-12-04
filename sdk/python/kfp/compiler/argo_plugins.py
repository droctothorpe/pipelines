# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Compiled support for run plugins (stock's ``plugins_input``): the pod patch
that hands a run's plugin configuration to its pods.

Nothing here decides which plugins a run uses. The deployment's admission
webhook (``samples/argo-native/apiserver/plugins.py``) binds the namespace's
``kfp-launcher`` configuration into the ``pipelines.kubeflow.org/plugins``
annotation of every Workflow created there and adds the hook templates that run
``kfp/dsl/argo_plugins.py`` for the run half; this patch turns the annotation
into ``KFP_PLUGINS`` plus every plugin's credential env on every pod. A run
without the annotation gets an empty patch.
"""

import json

from kfp.compiler import argo_workspace
from kfp.dsl import argo_plugins as runtime

ANNOTATION = runtime.ANNOTATION
ANNOTATIONS = 'fromJSON(workflow.annotations.json)'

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
