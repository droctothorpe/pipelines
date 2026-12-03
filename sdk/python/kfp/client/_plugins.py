# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""The client's half of run plugins: it hands stock's ``plugins_input`` to the
deployment and reads stock's ``plugins_output`` back.

Stock's API server bound a namespace's plugins into every run it created.
Natively that binding is the admission webhook of ``kfp-apiserver``
(``samples/argo-native/apiserver/plugins.py``), which every Workflow created in
a pipelines namespace passes through, so the client only records what the
caller asked for in the ``pipelines.kubeflow.org/plugins-input`` annotation; the
webhook validates it, resolves the ``kfp-launcher`` ConfigMap and writes the
bound ``pipelines.kubeflow.org/plugins`` annotation and the hooks.
"""

import json

from kfp.dsl import argo_plugins as runtime
from kfp.server_api import ApiException

ANNOTATION = runtime.ANNOTATION
INPUT_ANNOTATION = 'pipelines.kubeflow.org/plugins-input'


def plugins_input_annotation(plugins_input):
    """The annotation carrying ``plugins_input`` to the webhook; empty when
    nothing was asked."""
    if not plugins_input:
        return {}
    if not isinstance(plugins_input, dict) or not all(
        isinstance(value, dict) for value in plugins_input.values()
    ):
        raise ApiException(
            status=400,
            reason='plugins_input must map plugin names to objects.',
        )
    return {INPUT_ANNOTATION: json.dumps(plugins_input)}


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
