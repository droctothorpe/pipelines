# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""The client's half of run plugins: ``plugins_input`` travels to the
deployment's admission webhook as an annotation and ``plugins_output`` is read
back from the start hook."""

import json

import pytest

from kfp.client import _plugins
from kfp.server_api import ApiException, models


def test_plugins_input_travels_as_an_annotation_for_the_webhook():
    assert _plugins.plugins_input_annotation(None) == {}
    assert _plugins.plugins_input_annotation({}) == {}
    annotation = _plugins.plugins_input_annotation(
        {'mlflow': {'experiment_name': 'models'}}
    )
    assert annotation == {
        'pipelines.kubeflow.org/plugins-input': json.dumps(
            {'mlflow': {'experiment_name': 'models'}}
        )
    }
    # Names, keys and configuration are the webhook's to judge; only the
    # shape is checked here.
    with pytest.raises(ApiException, match='map plugin names to objects'):
        _plugins.plugins_input_annotation({'mlflow': 3})


def hook_node(**node):
    return {
        'metadata': {
            'annotations': {_plugins.ANNOTATION: '{"echo": {}, "mlflow": {}}'}
        },
        'status': {
            'nodes': {
                'root': {'name': 'wf', 'phase': 'Running'},
                'hook': {'name': 'wf.hooks.kfp-plugins-start', **node},
            }
        },
    }


def test_plugins_output_reads_each_plugin_from_the_start_hook():
    written = {
        'echo': {
            'entries': {'link': {'value': 'http://e/1', 'renderType': 'URL'}},
            'state': 'PLUGIN_SUCCEEDED',
            'stateMessage': '',
        },
        'mlflow': {
            'entries': {},
            'state': 'PLUGIN_FAILED',
            'stateMessage': 'down',
        },
    }
    resource = hook_node(
        phase='Succeeded',
        outputs={
            'parameters': [
                {'name': 'plugins-output', 'value': json.dumps(written)}
            ]
        },
    )
    output = _plugins.plugins_output(resource, models)
    assert set(output) == {'echo', 'mlflow'}
    assert output['echo'].state == 'PLUGIN_SUCCEEDED'
    assert output['echo'].entries == {
        'link': models.V2MetadataValue(value='http://e/1', render_type='URL')
    }
    assert output['mlflow'].state == 'PLUGIN_FAILED'
    assert output['mlflow'].state_message == 'down'
    assert output['mlflow'].entries == {}


def test_plugins_output_before_and_without_the_hook_output():
    running = _plugins.plugins_output(hook_node(phase='Running'), models)
    assert {name: o.state for name, o in running.items()} == {
        'echo': 'PLUGIN_RUNNING',
        'mlflow': 'PLUGIN_RUNNING',
    }
    crashed = _plugins.plugins_output(
        hook_node(phase='Error', message='pod deleted'), models
    )
    assert {
        name: (o.state, o.state_message) for name, o in crashed.items()
    } == {
        'echo': ('PLUGIN_FAILED', 'pod deleted'),
        'mlflow': ('PLUGIN_FAILED', 'pod deleted'),
    }
    assert (
        _plugins.plugins_output({'metadata': {}, 'status': {}}, models) is None
    )
