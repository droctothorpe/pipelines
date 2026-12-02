# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Binding run plugins at submission: every plugin configured for the
namespace that has a registered handler, each disabled on its own."""

import json

import pytest

from kfp.client import _plugins
from kfp.compiler import argo_plugins as compiled
from kfp.server_api import ApiException, models

MLFLOW = {'endpoint': 'http://mlflow', 'settings': {'authType': 'none'}}


def launcher(**plugins):
    data = {
        f'plugins.{name}': json.dumps(value) for name, value in plugins.items()
    }
    return lambda name: {'data': data}


def missing(name):
    raise ApiException(status=404)


class Echo(_plugins.Submitter):
    name = 'echo'
    input_keys = ('channel',)

    def __init__(self, shared='echo'):
        self.shared = shared

    def bind(self, config, requested, namespace):
        return {
            'endpoint': config['endpoint'],
            'channel': requested.get('channel', namespace),
            'env': [
                {'name': 'ECHO_TOKEN', 'value': 't'},
                {'name': 'SHARED', 'value': self.shared},
            ],
        }


@pytest.fixture
def echo(monkeypatch):
    monkeypatch.setitem(_plugins.SUBMITTERS, 'echo', Echo())


def payload(annotations):
    return json.loads(annotations[_plugins.ANNOTATION])


def test_binds_every_configured_plugin_in_name_order(echo):
    annotations, hooks = _plugins.bind_plugins(
        launcher(mlflow=MLFLOW, echo={'endpoint': 'http://echo'}),
        {'echo': {'channel': 'ops'}},
        'team',
    )
    bound = payload(annotations)
    assert list(bound) == ['echo', 'mlflow']
    assert bound['echo'] == {
        'endpoint': 'http://echo',
        'channel': 'ops',
        'env': [
            {'name': 'ECHO_TOKEN', 'value': 't'},
            {'name': 'SHARED', 'value': 'echo'},
        ],
    }
    assert bound['mlflow']['endpoint'] == 'http://mlflow'
    assert hooks == compiled.hooks()


def test_disabled_applies_per_plugin(echo):
    config_map = launcher(mlflow=MLFLOW, echo={'endpoint': 'http://echo'})
    annotations, hooks = _plugins.bind_plugins(
        config_map, {'mlflow': {'disabled': True}}, 'team'
    )
    assert list(payload(annotations)) == ['echo']
    assert hooks == compiled.hooks()
    assert _plugins.bind_plugins(
        config_map,
        {'mlflow': {'disabled': True}, 'echo': {'disabled': True}},
        'team',
    ) == ({}, {})
    assert _plugins.bind_plugins(missing, None, 'team') == ({}, {})


def test_a_configured_plugin_without_a_handler_is_refused():
    with pytest.raises(ApiException, match="no handler for plugin 'mystery'"):
        _plugins.bind_plugins(launcher(mlflow=MLFLOW, mystery={}), None, 'team')


def test_input_for_an_unknown_or_unconfigured_plugin_is_refused(echo):
    with pytest.raises(ApiException, match="no handler for plugin 'mystery'"):
        _plugins.bind_plugins(launcher(mlflow=MLFLOW), {'mystery': {}}, 'team')
    with pytest.raises(ApiException, match="plugin 'echo' is not configured"):
        _plugins.bind_plugins(
            launcher(mlflow=MLFLOW), {'echo': {'channel': 'x'}}, 'team'
        )
    with pytest.raises(
        ApiException, match='Unsupported plugins_input.echo keys'
    ):
        _plugins.bind_plugins(
            launcher(echo={'endpoint': 'e'}), {'echo': {'bogus': 1}}, 'team'
        )
    with pytest.raises(
        ApiException, match='plugins_input.echo must be an object'
    ):
        _plugins.bind_plugins(
            launcher(echo={'endpoint': 'e'}), {'echo': 3}, 'team'
        )


def test_duplicate_env_names_keep_the_first_plugin_by_name(monkeypatch):
    """Stock's dispatcher dropped a later handler's duplicate env var with an
    error log; here the submitter warns and drops it the same way."""
    alpha, beta = Echo('alpha'), Echo('beta')
    alpha.name, beta.name = 'alpha', 'beta'
    monkeypatch.setitem(_plugins.SUBMITTERS, 'alpha', alpha)
    monkeypatch.setitem(_plugins.SUBMITTERS, 'beta', beta)
    with pytest.warns(UserWarning, match="'SHARED' .* 'beta' .* 'alpha'"):
        annotations, _ = _plugins.bind_plugins(
            launcher(beta={'endpoint': 'b'}, alpha={'endpoint': 'a'}),
            None,
            'team',
        )
    bound = payload(annotations)
    assert [e['name'] for e in bound['alpha']['env']] == [
        'ECHO_TOKEN',
        'SHARED',
    ]
    assert bound['beta']['env'] == []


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
