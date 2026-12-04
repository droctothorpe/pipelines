# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""None, literal null and empty strings across pipeline and condition
boundaries, for Python components."""

import json

import pytest

from e2e import support
from e2e.pipelines.optional_inputs import (
    bound_root_artifact_pipeline,
    pipeline,
    producer_pipeline,
    root_artifact_pipeline,
)


@pytest.mark.parametrize(
    'value',
    [
        pytest.param(None, marks=pytest.mark.smoke, id='none'),
        pytest.param('null', marks=pytest.mark.full, id='literal-null'),
        pytest.param('', marks=pytest.mark.full, id='empty'),
        pytest.param(
            'quoted " value }} and \\', marks=pytest.mark.full, id='quoting'
        ),
    ],
)
def test_optional_values_keep_identity(client, record, value):
    arguments = {'expected': json.dumps(value)}
    if value is not None:
        arguments['value'] = value
    submitted, done = support.run_pipeline(
        client, pipeline, arguments, timeout=300
    )
    assert done.state == 'SUCCEEDED', support.failures(done)
    assert done.runtime_config.parameters['value'] == value
    assert support.task_output(support.task(done, 'fallback')) == (
        'fallback' if value is None else value
    )
    record(run_id=submitted.run_id, value=value, state=done.state)


@pytest.mark.smoke
def test_optional_root_artifact_input_is_absent(client, record):
    submitted, done = support.run_pipeline(client, root_artifact_pipeline, {})
    raw = support.workflow(client, done)
    assert done.state == 'SUCCEEDED', support.failures(done)
    assert support.node_output(support.node(raw, 'describe')) == 'absent'
    record(run_id=submitted.run_id, model='absent')


@pytest.mark.full
def test_root_artifact_inputs_bind_from_a_uri(client, record):
    """A29: a run argument binds a root artifact by URI. An object produced
    by an earlier run feeds a required root input of one pipeline and the
    optional root input of another; both consumers read the staged file."""
    produced, done = support.run_pipeline(client, producer_pipeline, {})
    assert done.state == 'SUCCEEDED', support.failures(done)
    uri = support.node_output(
        support.node(support.workflow(client, done), 'produce'), 'kfp-uri-data'
    )
    assert uri.startswith(('s3://', 'gs://')), uri
    bound, done = support.run_pipeline(
        client, bound_root_artifact_pipeline, {'model': uri}
    )
    raw = support.workflow(client, done)
    assert done.state == 'SUCCEEDED', support.failures(done)
    assert support.node_output(support.node(raw, 'inspect')) == f'{uri}:bound bytes'
    assert done.runtime_config.parameters == {'model': uri}
    assert [a['name'] for a in raw['spec']['arguments']['artifacts']] == ['model']
    optional, done = support.run_pipeline(
        client, root_artifact_pipeline, {'model': uri}
    )
    raw = support.workflow(client, done)
    assert done.state == 'SUCCEEDED', support.failures(done)
    assert support.node_output(support.node(raw, 'describe')) == uri
    record(
        producer=produced.run_id,
        bound=bound.run_id,
        optional=optional.run_id,
        uri=uri,
    )
