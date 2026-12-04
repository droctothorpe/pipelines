# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Binding root artifact inputs at submission: a URI per artifact becomes an
Argo input artifact plus the URI and metadata parameters consumers read."""

import json

import pytest

from kfp.client import _root_artifacts
from kfp.server_api import ApiException

TYPES = 'pipelines.kubeflow.org/input-artifact-types'


def manifest(**types):
    return {
        'metadata': {'annotations': {TYPES: json.dumps(types)}} if types else {},
    }


def spec(*artifacts, entrypoint='root'):
    return {
        'entrypoint': entrypoint,
        'arguments': {'parameters': [{'name': 'epochs', 'value': '3'}]},
        'templates': [
            {
                'name': entrypoint,
                'inputs': {
                    'artifacts': [
                        entry
                        for name, optional in artifacts
                        for entry in (
                            {'name': name, **({'optional': True} if optional else {})},
                            {'name': name + '-metadata', 'optional': True},
                        )
                    ]
                },
            }
        ],
    }


def test_declared_root_artifacts_come_from_the_annotation_and_entrypoint():
    declared = _root_artifacts.declared(
        manifest(model='system.Model@0.0.1', extra='system.Artifact@0.0.1'),
        spec(('model', False), ('extra', True)),
    )
    assert declared == {
        'model': {'type': 'system.Model@0.0.1', 'optional': False},
        'extra': {'type': 'system.Artifact@0.0.1', 'optional': True},
    }
    assert _root_artifacts.declared({'metadata': {}}, spec()) == {}


def test_uris_inside_the_repository_bind_as_keys_and_urls_as_http():
    workflow = spec(('model', False), ('extra', True))
    uris = _root_artifacts.bind_root_artifacts(
        manifest(model='system.Model@0.0.1', extra='system.Artifact@0.0.1'),
        workflow,
        {'model': 's3://bucket/models/v1.bin', 'extra': 'https://example.org/x.csv'},
        's3://bucket',
        'team',
    )
    assert uris == {
        'model': 's3://bucket/models/v1.bin',
        'extra': 'https://example.org/x.csv',
    }
    assert workflow['arguments']['artifacts'] == [
        {'name': 'model', 's3': {'key': 'models/v1.bin'}},
        {'name': 'extra', 'http': {'url': 'https://example.org/x.csv'}},
    ]
    parameters = {p['name']: p['value'] for p in workflow['arguments']['parameters']}
    assert parameters['epochs'] == '3'
    assert parameters['kfp-uri-model'] == 's3://bucket/models/v1.bin'
    assert json.loads(parameters['kfp-meta-model']) == {
        'schema': 'kfp-argo/v1',
        'port': 'model',
        'type': 'system.Model@0.0.1',
        'producer': {'run': '', 'task': '', 'namespace': 'team'},
        'uri': 's3://bucket/models/v1.bin',
        'metadata': {},
    }
    assert json.loads(parameters['kfp-meta-extra'])['type'] == 'system.Artifact@0.0.1'


def test_gcs_keys_and_an_omitted_optional_artifact():
    workflow = spec(('model', False), ('extra', True))
    uris = _root_artifacts.bind_root_artifacts(
        manifest(model='system.Model@0.0.1', extra='system.Artifact@0.0.1'),
        workflow,
        {'model': 'gs://exports/m'},
        'gs://exports',
        'team',
    )
    assert uris == {'model': 'gs://exports/m'}
    assert workflow['arguments']['artifacts'] == [
        {'name': 'model', 'gcs': {'key': 'm'}}
    ]
    names = [p['name'] for p in workflow['arguments']['parameters']]
    assert names == ['epochs', 'kfp-uri-model', 'kfp-meta-model']


def test_nothing_to_bind_leaves_the_spec_alone():
    workflow = spec()
    assert _root_artifacts.bind_root_artifacts(manifest(), workflow, {}, 's3://b', 'team') == {}
    assert workflow == spec()


@pytest.mark.parametrize(
    'supplied, root, message',
    [
        ({}, 's3://bucket', "Missing required artifact 'model'"),
        ({'model': 3}, 's3://bucket', "Artifact 'model' must be a URI string"),
        ({'model': 's3://elsewhere/m'}, 's3://bucket', 'outside the run\'s artifact repository s3://bucket'),
        ({'model': 's3://bucket/m'}, None, 'no artifact repository is bound'),
        ({'model': 'ftp://host/m'}, 's3://bucket', 'Unsupported artifact URI'),
        ({'model': 's3://bucket'}, 's3://bucket', 'names no object'),
    ],
)
def test_refusals(supplied, root, message):
    with pytest.raises(ApiException, match=message):
        _root_artifacts.bind_root_artifacts(
            manifest(model='system.Model@0.0.1'),
            spec(('model', False)),
            supplied,
            root,
            'team',
        )
