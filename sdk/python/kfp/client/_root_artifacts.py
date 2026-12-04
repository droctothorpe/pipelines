# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Bind a pipeline's root artifact inputs at submission.

Stock's run API carried parameter values only, so a pipeline whose signature
took an artifact could never be run (A29). Argo accepts input artifacts on a
workflow (``spec.arguments.artifacts``), so natively a run argument names the
artifact's URI: an object in the run's artifact repository, bound as a key
against that repository, or an HTTP(S) URL. argoexec stages it into every
consuming pod, and the usual ``kfp-uri-`` and ``kfp-meta-`` parameters carry
the URI and a metadata document with the declared type, so the runtime reads
it as it reads a task-produced artifact.
"""

import json
from urllib.parse import urlsplit

from kfp.dsl import structures
from kfp.dsl.argo_runtime import SCHEMA
from kfp.server_api import ApiException

ANNOTATION = structures.INPUT_ARTIFACT_TYPES_ANNOTATION
DRIVERS = {'s3': 's3', 'gs': 'gcs'}


def _invalid(message):
    return ApiException(status=400, reason=message)


def declared(manifest, spec):
    """The root artifact inputs: their types from the workflow annotation and
    whether the entrypoint lets them stay unbound."""
    annotations = (manifest.get('metadata') or {}).get('annotations') or {}
    types = json.loads(annotations.get(ANNOTATION) or '{}')
    if not types:
        return {}
    entrypoint = next(
        (
            template
            for template in spec.get('templates') or []
            if template.get('name') == spec.get('entrypoint')
        ),
        {},
    )
    optional = {
        artifact['name']
        for artifact in (entrypoint.get('inputs') or {}).get('artifacts') or []
        if artifact.get('optional')
    }
    return {
        name: {'type': kind, 'optional': name in optional}
        for name, kind in types.items()
    }


def source(name, uri, root):
    """The Argo artifact source for a URI: a key in the run's repository, or
    an HTTP(S) URL."""
    location = urlsplit(uri)
    if location.scheme in ('http', 'https'):
        return {'http': {'url': uri}}
    if location.scheme not in DRIVERS:
        raise _invalid(
            f'Unsupported artifact URI for {name!r}: {uri!r}. Use s3://bucket/key, '
            'gs://bucket/key or an http(s) URL.'
        )
    if root is None:
        raise _invalid(
            f'Artifact {name!r} at {uri!r} cannot be bound: no artifact repository '
            'is bound for this run.'
        )
    bucket = f'{location.scheme}://{location.netloc}'
    if bucket != root:
        raise _invalid(
            f"Artifact {name!r} at {uri!r} is outside the run's artifact repository "
            f'{root}; copy it there or use an http(s) URL.'
        )
    key = location.path.lstrip('/')
    if not key:
        raise _invalid(f'Artifact URI {uri!r} for {name!r} names no object.')
    return {DRIVERS[location.scheme]: {'key': key}}


def bind_root_artifacts(manifest, spec, supplied, root, namespace):
    """Add the bound artifacts and their parameters to ``spec.arguments``;
    returns the bound URIs by artifact name."""
    uris = {}
    for name, port in declared(manifest, spec).items():
        uri = supplied.get(name)
        if uri is None:
            if port['optional']:
                continue
            raise _invalid(
                f"Missing required artifact {name!r}: pass its URI (an object in "
                'the run\'s artifact repository or an http(s) URL) in the run arguments.'
            )
        if not isinstance(uri, str):
            raise _invalid(f'Artifact {name!r} must be a URI string.')
        arguments = spec.setdefault('arguments', {})
        arguments.setdefault('artifacts', []).append(
            {'name': name, **source(name, uri, root)}
        )
        metadata = {
            'schema': SCHEMA,
            'port': name,
            'type': port['type'],
            # Bound by the run, produced by no task.
            'producer': {'run': '', 'task': '', 'namespace': namespace},
            'uri': uri,
            'metadata': {},
        }
        arguments.setdefault('parameters', []).extend(
            [
                {'name': 'kfp-uri-' + name, 'value': uri},
                {'name': 'kfp-meta-' + name, 'value': json.dumps(metadata)},
            ]
        )
        uris[name] = uri
    return uris
