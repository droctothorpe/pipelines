# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Helpers shared by the live suite: submit, wait, and read Argo state."""

import os
import time
from uuid import uuid4

from kfp.server_api import ApiException

EXPERIMENT = 'SDK end-to-end'
TERMINAL = ('SUCCEEDED', 'FAILED', 'CANCELED')

# A prebuilt image carrying this SDK avoids a PyPI install in every pod and
# proves content-addressed image identity; otherwise components use stock
# defaults and install KFP from PyPI, as a user's would.
IMAGE = os.environ.get('KFP_TEST_IMAGE')
COMPONENT = {'base_image': IMAGE, 'install_kfp_package': False} if IMAGE else {}


def as_user(client, user=None):
    """Name the user for a multi-user proxy.

    Behind a real gateway the identity header comes from the login; the
    suite reaches the proxy directly and sets it itself, as stock's
    multi-user tests do. Without a user the client is unchanged.
    """
    user = user or os.environ.get('KFP_TEST_USER')
    if user:
        header = os.environ.get('KFP_TEST_USERID_HEADER', 'kubeflow-userid')
        client._run_api.transport.session.headers[header] = user
    return client


def submit(client, function, arguments=None, name=None, **options):
    """Create a run in the suite's experiment with a unique, searchable
    name."""
    for attempt in range(2):
        try:
            return client.create_run_from_pipeline_func(
                function,
                arguments=arguments or {},
                run_name=(name or function.name) + ' ' + uuid4().hex[:8],
                experiment_name=EXPERIMENT,
                namespace=client.get_user_namespace(),
                **options,
            )
        except ApiException as error:
            # Parallel workers race to create the shared experiment on a
            # fresh cluster; the loser gets stock's 409 and simply retries.
            if error.status != 409 or attempt:
                raise


def run_pipeline(client, function, arguments=None, timeout=600, **options):
    """Submit and wait; returns (submitted, completed)."""
    submitted = submit(client, function, arguments, **options)
    return submitted, submitted.wait_for_run_completion(timeout=timeout)


def workflow(client, completed):
    """The hydrated Argo workflow behind a completed run."""
    metadata = completed.pipeline_spec['metadata']
    return client._run_api.transport.request(
        'GET',
        f'/argo/api/v1/workflows/{metadata["namespace"]}/{metadata["name"]}',
    )


def repository_root(raw):
    """``scheme://bucket`` of the repository Argo resolved for a workflow."""
    repository = (
        (raw.get('status') or {})
        .get('artifactRepositoryRef', {})
        .get('artifactRepository', {})
    )
    for driver, scheme in (('s3', 's3'), ('gcs', 'gs')):
        bucket = (repository.get(driver) or {}).get('bucket')
        if bucket:
            return f'{scheme}://{bucket}'
    return None


def namespace_root(client, namespace):
    """The root the namespace's default Argo artifact repository serves."""
    import yaml

    config = client._run_api.transport.request(
        'GET',
        f'/kubernetes/api/v1/namespaces/{namespace}/configmaps/artifact-repositories',
    )
    key = config['metadata']['annotations'][
        'workflows.argoproj.io/default-artifact-repository'
    ]
    repository = yaml.safe_load(config['data'][key])
    for driver, scheme in (('s3', 's3'), ('gcs', 'gs')):
        if repository.get(driver, {}).get('bucket'):
            return f'{scheme}://{repository[driver]["bucket"]}'
    raise AssertionError(f'No S3/GCS default repository in {namespace}')


def nodes(raw):
    return list((raw.get('status') or {}).get('nodes', {}).values())


def task_nodes(raw):
    """Nodes that are the pipeline's own: a namespace with a run plugin
    configured adds a start hook node and Argo's onExit node to every run."""
    return [
        n
        for n in nodes(raw)
        if '.hooks.' not in n.get('name', '')
        and not n.get('name', '').endswith('.onExit')
    ]


def node(raw, display_name):
    return next(n for n in nodes(raw) if n.get('displayName') == display_name)


def node_output(entry, name='Output'):
    return next(
        p['value']
        for p in entry.get('outputs', {}).get('parameters', [])
        if p['name'] == name
    )


def node_input(entry, name):
    return next(
        p['value']
        for p in entry.get('inputs', {}).get('parameters', [])
        if p['name'] == name
    )


def task(completed, display_name):
    return next(t for t in completed.tasks if t.display_name == display_name)


def task_output(entry, name='Output'):
    return next(
        p.value for p in entry.outputs.parameters if p.parameter_key == name
    )


def failures(completed):
    return [
        (t.display_name, t.state, t.lifecycle_message)
        for t in (completed.tasks or [])
        if t.state in ('FAILED', 'RUNTIME_STATE_UNSPECIFIED')
    ]


def phases(raw):
    return [
        (n.get('displayName'), n.get('phase'), n.get('message'))
        for n in nodes(raw)
    ]


def pods(client, raw):
    """Task pods of a workflow while they exist, through the Kubernetes API.

    Plugin hook pods are not tasks (a namespace with a run plugin
    configured adds two per run), so they are left out.
    """
    metadata = raw['metadata']
    return [
        pod
        for pod in client._run_api.transport.collection(
            f'/kubernetes/api/v1/namespaces/{metadata["namespace"]}/pods',
            params={
                'labelSelector': 'workflows.argoproj.io/workflow='
                + metadata['name']
            },
            kubernetes=True,
        )
        if 'pipelines.kubeflow.org/plugin-step'
        not in (pod['metadata'].get('annotations') or {})
    ]


def main_container(pod):
    return next(c for c in pod['spec']['containers'] if c['name'] == 'main')


def wait_without_errors(client, submitted, timeout, error_nodes=()):
    """Wait for a terminal state, but stop early (and terminate the run) when
    one of `error_nodes` reports an Argo Error, which would otherwise hang
    until the timeout."""
    deadline = time.monotonic() + timeout
    while True:
        completed = client.get_run(submitted.run_id)
        raw = workflow(client, completed)
        if completed.state in TERMINAL:
            return completed, raw
        errored = [
            n
            for n in nodes(raw)
            if n.get('phase') == 'Error'
            and (not error_nodes or n.get('displayName') in error_nodes)
        ]
        if errored:
            client.terminate_run(submitted.run_id)
            raise AssertionError(phases(raw))
        if time.monotonic() > deadline:
            client.terminate_run(submitted.run_id)
            raise AssertionError(f'Run timeout after {timeout}s: {phases(raw)}')
        time.sleep(3)
