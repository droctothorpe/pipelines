# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Run storage state as a workflow label, written where the run lives.

Stock kept ``StorageState`` per run in its database. Natively the state is the
``pipelines.kubeflow.org/storage-state`` label on the workflow: live
workflows are patched through the Kubernetes API, and runs that only exist in
Argo's archive, the common case since etcd is working memory, get the label
written into their archived row and its labels table, exactly as Argo's own
archiver writes them. Argo Server's label selectors then see it in SQL.

A completed live workflow is also marked ``workflow-archiving-status: Pending``
so the controller re-archives it with the new label and its own row write
agrees with ours.
"""

import json

from .store import ApiError

LABEL = 'pipelines.kubeflow.org/storage-state'
STATES = ('AVAILABLE', 'ARCHIVED')
COMPLETED = 'workflows.argoproj.io/completed'
ARCHIVING = 'workflows.argoproj.io/workflow-archiving-status'
RESOURCE_KIND = 'RunStorageState'
RESOURCE_PLURAL = 'runstoragestates'


class ArchiveRows:
    """Argo's archive tables through the store's database connection."""

    def __init__(self, database, cluster_name='default'):
        self.database = database
        self.cluster_name = cluster_name

    def relabel(self, namespace, uid, label, value):
        """Set one label on an archived workflow; True when a row existed."""
        with self.database.transaction() as db:
            rows = db.execute(
                'SELECT workflow, namespace FROM argo_archived_workflows '
                'WHERE clustername = ? AND uid = ?',
                (self.cluster_name, uid),
            ).fetchall()
            if not rows:
                return False
            body, owner = rows[0]
            if owner != namespace:
                raise ApiError(
                    404,
                    'NotFound',
                    f'run {uid} is not in namespace {namespace}',
                )
            workflow = json.loads(body) if isinstance(body, str) else body
            labels = workflow.setdefault('metadata', {}).setdefault(
                'labels', {}
            )
            if labels.get(label) == value:
                return True
            labels[label] = value
            cast = db.dialect.cast_json or '?'
            db.execute(
                f'UPDATE argo_archived_workflows SET workflow = {cast} '
                'WHERE clustername = ? AND uid = ?',
                (json.dumps(workflow), self.cluster_name, uid),
            )
            db.execute(
                'DELETE FROM argo_archived_workflows_labels WHERE '
                'clustername = ? AND uid = ? AND name = ?',
                (self.cluster_name, uid, label),
            )
            db.execute(
                'INSERT INTO argo_archived_workflows_labels '
                '(clustername, uid, name, value) VALUES (?, ?, ?, ?)',
                (self.cluster_name, uid, label, value),
            )
        return True


class LiveWorkflows:
    """The Kubernetes API for Workflows and the plugin ConfigMap, with the
    pod's service account."""

    def __init__(self, host=None, token=None, ca=None):
        import os

        root = '/var/run/secrets/kubernetes.io/serviceaccount'
        self.host = host or (
            'https://'
            + os.environ.get(
                'KUBERNETES_SERVICE_HOST', 'kubernetes.default.svc'
            )
            + ':'
            + os.environ.get('KUBERNETES_SERVICE_PORT', '443')
        )
        self.token = token
        self.ca = ca or f'{root}/ca.crt'
        self.token_path = f'{root}/token'

    def _request(
        self, method, path, body=None, content_type='application/json'
    ):
        import ssl
        import urllib.error
        import urllib.request

        token = self.token
        if token is None:
            with open(self.token_path) as handle:
                token = handle.read().strip()
        request = urllib.request.Request(
            self.host + path,
            data=json.dumps(body).encode() if body is not None else None,
            method=method,
            headers={
                'Authorization': f'Bearer {token}',
                'Content-Type': content_type,
                'Accept': 'application/json',
            },
        )
        context = ssl.create_default_context(cafile=self.ca)
        try:
            with urllib.request.urlopen(
                request, context=context, timeout=30
            ) as reply:
                return json.load(reply)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return None
            raise ApiError(
                502,
                'ServiceUnavailable',
                f'Kubernetes refused {method} {path}: HTTP {error.code}',
            ) from error

    def get(self, namespace, name):
        return self._request(
            'GET',
            f'/apis/argoproj.io/v1alpha1/namespaces/{namespace}/workflows/{name}',
        )

    def get_namespaced(self, api_version, resource, namespace, name):
        """One namespaced object (``resource`` is the plural, as in the API
        path), or None when it does not exist."""
        prefix = '/api/v1' if api_version == 'v1' else f'/apis/{api_version}'
        return self._request(
            'GET', f'{prefix}/namespaces/{namespace}/{resource}/{name}'
        )

    def get_config_map(self, namespace, name):
        """A namespace's ConfigMap, or None when it does not exist."""
        return self.get_namespaced('v1', 'configmaps', namespace, name)

    def patch_labels(self, namespace, name, labels):
        return self._request(
            'PATCH',
            f'/apis/argoproj.io/v1alpha1/namespaces/{namespace}/workflows/{name}',
            {'metadata': {'labels': labels}},
            'application/merge-patch+json',
        )


class StorageStates:
    def __init__(self, archive, live):
        self.archive = archive
        self.live = live

    def apply(self, namespace, body):
        metadata = body.get('metadata') or {}
        spec = body.get('spec') or {}
        uid = metadata.get('name')
        state = spec.get('storageState')
        if not uid:
            raise ApiError(
                422, 'Invalid', 'metadata.name must be the run (workflow) uid'
            )
        if state not in STATES:
            raise ApiError(
                422, 'Invalid', f'spec.storageState must be one of {STATES}'
            )
        if metadata.get('namespace') not in (None, '', namespace):
            raise ApiError(
                400, 'BadRequest', 'the namespace does not match the request'
            )
        applied = []
        name = spec.get('workflowName')
        if name:
            workflow = self.live.get(namespace, name)
            if workflow and workflow.get('metadata', {}).get('uid') == uid:
                labels = workflow['metadata'].get('labels', {})
                patch = {LABEL: state}
                if labels.get(COMPLETED) == 'true' and labels.get(ARCHIVING):
                    patch[ARCHIVING] = 'Pending'
                self.live.patch_labels(namespace, name, patch)
                applied.append('live')
        if self.archive.relabel(namespace, uid, LABEL, state):
            applied.append('archive')
        if not applied:
            raise ApiError(
                404,
                'NotFound',
                f'run {uid} was not found in namespace {namespace}, live or '
                'archived; pass spec.workflowName for a live run',
            )
        return {
            'apiVersion': body.get('apiVersion'),
            'kind': RESOURCE_KIND,
            'metadata': {'name': uid, 'namespace': namespace},
            'spec': {
                'storageState': state,
                **({'workflowName': name} if name else {}),
            },
            'status': {'applied': applied},
        }
