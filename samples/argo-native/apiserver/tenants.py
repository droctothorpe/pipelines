# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Tenant onboarding: what a namespace needs to run pipelines under the
cluster-wide controller, and the metacontroller sync hook that gives it to
every namespace labelled for pipelines.

Stock's ``pipelines-profile-controller`` was a metacontroller
``DecoratorController`` on namespaces labelled ``pipelines.kubeflow.org/enabled:
"true"`` (the label Kubeflow's profile controller puts on every profile
namespace) whose ``sync.py`` hook returned the per-namespace pipeline resources.
This is the same arrangement with the native bundle: the hook copies the
platform namespace's workflow account, cache and template-offload grants,
artifact repository, object-store credentials and run-plugin configuration into
the labelled namespace. ``deploy.py --tenant`` builds the same bundle offline
from the same function for platforms without metacontroller.
"""

import copy
import logging

from .store import ApiError

log = logging.getLogger('kfp.apiserver.tenants')

# Stock's opt-in label for a namespace that runs pipelines. The plugin admission
# webhook selects namespaces by it and the sync hook populates them.
LABEL = 'pipelines.kubeflow.org/enabled'
LABEL_VALUE = 'true'
HOOK_PATH = '/hooks/namespaces'
# The controller's service account, which lives in the platform namespace.
CONTROLLER = 'argo'
# What is copied from the platform namespace, in apply order: the workflow
# account and its result grant, cache state and the controller's rights to it,
# template offload, then the object store the controller resolves for the
# namespace. All must exist on the platform.
SOURCES = (
    ('v1', 'ServiceAccount', 'argo-workflow'),
    ('rbac.authorization.k8s.io/v1', 'Role', 'argo-workflow'),
    ('rbac.authorization.k8s.io/v1', 'RoleBinding', 'argo-workflow'),
    ('v1', 'ConfigMap', 'kfp-cache'),
    ('rbac.authorization.k8s.io/v1', 'Role', 'kfp-cache'),
    ('rbac.authorization.k8s.io/v1', 'RoleBinding', 'kfp-cache'),
    ('rbac.authorization.k8s.io/v1', 'Role', 'kfp-template-config'),
    ('rbac.authorization.k8s.io/v1', 'RoleBinding', 'kfp-template-config'),
    ('v1', 'Secret', 'my-minio-cred'),
    ('v1', 'ConfigMap', 'artifact-repositories'),
)
# Copied when the platform has it: the run-plugin configuration.
OPTIONAL_SOURCES = (('v1', 'ConfigMap', 'kfp-launcher'),)
REPOSITORIES = 'artifact-repositories'
# The fields a copy keeps per kind; everything else on a live object is the
# platform's (managed fields, uid, resource version, service-account secrets).
FIELDS = {
    'ServiceAccount': ('automountServiceAccountToken',),
    'Role': ('rules',),
    'RoleBinding': ('roleRef', 'subjects'),
    'ConfigMap': ('data', 'binaryData'),
    'Secret': ('type', 'data', 'stringData'),
}
RESOURCES = {
    'ServiceAccount': 'serviceaccounts',
    'Role': 'roles',
    'RoleBinding': 'rolebindings',
    'ConfigMap': 'configmaps',
    'Secret': 'secrets',
}


def enabled(namespace):
    """Whether a Namespace object carries the opt-in label."""
    labels = namespace.get('metadata', {}).get('labels') or {}
    return labels.get(LABEL) == LABEL_VALUE


def qualify_endpoint(value, platform):
    """The quick-start repository names its object store by Service name; other
    namespaces reach it by its cross-namespace name."""
    return value.replace(
        'endpoint: minio:9000', f'endpoint: minio.{platform}:9000'
    )


def clone(resource, platform, tenant):
    """The platform's resource as the tenant needs it."""
    kind = resource['kind']
    metadata = resource.get('metadata', {})
    result = {
        'apiVersion': resource['apiVersion'],
        'kind': kind,
        'metadata': {'name': metadata['name'], 'namespace': tenant},
    }
    if metadata.get('labels'):
        result['metadata']['labels'] = dict(metadata['labels'])
    annotations = {
        key: value
        for key, value in (metadata.get('annotations') or {}).items()
        if not key.startswith('kubectl.kubernetes.io/')
    }
    if annotations:
        result['metadata']['annotations'] = annotations
    for field in FIELDS[kind]:
        if field in resource:
            result[field] = copy.deepcopy(resource[field])
    if kind == 'RoleBinding':
        for subject in result.get('subjects', []):
            if subject.get('kind') == 'ServiceAccount':
                # The controller acts from the platform namespace; the
                # workflow account is the tenant's own.
                subject['namespace'] = (
                    platform if subject['name'] == CONTROLLER else tenant
                )
    if kind == 'ConfigMap' and metadata['name'] == REPOSITORIES:
        result['data'] = {
            key: qualify_endpoint(value, platform)
            for key, value in result.get('data', {}).items()
        }
    return result


def bundle(sources, platform, tenant):
    """The tenant's copies of the platform's sources, in order."""
    return [clone(source, platform, tenant) for source in sources if source]


class Hook:
    """Metacontroller's DecoratorController sync hook for namespaces.

    The request carries the Namespace (``object``) and the attachments
    metacontroller currently manages for it; the reply names the attachments
    it should manage. A namespace without the label, and the platform
    namespace itself, get none.
    """

    def __init__(self, kubernetes, namespace):
        self.kubernetes = kubernetes
        self.namespace = namespace

    def sources(self):
        found = []
        for api_version, kind, name in SOURCES + OPTIONAL_SOURCES:
            resource = self.kubernetes.get_namespaced(
                api_version, RESOURCES[kind], self.namespace, name
            )
            if resource is None:
                if (api_version, kind, name) in OPTIONAL_SOURCES:
                    continue
                raise ApiError(
                    500,
                    'InternalError',
                    f'{kind} {name} is missing from the platform namespace '
                    f'{self.namespace}; the tenant cannot be prepared',
                )
            found.append(resource)
        return found

    def sync(self, request):
        parent = (request or {}).get('object') or {}
        tenant = parent.get('metadata', {}).get('name')
        if not tenant:
            raise ApiError(
                400, 'BadRequest', 'a sync request names its Namespace'
            )
        if tenant == self.namespace or not enabled(parent):
            return {'attachments': []}
        attachments = bundle(self.sources(), self.namespace, tenant)
        log.info(
            'namespace %s: %d pipeline resources', tenant, len(attachments)
        )
        return {'attachments': attachments}
