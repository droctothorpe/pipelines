# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Emit the native deployment: Argo, persistent archive/artifacts, static UI and
the aggregated pipelines API (experiments, pipelines and versions in SQL).

Uses upstream quick-start development credentials. Bind port-forwards to loopback;
only multi-user mode behind an authenticating gateway is a multi-tenant installation.

UI authentication modes:
- token (default): the proxy forwards the browser's namespace-scoped bearer token
  and holds no Kubernetes privileges of its own.
- single-user: the proxy authenticates with its own editor-bound service account,
  so the UI needs no login. Only for disposable local single-user namespaces.
- multi-user: Argo runs cluster-wide, the proxy trusts the identity header set by
  the authenticating gateway (Kubeflow's Istio ingress with oauth2-proxy), checks
  every request for that user with a SubjectAccessReview and acts with its own
  cluster-scoped account. Tenant namespaces are prepared with --tenant.
"""

import argparse
import copy
import json
import os
import sys
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
# KFP_ARGO_VERSION overrides the pinned release (CI's Argo matrix leg).
VERSION = (
    os.environ.get('KFP_ARGO_VERSION')
    or (ROOT / 'third_party/argo/VERSION').read_text().strip()
)


AUTH_MODES = ('token', 'single-user', 'multi-user')
DEFAULT_USERID_HEADER = 'kubeflow-userid'
DEFAULT_INGRESS_PRINCIPAL = (
    'cluster.local/ns/istio-system/sa/istio-ingressgateway-service-account'
)
# The tenant bundle and stock's opt-in namespace label (Kubeflow's profile
# controller sets it on every profile namespace): the plugin admission webhook
# selects namespaces by it and the metacontroller hook populates them.
sys.path.insert(0, str(Path(__file__).resolve().parent))
from apiserver import tenants  # noqa: E402

PIPELINES_NAMESPACE_LABELS = {tenants.LABEL: tenants.LABEL_VALUE}
# metacontroller's install, the hook's caller.
METACONTROLLER_NAMESPACE = 'metacontroller'
# The Kubeflow profile controller binds these aggregated roles to namespace members.
AGGREGATION = 'rbac.authorization.kubeflow.org/aggregate-to-kubeflow-'


def native_rbac():
    return [
        resource
        for resource in yaml.safe_load_all(
            Path(__file__).with_name('native-rbac.yaml').read_text()
        )
        if resource
    ]


def role_rules(name):
    return next(
        item['rules']
        for item in native_rbac()
        if item['kind'] == 'Role' and item['metadata']['name'] == name
    )


def cluster_role(name, rules, labels=None):
    metadata = {'name': name}
    if labels:
        metadata['labels'] = labels
    return {
        'apiVersion': 'rbac.authorization.k8s.io/v1',
        'kind': 'ClusterRole',
        'metadata': metadata,
        'rules': rules,
    }


def multi_user_rbac(namespace):
    """Cluster-wide proxy rights gated by per-user SubjectAccessReviews, and
    the aggregated roles that give Kubeflow namespace members pipeline
    access."""
    read = role_rules('argo-ui-read')
    edit = role_rules('argo-ui-edit')
    return [
        cluster_role(
            'argo-ui-proxy',
            read
            + edit
            + [
                {
                    'apiGroups': ['authorization.k8s.io'],
                    'resources': ['subjectaccessreviews'],
                    'verbs': ['create'],
                }
            ],
        ),
        {
            'apiVersion': 'rbac.authorization.k8s.io/v1',
            'kind': 'ClusterRoleBinding',
            'metadata': {'name': 'argo-ui-proxy'},
            'roleRef': {
                'apiGroup': 'rbac.authorization.k8s.io',
                'kind': 'ClusterRole',
                'name': 'argo-ui-proxy',
            },
            'subjects': [
                {
                    'kind': 'ServiceAccount',
                    'name': 'argo-ui-proxy',
                    'namespace': namespace,
                }
            ],
        },
        cluster_role('kfp-native-view', read, {AGGREGATION + 'view': 'true'}),
        cluster_role(
            'kfp-native-edit', read + edit, {AGGREGATION + 'edit': 'true'}
        ),
    ]


def gateway_resources(namespace, gateway, ingress_principal):
    """Serve the UI at /pipeline through a Kubeflow Istio gateway and accept
    traffic only from it, so the identity header is always the gateway's."""
    return [
        {
            'apiVersion': 'networking.istio.io/v1',
            'kind': 'VirtualService',
            'metadata': {'name': 'kfp-argo-ui', 'namespace': namespace},
            'spec': {
                'gateways': [gateway],
                'hosts': ['*'],
                'http': [
                    {
                        'match': [{'uri': {'prefix': '/pipeline'}}],
                        'route': [
                            {
                                'destination': {
                                    'host': f'kfp-argo-ui.{namespace}.svc.cluster.local',
                                    'port': {'number': 80},
                                }
                            }
                        ],
                        'timeout': '300s',
                    }
                ],
            },
        },
        {
            'apiVersion': 'security.istio.io/v1',
            'kind': 'AuthorizationPolicy',
            'metadata': {'name': 'kfp-argo-ui', 'namespace': namespace},
            'spec': {
                'selector': {'matchLabels': {'app': 'kfp-argo-ui'}},
                'rules': [
                    {'from': [{'source': {'principals': [ingress_principal]}}]}
                ],
            },
        },
    ]


def repository_data(configmap, namespace, multi_user):
    """Point the quick-start artifact repositories at the bundled bucket and,
    when other namespaces use them, at the object store's cross-namespace
    name."""
    for key, value in configmap.get('data', {}).items():
        value = value.replace('bucket: my-bucket', 'bucket: argo-artifacts')
        if multi_user:
            value = tenants.qualify_endpoint(value, namespace)
        configmap['data'][key] = value


MLFLOW_IMAGE = 'ghcr.io/mlflow/mlflow:v3.13.0'
MLFLOW_PORT = 5000

API_GROUP = 'pipelines.kubeflow.org'
API_VERSION = 'v1alpha1'
API_NAME = 'kfp-apiserver'
API_PORT = 8443
# Plain HTTP for metacontroller's sync hook, as stock's profile controller.
HOOK_PORT = 8080


def tls_assets(namespace, days=3650):
    """A private CA and the server certificate the aggregator verifies against
    it, for the API's in-cluster Service name."""
    import datetime
    import ipaddress

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    now = datetime.datetime.now(datetime.timezone.utc)

    def certificate(subject, issuer, key, signer, extensions):
        builder = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(issuer)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(minutes=5))
            .not_valid_after(now + datetime.timedelta(days=days))
        )
        for extension, critical in extensions:
            builder = builder.add_extension(extension, critical)
        return builder.sign(signer, hashes.SHA256())

    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name(
        [x509.NameAttribute(NameOID.COMMON_NAME, f'{API_NAME}-ca')]
    )
    ca = certificate(
        ca_name,
        ca_name,
        ca_key,
        ca_key,
        [
            (x509.BasicConstraints(ca=True, path_length=0), True),
            (
                x509.KeyUsage(
                    digital_signature=True,
                    key_cert_sign=True,
                    crl_sign=True,
                    content_commitment=False,
                    key_encipherment=False,
                    data_encipherment=False,
                    key_agreement=False,
                    encipher_only=False,
                    decipher_only=False,
                ),
                True,
            ),
        ],
    )
    key = ec.generate_private_key(ec.SECP256R1())
    service = f'{API_NAME}.{namespace}.svc'
    leaf = certificate(
        x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, service)]),
        ca_name,
        key,
        ca_key,
        [
            (
                x509.SubjectAlternativeName(
                    [
                        x509.DNSName(service),
                        x509.DNSName(service + '.cluster.local'),
                        x509.DNSName(f'{API_NAME}.{namespace}'),
                        x509.DNSName(API_NAME),
                        x509.DNSName('localhost'),
                        x509.IPAddress(ipaddress.ip_address('127.0.0.1')),
                    ]
                ),
                False,
            ),
            (x509.BasicConstraints(ca=False, path_length=None), True),
            (
                x509.ExtendedKeyUsage([x509.ExtendedKeyUsageOID.SERVER_AUTH]),
                False,
            ),
        ],
    )
    pem = serialization.Encoding.PEM
    return (
        ca.public_bytes(pem).decode(),
        leaf.public_bytes(pem).decode(),
        key.private_bytes(
            pem,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode(),
    )


def apiserver_resources(
    namespace, api_image, database_url=None, tls=None, metacontroller=False
):
    """The aggregated ``pipelines.kubeflow.org`` API: experiments, pipelines
    and pipeline versions persisted in the archive's database, registered with
    the kube-apiserver through an APIService so clients reach it with their
    Kubernetes credentials and RBAC.

    The same server is the plugin admission webhook and, over plain HTTP on
    its own port, the tenant sync hook; ``metacontroller`` registers the
    hook as a DecoratorController on labelled namespaces.
    """
    import base64
    import hashlib

    ca, certificate, key = tls or tls_assets(namespace)
    database_url = (
        database_url
        or 'postgresql://$(KFP_DB_USER):$(KFP_DB_PASSWORD)@postgres:5432/postgres'
    )
    secret_env = [
        {
            'name': f'KFP_DB_{key_name.upper()}',
            'valueFrom': {
                'secretKeyRef': {
                    'name': 'argo-postgres-config',
                    'key': key_name,
                }
            },
        }
        for key_name in ('username', 'password')
    ]
    secret_env[0]['name'] = 'KFP_DB_USER'
    # What the tenant hook copies out of this namespace, by name.
    by_kind = {}
    for _, kind, name in tenants.SOURCES + tenants.OPTIONAL_SOURCES:
        by_kind.setdefault(kind, []).append(name)
    source_rules = [
        {
            'apiGroups': [
                'rbac.authorization.k8s.io'
                if kind in ('Role', 'RoleBinding')
                else ''
            ],
            'resources': [tenants.RESOURCES[kind]],
            'resourceNames': names,
            'verbs': ['get'],
        }
        for kind, names in by_kind.items()
    ]
    result = [
        {
            'apiVersion': 'v1',
            'kind': 'ServiceAccount',
            'metadata': {'name': API_NAME, 'namespace': namespace},
        },
        {
            'apiVersion': 'rbac.authorization.k8s.io/v1',
            'kind': 'Role',
            'metadata': {'name': f'{API_NAME}-tenants', 'namespace': namespace},
            'rules': source_rules,
        },
        {
            'apiVersion': 'rbac.authorization.k8s.io/v1',
            'kind': 'RoleBinding',
            'metadata': {'name': f'{API_NAME}-tenants', 'namespace': namespace},
            'roleRef': {
                'apiGroup': 'rbac.authorization.k8s.io',
                'kind': 'Role',
                'name': f'{API_NAME}-tenants',
            },
            'subjects': [{'kind': 'ServiceAccount', 'name': API_NAME}],
        },
        cluster_role(
            f'{API_NAME}-{namespace}',
            [
                {
                    # The front-proxy CA the aggregator signs its client
                    # certificate with, published in kube-system, and every
                    # namespace's plugin configuration for the webhook.
                    'apiGroups': [''],
                    'resources': ['configmaps'],
                    'resourceNames': [
                        'extension-apiserver-authentication',
                        'kfp-launcher',
                    ],
                    'verbs': ['get'],
                },
                {
                    # Run storage state on a workflow still in etcd.
                    'apiGroups': ['argoproj.io'],
                    'resources': ['workflows'],
                    'verbs': ['get', 'patch'],
                },
            ],
        ),
        {
            'apiVersion': 'rbac.authorization.k8s.io/v1',
            'kind': 'ClusterRoleBinding',
            'metadata': {'name': f'{API_NAME}-{namespace}'},
            'roleRef': {
                'apiGroup': 'rbac.authorization.k8s.io',
                'kind': 'ClusterRole',
                'name': f'{API_NAME}-{namespace}',
            },
            'subjects': [
                {
                    'kind': 'ServiceAccount',
                    'name': API_NAME,
                    'namespace': namespace,
                }
            ],
        },
        {
            'apiVersion': 'v1',
            'kind': 'Secret',
            'metadata': {'name': f'{API_NAME}-tls', 'namespace': namespace},
            'type': 'kubernetes.io/tls',
            'stringData': {
                'tls.crt': certificate,
                'tls.key': key,
                'ca.crt': ca,
            },
        },
        {
            'apiVersion': 'apps/v1',
            'kind': 'Deployment',
            'metadata': {'name': API_NAME, 'namespace': namespace},
            'spec': {
                'selector': {'matchLabels': {'app': API_NAME}},
                'template': {
                    'metadata': {
                        'labels': {'app': API_NAME},
                        # A new certificate must reach the pod with the
                        # APIService's new bundle.
                        'annotations': {
                            'pipelines.kubeflow.org/tls-hash': hashlib.sha256(
                                certificate.encode()
                            ).hexdigest()[:16]
                        },
                    },
                    'spec': {
                        'serviceAccountName': API_NAME,
                        'containers': [
                            {
                                'name': 'api',
                                'image': api_image,
                                'imagePullPolicy': 'IfNotPresent',
                                'ports': [
                                    {
                                        'name': 'https',
                                        'containerPort': API_PORT,
                                    },
                                    {
                                        'name': 'hooks',
                                        'containerPort': HOOK_PORT,
                                    },
                                ],
                                'env': secret_env
                                + [
                                    {
                                        'name': 'KFP_NAMESPACE',
                                        'valueFrom': {
                                            'fieldRef': {
                                                'fieldPath': 'metadata.namespace'
                                            }
                                        },
                                    },
                                    {
                                        'name': 'KFP_HOOK_PORT',
                                        'value': str(HOOK_PORT),
                                    },
                                    {
                                        'name': 'KFP_DB_URL',
                                        'value': database_url,
                                    },
                                    {
                                        'name': 'KFP_API_TLS_CERT',
                                        'value': '/tls/tls.crt',
                                    },
                                    {
                                        'name': 'KFP_API_TLS_KEY',
                                        'value': '/tls/tls.key',
                                    },
                                    {
                                        'name': 'KFP_API_CLIENT_CA_FROM_CLUSTER',
                                        'value': 'true',
                                    },
                                ],
                                'readinessProbe': {
                                    'tcpSocket': {'port': API_PORT}
                                },
                                'volumeMounts': [
                                    {
                                        'name': 'tls',
                                        'mountPath': '/tls',
                                        'readOnly': True,
                                    }
                                ],
                            }
                        ],
                        'volumes': [
                            {
                                'name': 'tls',
                                'secret': {'secretName': f'{API_NAME}-tls'},
                            }
                        ],
                    },
                },
            },
        },
        {
            'apiVersion': 'v1',
            'kind': 'Service',
            'metadata': {'name': API_NAME, 'namespace': namespace},
            'spec': {
                'selector': {'app': API_NAME},
                'ports': [
                    {'name': 'https', 'port': 443, 'targetPort': API_PORT},
                    {'name': 'http', 'port': 80, 'targetPort': HOOK_PORT},
                ],
            },
        },
        {
            'apiVersion': 'apiregistration.k8s.io/v1',
            'kind': 'APIService',
            'metadata': {'name': f'{API_VERSION}.{API_GROUP}'},
            'spec': {
                'group': API_GROUP,
                'version': API_VERSION,
                'service': {
                    'name': API_NAME,
                    'namespace': namespace,
                    'port': 443,
                },
                'caBundle': base64.b64encode(ca.encode()).decode(),
                'groupPriorityMinimum': 1000,
                'versionPriority': 15,
            },
        },
        {
            # Run plugins are bound on admission (stock bound them in its API
            # server): every Workflow created in a pipelines namespace gets the
            # namespace's plugins, whoever submits it.
            'apiVersion': 'admissionregistration.k8s.io/v1',
            'kind': 'MutatingWebhookConfiguration',
            'metadata': {'name': f'{API_NAME}-{namespace}'},
            'webhooks': [
                {
                    'name': f'workflows.{API_GROUP}',
                    'admissionReviewVersions': ['v1'],
                    'sideEffects': 'None',
                    'failurePolicy': 'Fail',
                    'matchPolicy': 'Equivalent',
                    'timeoutSeconds': 10,
                    'namespaceSelector': {
                        'matchLabels': PIPELINES_NAMESPACE_LABELS
                    },
                    'rules': [
                        {
                            'apiGroups': ['argoproj.io'],
                            'apiVersions': ['v1alpha1'],
                            'operations': ['CREATE'],
                            'resources': ['workflows'],
                            'scope': 'Namespaced',
                        }
                    ],
                    'clientConfig': {
                        'service': {
                            'name': API_NAME,
                            'namespace': namespace,
                            'port': 443,
                            'path': '/webhooks/workflows',
                        },
                        'caBundle': base64.b64encode(ca.encode()).decode(),
                    },
                }
            ],
        },
    ]
    if metacontroller:
        result.extend(tenant_controller_resources(namespace))
    return result


def tenant_controller_resources(namespace):
    """Stock's ``pipelines-profile-controller``, natively: a metacontroller
    DecoratorController on namespaces labelled for pipelines whose sync hook is
    ``kfp-apiserver``'s plain-HTTP port, plus the NetworkPolicy stock shipped
    so only metacontroller reaches that port (where the network plugin enforces
    policies)."""
    return [
        {
            'apiVersion': 'metacontroller.k8s.io/v1alpha1',
            'kind': 'DecoratorController',
            'metadata': {'name': f'{API_NAME}-{namespace}'},
            'spec': {
                'resyncPeriodSeconds': 3600,
                'resources': [
                    {
                        'apiVersion': 'v1',
                        'resource': 'namespaces',
                        'labelSelector': {
                            'matchLabels': PIPELINES_NAMESPACE_LABELS
                        },
                    }
                ],
                'attachments': [
                    {
                        'apiVersion': api_version,
                        'resource': tenants.RESOURCES[kind],
                        # A tenant may edit its repository ConfigMap (its
                        # bucket); the others follow the platform.
                        'updateStrategy': {
                            'method': 'OnDelete'
                            if kind == 'ConfigMap'
                            else 'InPlace'
                        },
                    }
                    for api_version, kind in sorted(
                        {
                            (api_version, kind)
                            for api_version, kind, _ in tenants.SOURCES
                            + tenants.OPTIONAL_SOURCES
                        }
                    )
                ],
                'hooks': {
                    'sync': {
                        'webhook': {
                            'url': f'http://{API_NAME}.{namespace}{tenants.HOOK_PATH}'
                        }
                    }
                },
            },
        },
        {
            'apiVersion': 'networking.k8s.io/v1',
            'kind': 'NetworkPolicy',
            'metadata': {'name': f'{API_NAME}-hooks', 'namespace': namespace},
            'spec': {
                'podSelector': {'matchLabels': {'app': API_NAME}},
                'policyTypes': ['Ingress'],
                'ingress': [
                    # The aggregator and the admission webhook, from anywhere.
                    {'ports': [{'port': API_PORT, 'protocol': 'TCP'}]},
                    {
                        'from': [
                            {
                                'namespaceSelector': {
                                    'matchLabels': {
                                        'kubernetes.io/metadata.name': METACONTROLLER_NAMESPACE
                                    }
                                },
                                'podSelector': {
                                    'matchLabels': {
                                        'app.kubernetes.io/name': 'metacontroller'
                                    }
                                },
                            }
                        ],
                        'ports': [{'port': HOOK_PORT, 'protocol': 'TCP'}],
                    },
                ],
            },
        },
    ]


def pipelines_namespace(name):
    """Stock's opt-in label, which puts a namespace behind the plugin webhook
    and, with metacontroller, has the tenant hook populate it; applied server-
    side it only claims the label on an existing namespace."""
    return {
        'apiVersion': 'v1',
        'kind': 'Namespace',
        'metadata': {'name': name, 'labels': dict(PIPELINES_NAMESPACE_LABELS)},
    }


def mlflow_resources(namespace, kfp_base_url=''):
    """A single-node MLflow tracking server for the deployment plus the
    namespace's ``kfp-launcher`` ConfigMap pointing the plugin at it, the
    counterpart of stock's ``plugins.mlflow`` API-server configuration.

    No
    auth and an emptyDir store: a test and demo setting, not production.
    """
    settings = {'authType': 'none', 'injectUserEnvVars': True}
    if kfp_base_url:
        settings['kfpBaseURL'] = kfp_base_url
    return [
        {
            'apiVersion': 'apps/v1',
            'kind': 'Deployment',
            'metadata': {'name': 'mlflow', 'namespace': namespace},
            'spec': {
                'selector': {'matchLabels': {'app': 'mlflow'}},
                'template': {
                    'metadata': {'labels': {'app': 'mlflow'}},
                    'spec': {
                        'containers': [
                            {
                                'name': 'mlflow',
                                'image': MLFLOW_IMAGE,
                                'command': ['mlflow', 'server'],
                                'args': [
                                    '--host',
                                    '0.0.0.0',
                                    '--port',
                                    str(MLFLOW_PORT),
                                    '--backend-store-uri',
                                    'sqlite:////mlflow/mlflow.db',
                                    '--artifacts-destination',
                                    '/mlflow/artifacts',
                                    '--serve-artifacts',
                                    # Pods reach it by service name; MLflow 3's
                                    # host allow-list would reject that.
                                    '--disable-security-middleware',
                                ],
                                'ports': [{'containerPort': MLFLOW_PORT}],
                                'readinessProbe': {
                                    'httpGet': {
                                        'path': '/health',
                                        'port': MLFLOW_PORT,
                                    }
                                },
                                'volumeMounts': [
                                    {'name': 'store', 'mountPath': '/mlflow'}
                                ],
                            }
                        ],
                        'volumes': [{'name': 'store', 'emptyDir': {}}],
                    },
                },
            },
        },
        {
            'apiVersion': 'v1',
            'kind': 'Service',
            'metadata': {'name': 'mlflow', 'namespace': namespace},
            'spec': {
                'selector': {'app': 'mlflow'},
                'ports': [{'port': MLFLOW_PORT, 'targetPort': MLFLOW_PORT}],
            },
        },
        mlflow_launcher_config(namespace, namespace, settings),
    ]


def mlflow_launcher_config(namespace, mlflow_namespace, settings):
    return {
        'apiVersion': 'v1',
        'kind': 'ConfigMap',
        'metadata': {'name': 'kfp-launcher', 'namespace': namespace},
        'data': {
            'plugins.mlflow': json.dumps(
                {
                    'endpoint': f'http://mlflow.{mlflow_namespace}:{MLFLOW_PORT}',
                    'settings': settings,
                },
                indent=2,
            )
        },
    }


def tenant_resources(upstream, namespace, tenant, mlflow=False):
    """What a namespace needs to run pipelines under a cluster-wide controller:
    the workflow account, cache state, template offload rights, and the artifact
    repository with its credentials (the controller's own default is the
    quick-start's test plugin). Access for people comes from the aggregated
    Kubeflow roles."""
    # The platform namespace's objects as `resources()` emits them, copied the
    # way the hook copies the live ones.
    platform = {}
    for original in upstream:
        if not original:
            continue
        key = (original['kind'], original['metadata']['name'])
        if key in {
            ('Secret', 'my-minio-cred'),
            ('ConfigMap', 'artifact-repositories'),
        }:
            resource = copy.deepcopy(original)
            if resource['kind'] == 'ConfigMap':
                repository_data(resource, namespace, True)
            platform[key] = resource
    for resource in native_rbac():
        platform[(resource['kind'], resource['metadata']['name'])] = resource
    if mlflow:
        # The tenant tracks into the platform namespace's MLflow server.
        platform[('ConfigMap', 'kfp-launcher')] = mlflow_launcher_config(
            namespace,
            namespace,
            {'authType': 'none', 'injectUserEnvVars': True},
        )
    sources = [
        platform.get((kind, name))
        for _, kind, name in tenants.SOURCES + tenants.OPTIONAL_SOURCES
    ]
    return [pipelines_namespace(tenant)] + tenants.bundle(
        sources, namespace, tenant
    )


def resources(
    upstream,
    namespace,
    ui_image,
    auth_mode='token',
    userid_header=DEFAULT_USERID_HEADER,
    userid_prefix='',
    gateway=None,
    ingress_principal=DEFAULT_INGRESS_PRINCIPAL,
    mlflow=False,
    api_image='kfp-apiserver:dev',
    api_database_url=None,
    tls=None,
    metacontroller=False,
):
    if auth_mode not in AUTH_MODES:
        raise ValueError(
            f'auth_mode must be one of {AUTH_MODES}, not {auth_mode!r}'
        )
    multi_user = auth_mode == 'multi-user'
    if gateway and not multi_user:
        raise ValueError(
            'An Istio gateway is only meaningful in multi-user mode.'
        )
    if metacontroller and not multi_user:
        raise ValueError(
            'The metacontroller hook is only meaningful in multi-user mode.'
        )
    result = [pipelines_namespace(namespace)]
    for original in upstream:
        if not original:
            continue
        resource = copy.deepcopy(original)
        metadata = resource.get('metadata', {})
        if metadata.get('name') in {
            'httpbin',
            'my-httpbin-cred',
            'github.com',
            'github.com.service-account-token',
            'default.service-account-token',
            'argo-server-sso',
            'argo-workflows-webhook-clients',
            'agent-default',
            'artifactgc-default',
            'executor-default',
            'pod-manager-default',
            'workflow-manager-default',
        }:
            continue
        if resource['kind'] == 'Namespace':
            continue
        if metadata.get('namespace') == 'argo':
            metadata['namespace'] = namespace
        for subject in resource.get('subjects', []):
            if subject.get('namespace') == 'argo':
                subject['namespace'] = namespace
        if resource['kind'] == 'ConfigMap':
            repository_data(resource, namespace, multi_user)
            if metadata['name'] == 'workflow-controller-configmap':
                # The retry backoff reaches every init and wait container.
                from kfp.compiler.argo_artifacts import executor_retry_env

                resource['data']['executor'] = yaml.safe_dump(
                    {
                        'image': f'quay.io/argoproj/argoexec:{VERSION}',
                        'env': executor_retry_env(),
                    }
                )
                # Retention is explicit in the test, not racing automatic deletion.
                resource['data'].pop('retentionPolicy', None)
        if resource['kind'] == 'Deployment':
            pod = resource['spec']['template']['spec']
            scope = (
                []
                if multi_user
                else ['--namespaced', '--managed-namespace', namespace]
            )
            for container in pod['containers']:
                if container['image'].startswith('quay.io/argoproj/'):
                    container['image'] = container['image'].replace(
                        ':latest', ':' + VERSION
                    )
                if metadata['name'] == 'argo-server':
                    container['args'] = [
                        'server',
                        '--auth-mode',
                        'client',
                    ] + scope
                elif metadata['name'] == 'workflow-controller':
                    container['args'] = scope
                    container.setdefault('env', []).append(
                        {'name': 'ALWAYS_OFFLOAD_NODE_STATUS', 'value': 'true'}
                    )
                elif metadata['name'] in ('minio', 'postgres'):
                    mount = (
                        '/data'
                        if metadata['name'] == 'minio'
                        else '/var/lib/pgsql/data'
                    )
                    container.setdefault('volumeMounts', []).append(
                        {'name': 'data', 'mountPath': mount}
                    )
                    pod['volumes'] = [
                        {
                            'name': 'data',
                            'persistentVolumeClaim': {
                                'claimName': metadata['name'] + '-data'
                            },
                        }
                    ]
                    resource['spec']['strategy'] = {'type': 'Recreate'}
                    if metadata['name'] == 'minio':
                        container['lifecycle']['postStart']['exec']['command'][
                            -1
                        ] = '/data/argo-artifacts'
                    else:
                        pod['securityContext'] = {'fsGroup': 26}
        result.append(resource)
    for name in ('minio-data', 'postgres-data'):
        result.append(
            {
                'apiVersion': 'v1',
                'kind': 'PersistentVolumeClaim',
                'metadata': {'name': name, 'namespace': namespace},
                'spec': {
                    'accessModes': ['ReadWriteOnce'],
                    'resources': {'requests': {'storage': '2Gi'}},
                },
            }
        )
    for resource in native_rbac():
        resource['metadata']['namespace'] = namespace
        result.append(resource)
    if auth_mode == 'single-user':
        for role in ('argo-ui-read', 'argo-ui-edit'):
            result.append(
                {
                    'apiVersion': 'rbac.authorization.k8s.io/v1',
                    'kind': 'RoleBinding',
                    'metadata': {
                        'name': f'argo-ui-proxy-{role.removeprefix("argo-ui-")}',
                        'namespace': namespace,
                    },
                    'roleRef': {
                        'apiGroup': 'rbac.authorization.k8s.io',
                        'kind': 'Role',
                        'name': role,
                    },
                    'subjects': [
                        {'kind': 'ServiceAccount', 'name': 'argo-ui-proxy'}
                    ],
                }
            )
    if multi_user:
        result.extend(multi_user_rbac(namespace))
        if gateway:
            result.extend(
                gateway_resources(namespace, gateway, ingress_principal)
            )
    nginx = Path(__file__).with_name('nginx.conf.template').read_text()
    result.append(
        {
            'apiVersion': 'v1',
            'kind': 'ConfigMap',
            'metadata': {'name': 'kfp-argo-ui-nginx', 'namespace': namespace},
            'data': {'default.conf.template': nginx},
        }
    )
    env = [{'name': 'KFP_UI_AUTH_MODE', 'value': auth_mode}]
    if multi_user:
        # The dashboard names the namespace; the platform namespace is no default.
        env += [
            {'name': 'KFP_UI_NAMESPACE', 'value': ''},
            {'name': 'KFP_UI_USERID_HEADER', 'value': userid_header},
            {'name': 'KFP_UI_USERID_PREFIX', 'value': userid_prefix},
        ]
    else:
        env.append(
            {
                'name': 'KFP_UI_NAMESPACE',
                'valueFrom': {'fieldRef': {'fieldPath': 'metadata.namespace'}},
            }
        )
    result.append(
        {
            'apiVersion': 'apps/v1',
            'kind': 'Deployment',
            'metadata': {'name': 'kfp-argo-ui', 'namespace': namespace},
            'spec': {
                'selector': {'matchLabels': {'app': 'kfp-argo-ui'}},
                'template': {
                    'metadata': {
                        'labels': {
                            'app': 'kfp-argo-ui',
                            # The AuthorizationPolicy admitting only the
                            # gateway is enforced by this pod's sidecar.
                            **(
                                {'sidecar.istio.io/inject': 'true'}
                                if gateway
                                else {}
                            ),
                        }
                    },
                    'spec': {
                        'serviceAccountName': 'argo-ui-proxy',
                        'containers': [
                            {
                                'name': 'ui',
                                'image': ui_image,
                                'imagePullPolicy': 'IfNotPresent',
                                'ports': [{'containerPort': 8080}],
                                'env': env,
                                'readinessProbe': {
                                    'httpGet': {
                                        'path': '/argo.html',
                                        'port': 8080,
                                    }
                                },
                                'volumeMounts': [
                                    {
                                        'name': 'nginx',
                                        'mountPath': '/etc/nginx/templates',
                                        'readOnly': True,
                                    }
                                ],
                            }
                        ],
                        'volumes': [
                            {
                                'name': 'nginx',
                                'configMap': {'name': 'kfp-argo-ui-nginx'},
                            }
                        ],
                    },
                },
            },
        }
    )
    result.append(
        {
            'apiVersion': 'v1',
            'kind': 'Service',
            'metadata': {'name': 'kfp-argo-ui', 'namespace': namespace},
            'spec': {
                'selector': {'app': 'kfp-argo-ui'},
                # Named for the mesh's protocol selection.
                'ports': [{'name': 'http', 'port': 80, 'targetPort': 8080}],
            },
        }
    )
    result.extend(
        apiserver_resources(
            namespace, api_image, api_database_url, tls, metacontroller
        )
    )
    if mlflow:
        result.extend(mlflow_resources(namespace))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--namespace', default='kfp-argo')
    parser.add_argument('--ui-image', default='kfp-argo-ui:dev')
    parser.add_argument('--api-image', default='kfp-apiserver:dev')
    parser.add_argument(
        '--api-database-url',
        help='where the pipelines API keeps its tables; the default is the '
        "archive's quick-start PostgreSQL through the argo-postgres-config "
        'Secret (postgresql://..., mysql://...)',
    )
    parser.add_argument(
        '--auth-mode',
        choices=AUTH_MODES,
        default='token',
        help='single-user lets the UI proxy authenticate with its own '
        'service account so no browser token is needed (local use only); '
        'multi-user trusts the gateway identity header and authorizes per user',
    )
    parser.add_argument(
        '--userid-header',
        default=DEFAULT_USERID_HEADER,
        help='multi-user: header the authenticating gateway sets to the user',
    )
    parser.add_argument(
        '--userid-prefix',
        default='',
        help='multi-user: prefix stripped from the header value, as stock does',
    )
    parser.add_argument(
        '--istio-gateway',
        help='multi-user: emit a VirtualService at /pipeline on this '
        'namespace/name gateway and admit only the ingress principal',
    )
    parser.add_argument(
        '--ingress-principal',
        default=DEFAULT_INGRESS_PRINCIPAL,
        help='Istio principal of the ingress gateway that sets the header',
    )
    parser.add_argument(
        '--tenant',
        help='emit only what this existing namespace needs to run pipelines '
        'under the multi-user deployment in --namespace',
    )
    parser.add_argument(
        '--mlflow',
        action='store_true',
        help='also deploy an MLflow tracking server (no auth, emptyDir store) '
        'and configure the MLflow run plugin for the namespace or tenant',
    )
    parser.add_argument(
        '--metacontroller',
        action='store_true',
        help="multi-user: register the tenant sync hook with the cluster's "
        'metacontroller so every namespace labelled '
        f'{tenants.LABEL}={tenants.LABEL_VALUE} (Kubeflow profile '
        "namespaces) receives what --tenant emits, as stock's profile "
        'controller did',
    )
    args = parser.parse_args()
    url = f'https://raw.githubusercontent.com/argoproj/argo-workflows/{VERSION}/manifests/quick-start-postgres.yaml'
    with urllib.request.urlopen(url, timeout=60) as response:
        upstream = list(yaml.safe_load_all(response.read()))
    if args.tenant:
        emitted = tenant_resources(
            upstream, args.namespace, args.tenant, args.mlflow
        )
    else:
        emitted = resources(
            upstream,
            args.namespace,
            args.ui_image,
            args.auth_mode,
            args.userid_header,
            args.userid_prefix,
            args.istio_gateway,
            args.ingress_principal,
            args.mlflow,
            args.api_image,
            args.api_database_url,
            metacontroller=args.metacontroller,
        )
    print(yaml.safe_dump_all(emitted, sort_keys=False))


if __name__ == '__main__':
    main()
