# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0

import importlib.util
from pathlib import Path

import pytest
import yaml

DEPLOY = Path(__file__).resolve().parents[1] / 'samples' / 'argo-native'

NAMESPACE_ENV = {
    'name': 'KFP_UI_NAMESPACE',
    'valueFrom': {'fieldRef': {'fieldPath': 'metadata.namespace'}},
}


def load_deployment():
    spec = importlib.util.spec_from_file_location(
        'deployment', DEPLOY / 'deploy.py'
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def proxy_bindings(result):
    return sorted(
        item['roleRef']['name']
        for item in result
        if item['kind'] == 'RoleBinding'
        and any(
            subject['name'] == 'argo-ui-proxy' for subject in item['subjects']
        )
    )


def ui_container(result):
    deployment = next(
        item
        for item in result
        if item['kind'] == 'Deployment'
        and item['metadata']['name'] == 'kfp-argo-ui'
    )
    return deployment['spec']['template']['spec']['containers'][0]


def test_isolated_client_auth_and_persistent_services():
    module = load_deployment()
    upstream = []
    for name in (
        'argo-server',
        'workflow-controller',
        'minio',
        'postgres',
        'httpbin',
    ):
        container = {
            'name': name,
            'image': 'quay.io/argoproj/example:latest',
            'lifecycle': {
                'postStart': {
                    'exec': {'command': ['mkdir', '-p', '/data/my-bucket']}
                }
            },
        }
        upstream.append(
            {
                'apiVersion': 'apps/v1',
                'kind': 'Deployment',
                'metadata': {'name': name, 'namespace': 'argo'},
                'spec': {'template': {'spec': {'containers': [container]}}},
            }
        )
    result = module.resources(upstream, 'isolated', 'ui:test')
    deployments = {
        item['metadata']['name']: item
        for item in result
        if item['kind'] == 'Deployment'
    }
    assert 'httpbin' not in deployments
    args = deployments['argo-server']['spec']['template']['spec']['containers'][
        0
    ]['args']
    assert args == [
        'server',
        '--auth-mode',
        'client',
        '--namespaced',
        '--managed-namespace',
        'isolated',
    ]
    assert (
        len(
            [item for item in result if item['kind'] == 'PersistentVolumeClaim']
        )
        == 2
    )
    for name in ('minio', 'postgres'):
        assert (
            deployments[name]['spec']['template']['spec']['volumes'][0][
                'persistentVolumeClaim'
            ]['claimName']
            == name + '-data'
        )
    proxy = deployments['kfp-argo-ui']['spec']['template']['spec']
    assert proxy['serviceAccountName'] == 'argo-ui-proxy'
    assert proxy_bindings(result) == []
    assert ui_container(result)['env'] == [
        {'name': 'KFP_UI_AUTH_MODE', 'value': 'token'},
        NAMESPACE_ENV,
    ]
    assert all(
        item['metadata'].get('namespace', 'isolated') == 'isolated'
        for item in result
    )


def test_aggregated_api_is_registered_with_the_cluster():
    """Experiments, pipelines and versions live in SQL behind an APIService:

    the kube-apiserver authenticates and authorizes, then proxies over
    TLS it verifies with the bundle the deployment generated.
    """
    import base64

    module = load_deployment()
    result = module.resources([], 'isolated', 'ui:test', api_image='api:test')
    by_kind = {}
    for item in result:
        by_kind.setdefault(item['kind'], {})[item['metadata']['name']] = item
    service = by_kind['APIService']['v1alpha1.pipelines.kubeflow.org']
    assert 'namespace' not in service['metadata']
    assert service['spec']['service'] == {
        'name': 'kfp-apiserver',
        'namespace': 'isolated',
        'port': 443,
    }
    assert service['spec']['group'] == 'pipelines.kubeflow.org'
    secret = by_kind['Secret']['kfp-apiserver-tls']
    ca = base64.b64decode(service['spec']['caBundle']).decode()
    assert ca == secret['stringData']['ca.crt']
    assert ca.startswith('-----BEGIN CERTIFICATE-----')
    assert secret['stringData']['tls.key'].startswith('-----BEGIN PRIVATE KEY')
    deployment = by_kind['Deployment']['kfp-apiserver']
    pod = deployment['spec']['template']['spec']
    assert pod['serviceAccountName'] == 'kfp-apiserver'
    container = pod['containers'][0]
    assert container['image'] == 'api:test'
    env = {entry['name']: entry for entry in container['env']}
    assert env['KFP_DB_URL']['value'] == (
        'postgresql://$(KFP_DB_USER):$(KFP_DB_PASSWORD)@postgres:5432/postgres'
    )
    assert env['KFP_DB_PASSWORD']['valueFrom']['secretKeyRef'] == {
        'name': 'argo-postgres-config',
        'key': 'password',
    }
    assert env['KFP_API_CLIENT_CA_FROM_CLUSTER']['value'] == 'true'
    assert env['KFP_API_TLS_CERT']['value'] == '/tls/tls.crt'
    assert pod['volumes'] == [
        {'name': 'tls', 'secret': {'secretName': 'kfp-apiserver-tls'}}
    ]
    # A regenerated certificate restarts the pod along with the new bundle.
    assert deployment['spec']['template']['metadata']['annotations'][
        'pipelines.kubeflow.org/tls-hash'
    ]
    # TLS for the aggregator and the admission webhook; plain HTTP for
    # metacontroller's tenant hook.
    assert by_kind['Service']['kfp-apiserver']['spec']['ports'] == [
        {'name': 'https', 'port': 443, 'targetPort': 8443},
        {'name': 'http', 'port': 80, 'targetPort': 8080},
    ]
    # The front-proxy CA lives in kube-system; a cluster role naming that one
    # ConfigMap reads it without a cross-namespace object in the bundle, and
    # the same role patches live workflows for run storage state.
    reader = by_kind['ClusterRole']['kfp-apiserver-isolated']
    assert reader['rules'] == [
        {
            'apiGroups': [''],
            'resources': ['configmaps'],
            'resourceNames': [
                'extension-apiserver-authentication',
                'kfp-launcher',
            ],
            'verbs': ['get'],
        },
        {
            'apiGroups': ['argoproj.io'],
            'resources': ['workflows'],
            'verbs': ['get', 'patch'],
        },
    ]
    binding = by_kind['ClusterRoleBinding']['kfp-apiserver-isolated']
    assert binding['subjects'] == [
        {
            'kind': 'ServiceAccount',
            'name': 'kfp-apiserver',
            'namespace': 'isolated',
        }
    ]
    custom = module.resources(
        [], 'isolated', 'ui:test', api_database_url='mysql://u:p@db/kfp'
    )
    api = next(
        item
        for item in custom
        if item['kind'] == 'Deployment'
        and item['metadata']['name'] == 'kfp-apiserver'
    )
    assert {'name': 'KFP_DB_URL', 'value': 'mysql://u:p@db/kfp'} in api['spec'][
        'template'
    ]['spec']['containers'][0]['env']
    # No WorkflowTemplate is created or granted anywhere; plugin hooks are
    # bound on admission.
    assert 'WorkflowTemplate' not in by_kind
    webhook = by_kind['MutatingWebhookConfiguration']['kfp-apiserver-isolated']
    (rule,) = webhook['webhooks']
    assert rule['name'] == 'workflows.pipelines.kubeflow.org'
    assert rule['failurePolicy'] == 'Fail'
    assert rule['sideEffects'] == 'None'
    assert rule['admissionReviewVersions'] == ['v1']
    assert rule['rules'] == [
        {
            'apiGroups': ['argoproj.io'],
            'apiVersions': ['v1alpha1'],
            'operations': ['CREATE'],
            'resources': ['workflows'],
            'scope': 'Namespaced',
        }
    ]
    # Stock's opt-in label, which Kubeflow's profile controller sets.
    assert rule['namespaceSelector'] == {
        'matchLabels': {'pipelines.kubeflow.org/enabled': 'true'}
    }
    assert rule['clientConfig']['service'] == {
        'name': 'kfp-apiserver',
        'namespace': 'isolated',
        'port': 443,
        'path': '/webhooks/workflows',
    }
    assert base64.b64decode(rule['clientConfig']['caBundle']).decode() == ca
    assert by_kind['Namespace']['isolated']['metadata']['labels'] == {
        'pipelines.kubeflow.org/enabled': 'true'
    }
    assert not any(
        'workflowtemplates' in rule.get('resources', [])
        for item in result
        if item['kind'] in ('Role', 'ClusterRole')
        for rule in item['rules']
    )


def test_single_user_mode_binds_proxy_and_publishes_mode():
    """Single-user mode is opt-in: the proxy gets namespace editor rights and the
    rendered nginx config advertises the mode and uses the pod's own token."""
    module = load_deployment()
    result = module.resources([], 'isolated', 'ui:test', 'single-user')
    assert proxy_bindings(result) == ['argo-ui-edit', 'argo-ui-read']
    assert all(
        item['metadata']['namespace'] == 'isolated'
        for item in result
        if item['kind'] == 'RoleBinding'
    )
    assert ui_container(result)['env'] == [
        {'name': 'KFP_UI_AUTH_MODE', 'value': 'single-user'},
        NAMESPACE_ENV,
    ]
    assert ui_container(result)['volumeMounts'][0]['mountPath'] == (
        '/etc/nginx/templates'
    )
    template = next(
        item
        for item in result
        if item['kind'] == 'ConfigMap'
        and item['metadata']['name'] == 'kfp-argo-ui-nginx'
    )['data']['default.conf.template']
    assert '${KFP_UI_AUTH_MODE}' in template
    assert '"namespace":"${KFP_UI_NAMESPACE}"' in template
    assert 'token $http_authorization;' in template
    assert 'default $service_account_authorization;' in template
    assert template.count('auth_request /_kfp/authorize;') == 2
    assert template.count('Authorization $upstream_authorization') == 2
    assert '$http_authorization;\n' not in template.split('map ')[0]
    with pytest.raises(ValueError):
        module.resources([], 'isolated', 'ui:test', 'anonymous')


def test_reader_cannot_mutate_and_no_cluster_admin_browser_binding():
    resources = list(
        yaml.safe_load_all((DEPLOY / 'native-rbac.yaml').read_text())
    )
    assert not any(item['kind'].startswith('ClusterRole') for item in resources)
    read = next(
        item
        for item in resources
        if item['kind'] == 'Role' and item['metadata']['name'] == 'argo-ui-read'
    )
    assert all(
        set(rule['verbs']) <= {'get', 'list', 'watch'} for rule in read['rules']
    )
    assert (
        'watch'
        in next(rule for rule in read['rules'] if 'pods' in rule['resources'])[
            'verbs'
        ]
    )
    edit = next(
        item
        for item in resources
        if item['kind'] == 'Role' and item['metadata']['name'] == 'argo-ui-edit'
    )
    metadata = next(
        rule for rule in edit['rules'] if rule['resources'] == ['configmaps']
    )
    assert 'update' in metadata['verbs'], (
        'SDK/UI archive state requires ConfigMap updates'
    )
    native = next(
        rule
        for rule in edit['rules']
        if rule['apiGroups'] == ['pipelines.kubeflow.org']
    )
    assert native['resources'] == [
        'experiments',
        'pipelines',
        'pipelineversions',
    ]
    assert set(native['verbs']) == {'create', 'update', 'patch', 'delete'}
    assert {
        'apiGroups': ['pipelines.kubeflow.org'],
        'resources': ['runstoragestates'],
        'verbs': ['create'],
    } in edit['rules']
    assert not any(
        'workflowtemplates' in rule['resources']
        for item in resources
        if item['kind'] == 'Role'
        for rule in item['rules']
    ), 'pipeline versions are not WorkflowTemplates'


def test_template_offload_grants_controller_creation_only():
    resources = list(
        yaml.safe_load_all((DEPLOY / 'native-rbac.yaml').read_text())
    )
    role = next(
        (
            r
            for r in resources
            if r['kind'] == 'Role'
            and r['metadata']['name'] == 'kfp-template-config'
        ),
        None,
    )
    assert role is not None, (
        'Large native templates require controller ConfigMap creation'
    )
    assert role['rules'] == [
        {'apiGroups': [''], 'resources': ['configmaps'], 'verbs': ['create']}
    ]
    binding = next(
        r
        for r in resources
        if r['kind'] == 'RoleBinding'
        and r['metadata']['name'] == 'kfp-template-config'
    )
    assert binding['subjects'] == [{'kind': 'ServiceAccount', 'name': 'argo'}]
    workflow = next(
        r
        for r in resources
        if r['kind'] == 'Role' and r['metadata']['name'] == 'argo-workflow'
    )
    assert workflow['rules'] == [
        {
            'apiGroups': ['argoproj.io'],
            'resources': ['workflowtaskresults'],
            'verbs': ['create', 'patch'],
        }
    ]


def multi_user(**kwargs):
    module = load_deployment()
    upstream = []
    for name in ('argo-server', 'workflow-controller'):
        upstream.append(
            {
                'apiVersion': 'apps/v1',
                'kind': 'Deployment',
                'metadata': {'name': name, 'namespace': 'argo'},
                'spec': {
                    'template': {
                        'spec': {
                            'containers': [
                                {
                                    'name': name,
                                    'image': 'quay.io/argoproj/example:latest',
                                }
                            ]
                        }
                    }
                },
            }
        )
    upstream.append(
        {
            'apiVersion': 'v1',
            'kind': 'ConfigMap',
            'metadata': {
                'name': 'workflow-controller-configmap',
                'namespace': 'argo',
            },
            'data': {
                'artifactRepository': 's3:\n  endpoint: minio:9000\n  bucket: my-bucket\n'
            },
        }
    )
    upstream.append(
        {
            'apiVersion': 'v1',
            'kind': 'Secret',
            'metadata': {'name': 'my-minio-cred', 'namespace': 'argo'},
            'stringData': {'accesskey': 'admin', 'secretkey': 'password'},
        }
    )
    upstream.append(
        {
            'apiVersion': 'v1',
            'kind': 'ConfigMap',
            'metadata': {
                'name': 'artifact-repositories',
                'namespace': 'argo',
                'annotations': {
                    'workflows.argoproj.io/default-artifact-repository': 'default-v1'
                },
            },
            'data': {
                'default-v1': 's3:\n  endpoint: minio:9000\n  bucket: my-bucket\n'
            },
        }
    )
    return (
        module,
        upstream,
        module.resources(
            upstream, 'platform', 'ui:test', 'multi-user', **kwargs
        ),
    )


def test_multi_user_mode_runs_cluster_wide_and_authorizes_per_user():
    """The stock multi-user model: Argo manages every namespace, the proxy acts
    with a cluster-scoped account after a SubjectAccessReview for the user the
    gateway names, and Kubeflow namespace members get rights by aggregation."""
    module, _, result = multi_user()
    by_kind = {}
    for item in result:
        by_kind.setdefault(item['kind'], {})[item['metadata']['name']] = item
    for name in ('argo-server', 'workflow-controller'):
        args = by_kind['Deployment'][name]['spec']['template']['spec'][
            'containers'
        ][0]['args']
        assert '--namespaced' not in args and '--managed-namespace' not in args
    assert by_kind['Deployment']['argo-server']['spec']['template']['spec'][
        'containers'
    ][0]['args'] == ['server', '--auth-mode', 'client']
    repository = by_kind['ConfigMap']['workflow-controller-configmap']['data'][
        'artifactRepository'
    ]
    assert 'endpoint: minio.platform:9000' in repository
    assert 'bucket: argo-artifacts' in repository
    # argoexec retries artifact loads and saves in-line with this backoff (L21).
    from kfp.compiler.argo_artifacts import executor_retry_env

    executor = yaml.safe_load(
        by_kind['ConfigMap']['workflow-controller-configmap']['data'][
            'executor'
        ]
    )
    assert executor['env'] == executor_retry_env()
    assert executor['env'][0] == {
        'name': 'EXECUTOR_RETRY_BACKOFF_STEPS',
        'value': '8',
    }
    proxy = by_kind['ClusterRole']['argo-ui-proxy']
    assert {
        'apiGroups': ['authorization.k8s.io'],
        'resources': ['subjectaccessreviews'],
        'verbs': ['create'],
    } in proxy['rules']
    assert module.role_rules('argo-ui-edit')[0] in proxy['rules']
    binding = by_kind['ClusterRoleBinding']['argo-ui-proxy']
    assert binding['subjects'] == [
        {
            'kind': 'ServiceAccount',
            'name': 'argo-ui-proxy',
            'namespace': 'platform',
        }
    ]
    assert proxy_bindings(result) == []
    view = by_kind['ClusterRole']['kfp-native-view']
    edit = by_kind['ClusterRole']['kfp-native-edit']
    assert view['metadata']['labels'] == {
        'rbac.authorization.kubeflow.org/aggregate-to-kubeflow-view': 'true'
    }
    assert edit['metadata']['labels'] == {
        'rbac.authorization.kubeflow.org/aggregate-to-kubeflow-edit': 'true'
    }
    assert view['rules'] == module.role_rules('argo-ui-read')
    assert edit['rules'] == module.role_rules(
        'argo-ui-read'
    ) + module.role_rules('argo-ui-edit')
    assert all(
        set(rule['verbs']) <= {'get', 'list', 'watch'} for rule in view['rules']
    )
    assert ui_container(result)['env'] == [
        {'name': 'KFP_UI_AUTH_MODE', 'value': 'multi-user'},
        {'name': 'KFP_UI_NAMESPACE', 'value': ''},
        {'name': 'KFP_UI_USERID_HEADER', 'value': 'kubeflow-userid'},
        {'name': 'KFP_UI_USERID_PREFIX', 'value': ''},
    ]
    assert 'VirtualService' not in by_kind
    env = ui_container(
        module.resources(
            [],
            'platform',
            'ui:test',
            'multi-user',
            userid_header='x-goog-authenticated-user-email',
            userid_prefix='accounts.google.com:',
        )
    )['env']
    assert {
        'name': 'KFP_UI_USERID_PREFIX',
        'value': 'accounts.google.com:',
    } in env


def test_multi_user_gateway_serves_pipeline_prefix_from_the_ingress_only():
    module, _, result = multi_user(gateway='kubeflow/kubeflow-gateway')
    virtual_service = next(
        item for item in result if item['kind'] == 'VirtualService'
    )
    assert virtual_service['metadata']['namespace'] == 'platform'
    route = virtual_service['spec']['http'][0]
    assert virtual_service['spec']['gateways'] == ['kubeflow/kubeflow-gateway']
    # The policy below applies through the UI pod's own sidecar.
    ui = next(
        r
        for r in result
        if r['kind'] == 'Deployment' and r['metadata']['name'] == 'kfp-argo-ui'
    )
    assert (
        ui['spec']['template']['metadata']['labels']['sidecar.istio.io/inject']
        == 'true'
    )
    assert route['match'] == [{'uri': {'prefix': '/pipeline'}}]
    assert route['route'][0]['destination'] == {
        'host': 'kfp-argo-ui.platform.svc.cluster.local',
        'port': {'number': 80},
    }
    policy = next(
        item for item in result if item['kind'] == 'AuthorizationPolicy'
    )
    assert policy['spec']['selector'] == {'matchLabels': {'app': 'kfp-argo-ui'}}
    assert policy['spec']['rules'] == [
        {
            'from': [
                {
                    'source': {
                        'principals': [
                            'cluster.local/ns/istio-system/sa/istio-ingressgateway-service-account'
                        ]
                    }
                }
            ]
        }
    ]
    with pytest.raises(ValueError):
        module.resources(
            [],
            'platform',
            'ui:test',
            'token',
            gateway='kubeflow/kubeflow-gateway',
        )


def test_tenant_bundle_prepares_a_namespace_for_the_cluster_wide_controller():
    module, upstream, _ = multi_user()
    result = module.tenant_resources(upstream, 'platform', 'team-a')
    assert all(
        item['metadata'].get('namespace', item['metadata']['name']) == 'team-a'
        for item in result
    )
    names = sorted((item['kind'], item['metadata']['name']) for item in result)
    assert names == [
        ('ConfigMap', 'artifact-repositories'),
        ('ConfigMap', 'kfp-cache'),
        ('Namespace', 'team-a'),
        ('Role', 'argo-workflow'),
        ('Role', 'kfp-cache'),
        ('Role', 'kfp-template-config'),
        ('RoleBinding', 'argo-workflow'),
        ('RoleBinding', 'kfp-cache'),
        ('RoleBinding', 'kfp-template-config'),
        ('Secret', 'my-minio-cred'),
        ('ServiceAccount', 'argo-workflow'),
    ]
    # The label puts the tenant behind the plugin webhook; applied server-side
    # it only claims that label on the profile's existing namespace.
    assert result[0] == {
        'apiVersion': 'v1',
        'kind': 'Namespace',
        'metadata': {
            'name': 'team-a',
            'labels': {'pipelines.kubeflow.org/enabled': 'true'},
        },
    }
    offload = next(
        item
        for item in result
        if item['kind'] == 'RoleBinding'
        and item['metadata']['name'] == 'kfp-template-config'
    )
    assert offload['subjects'] == [
        {'kind': 'ServiceAccount', 'name': 'argo', 'namespace': 'platform'}
    ]
    assert not any('argo-ui' in item['metadata']['name'] for item in result)
    repositories = next(
        item
        for item in result
        if item['metadata']['name'] == 'artifact-repositories'
    )
    assert repositories['metadata']['annotations'] == {
        'workflows.argoproj.io/default-artifact-repository': 'default-v1'
    }
    assert 'endpoint: minio.platform:9000' in repositories['data']['default-v1']
    assert 'bucket: argo-artifacts' in repositories['data']['default-v1']


def test_metacontroller_registers_the_tenant_hook_on_labelled_namespaces():
    """Stock's pipelines-profile-controller, natively: a DecoratorController on
    namespaces carrying stock's opt-in label whose sync hook is the API
    server's plain port, reading the platform's sources by name."""
    module, upstream, result = multi_user(metacontroller=True)
    by_kind = {}
    for item in result:
        by_kind.setdefault(item['kind'], {})[item['metadata']['name']] = item
    controller = by_kind['DecoratorController']['kfp-apiserver-platform']
    assert controller['spec']['resources'] == [
        {
            'apiVersion': 'v1',
            'resource': 'namespaces',
            'labelSelector': {
                'matchLabels': {'pipelines.kubeflow.org/enabled': 'true'}
            },
        }
    ]
    assert controller['spec']['hooks'] == {
        'sync': {
            'webhook': {'url': 'http://kfp-apiserver.platform/hooks/namespaces'}
        }
    }
    assert controller['spec']['resyncPeriodSeconds'] == 3600
    # A tenant may change its repository ConfigMap (its bucket) and keep it.
    assert {
        a['resource']: a['updateStrategy']['method']
        for a in controller['spec']['attachments']
    } == {
        'configmaps': 'OnDelete',
        'rolebindings': 'InPlace',
        'roles': 'InPlace',
        'secrets': 'InPlace',
        'serviceaccounts': 'InPlace',
    }
    container = by_kind['Deployment']['kfp-apiserver']['spec']['template'][
        'spec'
    ]['containers'][0]
    assert container['ports'] == [
        {'name': 'https', 'containerPort': 8443},
        {'name': 'hooks', 'containerPort': 8080},
    ]
    env = {item['name']: item for item in container['env']}
    assert env['KFP_HOOK_PORT']['value'] == '8080'
    assert env['KFP_NAMESPACE']['valueFrom'] == {
        'fieldRef': {'fieldPath': 'metadata.namespace'}
    }
    rules = {
        (rule['apiGroups'][0], rule['resources'][0]): sorted(
            rule['resourceNames']
        )
        for rule in by_kind['Role']['kfp-apiserver-tenants']['rules']
    }
    assert rules == {
        ('', 'serviceaccounts'): ['argo-workflow'],
        ('rbac.authorization.k8s.io', 'roles'): [
            'argo-workflow',
            'kfp-cache',
            'kfp-template-config',
        ],
        ('rbac.authorization.k8s.io', 'rolebindings'): [
            'argo-workflow',
            'kfp-cache',
            'kfp-template-config',
        ],
        ('', 'configmaps'): [
            'artifact-repositories',
            'kfp-cache',
            'kfp-launcher',
        ],
        ('', 'secrets'): ['my-minio-cred'],
    }
    assert all(
        rule['verbs'] == ['get']
        for rule in by_kind['Role']['kfp-apiserver-tenants']['rules']
    )
    assert by_kind['RoleBinding']['kfp-apiserver-tenants']['subjects'] == [
        {'kind': 'ServiceAccount', 'name': 'kfp-apiserver'}
    ]
    # As stock: only metacontroller reaches the hook port; the TLS port stays
    # open to the aggregator and the admission webhook.
    policy = by_kind['NetworkPolicy']['kfp-apiserver-hooks']['spec']
    assert policy['podSelector'] == {'matchLabels': {'app': 'kfp-apiserver'}}
    open_rule, hook_rule = policy['ingress']
    assert open_rule == {'ports': [{'port': 8443, 'protocol': 'TCP'}]}
    assert hook_rule['ports'] == [{'port': 8080, 'protocol': 'TCP'}]
    (source,) = hook_rule['from']
    assert source['namespaceSelector']['matchLabels'] == {
        'kubernetes.io/metadata.name': 'metacontroller'
    }
    assert source['podSelector']['matchLabels'] == {
        'app.kubernetes.io/name': 'metacontroller'
    }
    # Without the flag nothing needs metacontroller's CRD; the hook port and
    # its Role are harmless and always present.
    plain = multi_user()[2]
    assert not any(
        item['kind'] in ('DecoratorController', 'NetworkPolicy')
        for item in plain
    )
    assert 'kfp-apiserver-tenants' in {
        item['metadata']['name'] for item in plain if item['kind'] == 'Role'
    }
    with pytest.raises(ValueError, match='multi-user'):
        module.resources(upstream, 'platform', 'ui:test', metacontroller=True)


def test_tenant_bundle_is_the_hook_bundle():
    """`--tenant` and the live hook copy the same sources the same way, so a
    platform without metacontroller applies exactly what one with it gets."""
    module, upstream, result = multi_user(mlflow=True)
    platform = {
        (item['kind'], item['metadata']['name']): item
        for item in result
        if item['metadata'].get('namespace') == 'platform'
    }
    tenants = module.tenants
    sources = [
        platform[(kind, name)]
        for _, kind, name in tenants.SOURCES + tenants.OPTIONAL_SOURCES
    ]
    offline = module.tenant_resources(
        upstream, 'platform', 'team-a', mlflow=True
    )
    assert offline[1:] == tenants.bundle(sources, 'platform', 'team-a')
    assert [item['metadata']['name'] for item in offline[1:]] == [
        name for _, _, name in tenants.SOURCES + tenants.OPTIONAL_SOURCES
    ]
    launcher = offline[-1]
    assert launcher['kind'] == 'ConfigMap'
    assert launcher['metadata'] == {
        'name': 'kfp-launcher',
        'namespace': 'team-a',
    }
    assert 'http://mlflow.platform:5000' in launcher['data']['plugins.mlflow']
