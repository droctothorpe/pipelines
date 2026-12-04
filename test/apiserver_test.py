# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""The aggregated API behaves like a Kubernetes API server for its three
resources: discovery, CRUD with optimistic concurrency, selectors, paging,
patches and Status errors, over SQL; run storage state reaches Argo's archive
rows; and the admission webhook binds run plugins into every Workflow."""

import base64
import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pytest

sys.path.insert(
    0, str(Path(__file__).resolve().parents[1] / 'samples' / 'argo-native')
)

from apiserver import server, storage_state, store  # noqa: E402

API = '/apis/pipelines.kubeflow.org/v1alpha1'


@pytest.fixture
def api():
    object_store = store.Store('sqlite://:memory:')
    running = server.serve_in_thread(object_store)
    base = f'http://127.0.0.1:{running.server_address[1]}'

    def call(
        method, path, body=None, content_type='application/json', headers=None
    ):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(
            base + path,
            data=data,
            method=method,
            headers={'Content-Type': content_type, **(headers or {})},
        )
        try:
            with urllib.request.urlopen(request) as reply:
                return reply.status, json.load(reply)
        except urllib.error.HTTPError as error:
            return error.code, json.load(error)

    yield call
    running.shutdown()
    running.server_close()


def experiment(name, display='Exp', **labels):
    return {
        'apiVersion': 'pipelines.kubeflow.org/v1alpha1',
        'kind': 'Experiment',
        'metadata': {'name': name, 'labels': labels},
        'spec': {
            'displayName': display,
            'description': '',
            'storageState': 'AVAILABLE',
        },
    }


def test_discovery_matches_kubernetes_shapes(api):
    status, groups = api('GET', '/apis')
    assert (
        status == 200
        and groups['groups'][0]['name'] == 'pipelines.kubeflow.org'
    )
    status, group = api('GET', '/apis/pipelines.kubeflow.org')
    assert group['preferredVersion'] == {
        'groupVersion': 'pipelines.kubeflow.org/v1alpha1',
        'version': 'v1alpha1',
    }
    status, resources = api('GET', API)
    assert status == 200 and resources['kind'] == 'APIResourceList'
    assert sorted(r['name'] for r in resources['resources']) == [
        'experiments',
        'pipelines',
        'pipelineversions',
        'runstoragestates',
    ]
    assert all(
        r['namespaced'] and 'patch' in r['verbs']
        for r in resources['resources']
        if r['name'] != 'runstoragestates'
    )
    status, document = api('GET', '/openapi/v2')
    assert status == 200 and document['swagger'] == '2.0'
    assert api('GET', '/healthz')[0] == 200
    status, failure = api(
        'GET',
        '/apis',
        headers={'Accept': 'application/json;g=apidiscovery.k8s.io;v=v2'},
    )
    assert status == 406 and failure['kind'] == 'Status'


def test_create_get_list_delete_round_trip(api):
    status, created = api(
        'POST', f'{API}/namespaces/team/experiments', experiment('exp-a')
    )
    assert status == 201
    metadata = created['metadata']
    assert (
        metadata['namespace'] == 'team' and metadata['resourceVersion'] == '1'
    )
    assert len(metadata['uid']) == 36 and metadata[
        'creationTimestamp'
    ].endswith('Z')
    assert created['kind'] == 'Experiment'
    status, fetched = api('GET', f'{API}/namespaces/team/experiments/exp-a')
    assert status == 200 and fetched == created
    status, duplicate = api(
        'POST', f'{API}/namespaces/team/experiments', experiment('exp-a')
    )
    assert status == 409 and duplicate['reason'] == 'AlreadyExists'
    assert duplicate['details'] == {
        'name': 'exp-a',
        'group': 'pipelines.kubeflow.org',
        'kind': 'experiments',
    }
    status, listed = api('GET', f'{API}/namespaces/team/experiments')
    assert listed['kind'] == 'ExperimentList' and [
        i['metadata']['name'] for i in listed['items']
    ] == ['exp-a']
    assert listed['metadata']['resourceVersion'] == '1'
    status, deleted = api(
        'DELETE',
        f'{API}/namespaces/team/experiments/exp-a',
        {
            'apiVersion': 'v1',
            'kind': 'DeleteOptions',
            'preconditions': {'uid': 'wrong'},
        },
    )
    assert status == 409 and deleted['reason'] == 'Conflict'
    status, deleted = api(
        'DELETE',
        f'{API}/namespaces/team/experiments/exp-a',
        {
            'apiVersion': 'v1',
            'kind': 'DeleteOptions',
            'preconditions': {'uid': metadata['uid']},
        },
    )
    assert status == 200 and deleted['status'] == 'Success'
    assert deleted['details']['uid'] == metadata['uid']
    status, missing = api('GET', f'{API}/namespaces/team/experiments/exp-a')
    assert status == 404 and missing['reason'] == 'NotFound'
    assert (
        missing['message']
        == 'experiments.pipelines.kubeflow.org "exp-a" not found'
    )


def test_validation_rejects_bad_names_kinds_and_namespaces(api):
    status, failure = api(
        'POST', f'{API}/namespaces/team/experiments', experiment('Bad_Name')
    )
    assert status == 422 and failure['reason'] == 'Invalid'
    wrong = experiment('exp-b')
    wrong['kind'] = 'Pipeline'
    status, failure = api('POST', f'{API}/namespaces/team/experiments', wrong)
    assert (
        status == 400
        and 'not a pipelines.kubeflow.org/v1alpha1 Experiment'
        in failure['message']
    )
    other = experiment('exp-c')
    other['metadata']['namespace'] = 'elsewhere'
    status, failure = api('POST', f'{API}/namespaces/team/experiments', other)
    assert (
        status == 400 and 'does not match the namespace' in failure['message']
    )
    status, failure = api(
        'POST',
        f'{API}/namespaces/team/experiments',
        experiment('exp-d', bad='a b'),
    )
    assert status == 422 and 'invalid label' in failure['message']
    status, failure = api('POST', f'{API}/experiments', experiment('exp-e'))
    assert status == 405
    status, failure = api('GET', f'{API}/namespaces/team/unknown')
    assert status == 404
    status, failure = api(
        'GET', f'{API}/namespaces/team/experiments?watch=true'
    )
    assert status == 400 and 'watch is not supported' in failure['message']


def test_generate_name_and_all_namespace_listing(api):
    body = experiment('')
    del body['metadata']['name']
    body['metadata']['generateName'] = 'experiment-'
    status, created = api('POST', f'{API}/namespaces/team/experiments', body)
    assert status == 201 and created['metadata']['name'].startswith(
        'experiment-'
    )
    assert 'generateName' not in created['metadata']
    api('POST', f'{API}/namespaces/other/experiments', experiment('exp-o'))
    status, everything = api('GET', f'{API}/experiments')
    assert sorted(i['metadata']['namespace'] for i in everything['items']) == [
        'other',
        'team',
    ]
    status, only = api(
        'GET', f'{API}/experiments?fieldSelector=metadata.namespace%3Dother'
    )
    assert [i['metadata']['name'] for i in only['items']] == ['exp-o']


def test_label_selectors_run_in_the_database(api):
    for name, labels in (
        ('a', {'pipelines.kubeflow.org/pipeline': 'p1', 'tier': 'gold'}),
        ('b', {'pipelines.kubeflow.org/pipeline': 'p2'}),
        ('c', {}),
    ):
        api(
            'POST',
            f'{API}/namespaces/team/pipelineversions',
            {
                'kind': 'PipelineVersion',
                'metadata': {'name': name, 'labels': labels},
                'spec': {'entrypoint': name},
            },
        )

    def names(selector):
        status, listed = api(
            'GET',
            f'{API}/namespaces/team/pipelineversions?labelSelector={urllib.parse.quote(selector)}',
        )
        assert status == 200, listed
        return [i['metadata']['name'] for i in listed['items']]

    assert names('pipelines.kubeflow.org/pipeline=p1') == ['a']
    assert names('pipelines.kubeflow.org/pipeline!=p1') == ['b', 'c']
    assert names('pipelines.kubeflow.org/pipeline in (p1,p2)') == ['a', 'b']
    assert names('pipelines.kubeflow.org/pipeline notin (p1)') == ['b', 'c']
    assert names('pipelines.kubeflow.org/pipeline') == ['a', 'b']
    assert names('!pipelines.kubeflow.org/pipeline') == ['c']
    assert names('pipelines.kubeflow.org/pipeline=p1,tier=gold') == ['a']
    assert names('pipelines.kubeflow.org/pipeline=p1,tier!=gold') == []
    status, failure = api(
        'GET',
        f'{API}/namespaces/team/pipelineversions?labelSelector=%3D%3Dbroken',
    )
    assert status == 422


def test_pagination_with_continue_tokens(api):
    for index in range(5):
        api(
            'POST',
            f'{API}/namespaces/team/experiments',
            experiment(f'exp-{index}'),
        )
    status, page = api('GET', f'{API}/namespaces/team/experiments?limit=2')
    assert [i['metadata']['name'] for i in page['items']] == ['exp-0', 'exp-1']
    assert page['metadata']['remainingItemCount'] == 3
    token = page['metadata']['continue']
    status, page = api(
        'GET',
        f'{API}/namespaces/team/experiments?limit=2&continue={urllib.parse.quote(token)}',
    )
    assert [i['metadata']['name'] for i in page['items']] == ['exp-2', 'exp-3']
    token = page['metadata']['continue']
    status, page = api(
        'GET',
        f'{API}/namespaces/team/experiments?limit=2&continue={urllib.parse.quote(token)}',
    )
    assert [i['metadata']['name'] for i in page['items']] == [
        'exp-4'
    ] and 'continue' not in page['metadata']
    status, failure = api(
        'GET', f'{API}/namespaces/team/experiments?limit=2&continue=garbage'
    )
    assert status == 410


def test_update_is_optimistic_and_preserves_identity(api):
    _, created = api(
        'POST',
        f'{API}/namespaces/team/experiments',
        experiment('exp-u', 'Before'),
    )
    stale = json.loads(json.dumps(created))
    created['spec']['displayName'] = 'After'
    status, updated = api(
        'PUT', f'{API}/namespaces/team/experiments/exp-u', created
    )
    assert status == 200 and updated['spec']['displayName'] == 'After'
    assert (
        updated['metadata']['resourceVersion'] == '2'
        and updated['metadata']['generation'] == 2
    )
    assert updated['metadata']['uid'] == created['metadata']['uid']
    assert (
        updated['metadata']['creationTimestamp']
        == created['metadata']['creationTimestamp']
    )
    stale['spec']['displayName'] = 'Stale'
    status, failure = api(
        'PUT', f'{API}/namespaces/team/experiments/exp-u', stale
    )
    assert status == 409 and failure['reason'] == 'Conflict'
    assert 'the object has been modified' in failure['message']
    del updated['metadata']['resourceVersion']
    updated['spec']['description'] = 'unconditional'
    status, unconditional = api(
        'PUT', f'{API}/namespaces/team/experiments/exp-u', updated
    )
    assert status == 200 and unconditional['metadata']['resourceVersion'] == '3'
    renamed = json.loads(json.dumps(unconditional))
    renamed['metadata']['name'] = 'other'
    status, failure = api(
        'PUT', f'{API}/namespaces/team/experiments/exp-u', renamed
    )
    assert status == 400
    status, failure = api(
        'PUT',
        f'{API}/namespaces/team/experiments/missing',
        experiment('missing'),
    )
    assert status == 404


def test_patches_merge_json_and_strategic(api):
    _, created = api(
        'POST',
        f'{API}/namespaces/team/experiments',
        experiment('exp-p', 'P', keep='yes'),
    )
    status, patched = api(
        'PATCH',
        f'{API}/namespaces/team/experiments/exp-p',
        {
            'spec': {'storageState': 'ARCHIVED', 'description': None},
            'metadata': {'labels': {'extra': 'x'}},
        },
        'application/merge-patch+json',
    )
    assert status == 200 and patched['spec'] == {
        'displayName': 'P',
        'storageState': 'ARCHIVED',
    }
    assert patched['metadata']['labels'] == {'keep': 'yes', 'extra': 'x'}
    assert patched['metadata']['resourceVersion'] == '2'
    status, patched = api(
        'PATCH',
        f'{API}/namespaces/team/experiments/exp-p',
        [
            {'op': 'test', 'path': '/spec/storageState', 'value': 'ARCHIVED'},
            {
                'op': 'replace',
                'path': '/spec/storageState',
                'value': 'AVAILABLE',
            },
            {'op': 'remove', 'path': '/metadata/labels/extra'},
            {
                'op': 'add',
                'path': '/metadata/annotations',
                'value': {'a~1b': '1'},
            },
        ],
        'application/json-patch+json',
    )
    assert status == 200 and patched['spec']['storageState'] == 'AVAILABLE'
    assert patched['metadata']['labels'] == {'keep': 'yes'}
    assert patched['metadata']['annotations'] == {'a~1b': '1'}
    status, failure = api(
        'PATCH',
        f'{API}/namespaces/team/experiments/exp-p',
        [{'op': 'test', 'path': '/spec/storageState', 'value': 'ARCHIVED'}],
        'application/json-patch+json',
    )
    assert status == 409
    status, patched = api(
        'PATCH',
        f'{API}/namespaces/team/experiments/exp-p',
        {'spec': {'description': 'kubectl'}},
        'application/strategic-merge-patch+json',
    )
    assert status == 200 and patched['spec']['description'] == 'kubectl'
    status, failure = api(
        'PATCH', f'{API}/namespaces/team/experiments/exp-p', {}, 'text/plain'
    )
    assert status == 415
    # Labels follow patches, so selectors see the current state.
    status, listed = api(
        'GET', f'{API}/namespaces/team/experiments?labelSelector=extra'
    )
    assert listed['items'] == []


def test_delete_collection_honours_selectors(api):
    api(
        'POST',
        f'{API}/namespaces/team/pipelines',
        {'kind': 'Pipeline', 'metadata': {'name': 'p1', 'labels': {'x': '1'}}},
    )
    api(
        'POST',
        f'{API}/namespaces/team/pipelines',
        {'kind': 'Pipeline', 'metadata': {'name': 'p2'}},
    )
    status, deleted = api(
        'DELETE', f'{API}/namespaces/team/pipelines?labelSelector=x%3D1'
    )
    assert status == 200 and [
        i['metadata']['name'] for i in deleted['items']
    ] == ['p1']
    status, listed = api('GET', f'{API}/namespaces/team/pipelines')
    assert [i['metadata']['name'] for i in listed['items']] == ['p2']


def test_large_specs_round_trip_unchanged(api):
    spec = {
        'templates': [
            {'name': f't{i}', 'container': {'image': 'x' * 100}}
            for i in range(500)
        ]
    }
    status, created = api(
        'POST',
        f'{API}/namespaces/team/pipelineversions',
        {'kind': 'PipelineVersion', 'metadata': {'name': 'big'}, 'spec': spec},
    )
    assert status == 201
    status, fetched = api('GET', f'{API}/namespaces/team/pipelineversions/big')
    assert fetched['spec'] == spec


def test_client_certificate_names_are_checked():
    class Connection:
        def getpeercert(self):
            return {'subject': ((('commonName', 'someone-else'),),)}

    class FakeServer:
        allowed_names = ('front-proxy-client',)

    handler = server.Handler.__new__(server.Handler)
    handler.server = FakeServer()
    handler.connection = Connection()
    with pytest.raises(store.ApiError) as denied:
        handler.check_client()
    assert denied.value.code == 401
    FakeServer.allowed_names = ()
    handler.check_client()
    FakeServer.allowed_names = ('someone-else',)
    handler.check_client()


def test_selector_parser_covers_kubernetes_syntax():
    parse = store.parse_label_selector
    assert parse('a=b, c!=d,e in (f, g),h notin (i),j,!k') == [
        ('a', '=', ('b',)),
        ('c', '!=', ('d',)),
        ('e', 'in', ('f', 'g')),
        ('h', 'notin', ('i',)),
        ('j', 'exists', ()),
        ('k', '!exists', ()),
    ]
    assert parse('') == []
    assert parse('a==') == [('a', '=', ('',))]
    with pytest.raises(store.ApiError):
        parse('!a=b')


class FakeLive:
    def __init__(self, workflows):
        self.workflows = workflows
        self.patches = []

    def get(self, namespace, name):
        return self.workflows.get((namespace, name))

    def patch_labels(self, namespace, name, labels):
        self.workflows[(namespace, name)]['metadata']['labels'].update(labels)
        self.patches.append((namespace, name, labels))


@pytest.fixture
def archive():
    """A store whose SQLite database also carries Argo's two archive tables."""
    object_store = store.Store('sqlite://:memory:')
    with object_store.database.transaction() as db:
        db.execute(
            'CREATE TABLE argo_archived_workflows (uid TEXT, name TEXT, phase TEXT, '
            'namespace TEXT, workflow TEXT, startedat TEXT, finishedat TEXT, '
            'clustername TEXT, instanceid TEXT, PRIMARY KEY (clustername, uid))'
        )
        db.execute(
            'CREATE TABLE argo_archived_workflows_labels (clustername TEXT, uid TEXT, '
            'name TEXT, value TEXT, PRIMARY KEY (clustername, uid, name))'
        )
        for uid, namespace in (('aged-out', 'team'), ('elsewhere', 'other')):
            db.execute(
                'INSERT INTO argo_archived_workflows VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                (
                    uid,
                    'wf-' + uid,
                    'Succeeded',
                    namespace,
                    json.dumps(
                        {
                            'metadata': {
                                'uid': uid,
                                'name': 'wf-' + uid,
                                'namespace': namespace,
                                'labels': {
                                    'pipelines.kubeflow.org/pipeline': 'p'
                                },
                            },
                            'status': {'phase': 'Succeeded'},
                        }
                    ),
                    '2026-01-01',
                    '2026-01-01',
                    'default',
                    '',
                ),
            )
            db.execute(
                'INSERT INTO argo_archived_workflows_labels VALUES (?, ?, ?, ?)',
                ('default', uid, 'pipelines.kubeflow.org/pipeline', 'p'),
            )
    live = FakeLive(
        {
            ('team', 'wf-live'): {
                'metadata': {
                    'uid': 'live',
                    'name': 'wf-live',
                    'labels': {
                        'workflows.argoproj.io/completed': 'true',
                        'workflows.argoproj.io/workflow-archiving-status': 'Archived',
                    },
                },
            },
            ('team', 'wf-running'): {
                'metadata': {
                    'uid': 'running',
                    'name': 'wf-running',
                    'labels': {},
                }
            },
        }
    )
    states = storage_state.StorageStates(
        storage_state.ArchiveRows(object_store.database), live
    )
    running = server.serve_in_thread(object_store, storage_states=states)
    base = f'http://127.0.0.1:{running.server_address[1]}'

    def call(method, path, body=None):
        request = urllib.request.Request(
            base + path,
            data=json.dumps(body).encode() if body is not None else None,
            method=method,
            headers={'Content-Type': 'application/json'},
        )
        try:
            with urllib.request.urlopen(request) as reply:
                return reply.status, json.load(reply)
        except urllib.error.HTTPError as error:
            return error.code, json.load(error)

    def row(uid):
        (body,) = object_store.database.execute(
            'SELECT workflow FROM argo_archived_workflows WHERE uid = ?', (uid,)
        ).fetchone()
        labels = object_store.database.execute(
            'SELECT name, value FROM argo_archived_workflows_labels WHERE uid = ? ORDER BY name',
            (uid,),
        ).fetchall()
        return json.loads(body)['metadata']['labels'], dict(labels)

    yield call, live, row
    running.shutdown()
    running.server_close()


def request_body(uid, state, workflow_name=None):
    spec = {'storageState': state}
    if workflow_name:
        spec['workflowName'] = workflow_name
    return {
        'apiVersion': 'pipelines.kubeflow.org/v1alpha1',
        'kind': 'RunStorageState',
        'metadata': {'name': uid},
        'spec': spec,
    }


def test_storage_state_is_written_into_the_archive_row_and_labels(archive):
    call, live, row = archive
    status, reply = call(
        'POST',
        f'{API}/namespaces/team/runstoragestates',
        request_body('aged-out', 'ARCHIVED'),
    )
    assert status == 201 and reply['status'] == {'applied': ['archive']}
    labels, table = row('aged-out')
    assert labels['pipelines.kubeflow.org/storage-state'] == 'ARCHIVED'
    assert table == {
        'pipelines.kubeflow.org/pipeline': 'p',
        'pipelines.kubeflow.org/storage-state': 'ARCHIVED',
    }
    status, reply = call(
        'POST',
        f'{API}/namespaces/team/runstoragestates',
        request_body('aged-out', 'AVAILABLE'),
    )
    assert (
        status == 201
        and row('aged-out')[1]['pipelines.kubeflow.org/storage-state']
        == 'AVAILABLE'
    )
    assert live.patches == []


def test_storage_state_refuses_other_namespaces_and_unknown_runs(archive):
    call, live, row = archive
    status, reply = call(
        'POST',
        f'{API}/namespaces/team/runstoragestates',
        request_body('elsewhere', 'ARCHIVED'),
    )
    assert status == 404 and 'not in namespace team' in reply['message']
    assert 'pipelines.kubeflow.org/storage-state' not in row('elsewhere')[1]
    status, reply = call(
        'POST',
        f'{API}/namespaces/team/runstoragestates',
        request_body('ghost', 'ARCHIVED'),
    )
    assert status == 404 and 'live or archived' in reply['message']
    status, reply = call(
        'POST',
        f'{API}/namespaces/team/runstoragestates',
        request_body('aged-out', 'GONE'),
    )
    assert status == 422
    status, reply = call('GET', f'{API}/namespaces/team/runstoragestates')
    assert status == 405


def test_storage_state_patches_live_workflows_and_requeues_archiving(archive):
    call, live, row = archive
    status, reply = call(
        'POST',
        f'{API}/namespaces/team/runstoragestates',
        request_body('live', 'ARCHIVED', 'wf-live'),
    )
    assert status == 201 and reply['status'] == {'applied': ['live']}
    assert live.patches == [
        (
            'team',
            'wf-live',
            {
                'pipelines.kubeflow.org/storage-state': 'ARCHIVED',
                'workflows.argoproj.io/workflow-archiving-status': 'Pending',
            },
        )
    ]
    # A running workflow is labelled only; Argo archives it with the label later.
    status, reply = call(
        'POST',
        f'{API}/namespaces/team/runstoragestates',
        request_body('running', 'ARCHIVED', 'wf-running'),
    )
    assert status == 201 and live.patches[-1][2] == {
        'pipelines.kubeflow.org/storage-state': 'ARCHIVED'
    }
    # A name whose uid no longer matches is ignored, not relabelled.
    status, reply = call(
        'POST',
        f'{API}/namespaces/team/runstoragestates',
        request_body('reused', 'ARCHIVED', 'wf-live'),
    )
    assert status == 404 and len(live.patches) == 2


def test_discovery_lists_the_storage_state_resource(archive):
    call, _, _ = archive
    status, resources = call('GET', API)
    entry = next(
        r for r in resources['resources'] if r['name'] == 'runstoragestates'
    )
    assert entry['verbs'] == ['create'] and entry['kind'] == 'RunStorageState'


# -- run plugins: binding on admission

from apiserver import plugins  # noqa: E402

MLFLOW = {'endpoint': 'http://mlflow', 'settings': {'authType': 'none'}}


def launcher(**configured):
    return {
        'metadata': {'name': 'kfp-launcher'},
        'data': {
            f'plugins.{name}': json.dumps(value)
            for name, value in configured.items()
        },
    }


class FakeKubernetes:
    def __init__(self, config_maps=None):
        self.config_maps = dict(config_maps or {})

    def get_config_map(self, namespace, name):
        return self.config_maps.get((namespace, name))


class Echo(plugins.Submitter):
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
    monkeypatch.setitem(plugins.SUBMITTERS, 'echo', Echo())


def compiled_workflow(**overrides):
    workflow = {
        'apiVersion': 'argoproj.io/v1alpha1',
        'kind': 'Workflow',
        'metadata': {
            'generateName': 'demo-',
            'namespace': 'team',
            'annotations': {'pipelines.kubeflow.org/display-name': 'demo'},
        },
        'spec': {
            'entrypoint': 'root',
            'podSpecPatch': '{{=toJson(... "KFP_PLUGINS" ...)}}',
            'templates': [{'name': 'root', 'container': {'image': 'x'}}],
        },
    }
    for key, value in overrides.items():
        section, _, field = key.partition('__')
        workflow[section][field] = value
    return workflow


def review(workflow, namespace='team'):
    return {
        'apiVersion': 'admission.k8s.io/v1',
        'kind': 'AdmissionReview',
        'request': {
            'uid': 'review-1',
            'operation': 'CREATE',
            'namespace': namespace,
            'object': workflow,
        },
    }


def admitted(webhook, workflow, namespace='team'):
    """The response and the workflow as the kube-apiserver would store it."""
    response = webhook.admit(review(workflow, namespace))['response']
    assert response['uid'] == 'review-1'
    stored = workflow
    if response.get('patch'):
        assert response['patchType'] == 'JSONPatch'
        operations = json.loads(base64.b64decode(response['patch']))
        stored = store.json_patch(workflow, operations)
    return response, stored


def test_webhook_binds_configured_plugins_into_every_created_workflow():
    """Stock's API server bound a namespace's plugins into every run it
    created; the webhook does it for every Workflow, whoever submits it:

    the annotation the pod patch reads, the two hooks and their
    templates.
    """
    webhook = plugins.Webhook(
        FakeKubernetes({('team', 'kfp-launcher'): launcher(mlflow=MLFLOW)})
    )
    workflow = compiled_workflow()
    response, stored = admitted(webhook, workflow)
    assert response['allowed'] is True
    assert 'warnings' not in response
    bound = json.loads(
        stored['metadata']['annotations']['pipelines.kubeflow.org/plugins']
    )
    assert bound == {
        'mlflow': {
            'endpoint': 'http://mlflow',
            'settings': {'authType': 'none', 'workspacesEnabled': False},
            'env': [],
        }
    }
    assert stored['spec']['hooks'] == {
        'kfp-plugins-start': {
            'expression': 'workflow.status == "Running"',
            'template': 'kfp-plugins-start',
        },
        'exit': {'template': 'kfp-plugins-exit'},
    }
    assert [t['name'] for t in stored['spec']['templates']] == [
        'root',
        'kfp-plugins-start',
        'kfp-plugins-exit',
    ]
    # The submitted object is not touched; only the patch describes the change.
    assert 'hooks' not in workflow['spec']
    assert len(workflow['spec']['templates']) == 1
    # Another namespace with no configuration: admitted unchanged.
    plain, same = admitted(webhook, compiled_workflow(), namespace='other')
    assert plain == {'uid': 'review-1', 'allowed': True}
    assert same == compiled_workflow()


def test_webhook_hook_templates_run_the_plugin_runtime():
    start, exit_ = plugins.hook_templates()
    for hook in (start, exit_):
        assert hook['metadata']['annotations'] == {
            'pipelines.kubeflow.org/plugin-step': 'true'
        }
        assert hook['inputs']['parameters'] == [
            {'name': 'kfp-workspace-strings', 'default': '[]'}
        ]
        assert hook['container']['image'] == 'python:3.11'
        assert hook['container']['command'][:2] == ['python', '-c']
        assert '<kfp-plugins>' in hook['container']['command'][2]
        assert [e['name'] for e in hook['container']['env']] == [
            'KFP_ARGO_RUN_UID',
            'KFP_ARGO_WORKFLOW_NAME',
            'KFP_ARGO_NAMESPACE',
            'KFP_RUN_DISPLAY_NAME',
            'KFP_PIPELINE_ID',
            'KFP_PIPELINE_VERSION_ID',
        ]
    assert start['container']['command'][3:] == ['start']
    assert start['outputs']['parameters'] == [
        {
            'name': 'plugins-output',
            'valueFrom': {'path': '/tmp/kfp_plugins/plugins-output'},
        }
    ]
    assert exit_['container']['command'][3:] == ['exit', '{{workflow.status}}']
    # The embedded module is the SDK's runtime, byte for byte.
    import zlib

    command = start['container']['command'][2]
    encoded = command[command.index("b64decode('") + 11 : command.index("'))")]
    source = zlib.decompress(base64.b64decode(encoded))
    assert source == plugins.runtime_source()
    assert b'HANDLERS' in source


def test_webhook_honours_plugins_input_and_owns_the_bound_annotation():
    webhook = plugins.Webhook(
        FakeKubernetes({('team', 'kfp-launcher'): launcher(mlflow=MLFLOW)})
    )
    named = compiled_workflow(
        metadata__annotations={
            'pipelines.kubeflow.org/plugins-input': json.dumps(
                {'mlflow': {'experiment_name': 'models'}}
            ),
            # A submitter cannot assert the bound configuration.
            'pipelines.kubeflow.org/plugins': json.dumps(
                {'mlflow': {'endpoint': 'http://evil'}}
            ),
        }
    )
    _, stored = admitted(webhook, named)
    bound = json.loads(
        stored['metadata']['annotations']['pipelines.kubeflow.org/plugins']
    )
    assert bound['mlflow']['endpoint'] == 'http://mlflow'
    assert bound['mlflow']['experiment_name'] == 'models'
    # Opted out: no annotation, no hooks, no templates; the forged one is gone.
    opted_out = compiled_workflow(
        metadata__annotations={
            'pipelines.kubeflow.org/plugins-input': json.dumps(
                {'mlflow': {'disabled': True}}
            ),
            'pipelines.kubeflow.org/plugins': '{"mlflow": {}}',
        }
    )
    response, stored = admitted(webhook, opted_out)
    assert response['allowed'] is True
    assert (
        'pipelines.kubeflow.org/plugins'
        not in stored['metadata']['annotations']
    )
    assert 'hooks' not in stored['spec']
    assert [t['name'] for t in stored['spec']['templates']] == ['root']


@pytest.mark.parametrize(
    'plugins_input, configured, message',
    [
        ({'mlflow': {'experiment': 'e'}}, True, 'Unsupported plugins_input'),
        ({'mlflow': 3}, True, 'plugins_input.mlflow must be an object'),
        ({'mystery': {}}, True, "no handler for plugin 'mystery'"),
        ({'mlflow': {'experiment_name': 'e'}}, False, 'is not configured'),
        ('not json', True, 'is not JSON'),
    ],
)
def test_webhook_denies_invalid_input_as_stock_failed_run_creation(
    plugins_input, configured, message
):
    maps = {('team', 'kfp-launcher'): launcher(mlflow=MLFLOW)}
    webhook = plugins.Webhook(FakeKubernetes(maps if configured else {}))
    text = (
        plugins_input
        if isinstance(plugins_input, str)
        else json.dumps(plugins_input)
    )
    response = webhook.admit(
        review(
            compiled_workflow(
                metadata__annotations={
                    'pipelines.kubeflow.org/plugins-input': text
                }
            )
        )
    )['response']
    assert response['allowed'] is False
    assert response['status']['code'] == 400
    assert message in response['status']['message']


def test_webhook_refuses_what_it_cannot_bind_and_warns_on_old_packages():
    webhook = plugins.Webhook(
        FakeKubernetes({('team', 'kfp-launcher'): launcher(mlflow=MLFLOW)})
    )
    # A configured plugin with no handler in the deployment.
    broken = plugins.Webhook(
        FakeKubernetes(
            {('team', 'kfp-launcher'): launcher(mlflow=MLFLOW, mystery={})}
        )
    )
    denied = broken.admit(review(compiled_workflow()))['response']
    assert denied['allowed'] is False
    assert "no handler for plugin 'mystery'" in denied['status']['message']
    # Reserved template names.
    clashing = compiled_workflow(
        spec__templates=[{'name': 'kfp-plugins-exit', 'container': {}}]
    )
    denied = webhook.admit(review(clashing))['response']
    assert denied['allowed'] is False
    assert 'reserved' in denied['status']['message']
    # A spec by reference cannot carry inline hook templates.
    referenced = compiled_workflow()
    del referenced['spec']['templates']
    referenced['spec']['workflowTemplateRef'] = {'name': 'elsewhere'}
    denied = webhook.admit(review(referenced))['response']
    assert denied['allowed'] is False
    assert 'workflowTemplateRef' in denied['status']['message']
    # Compiled before the pod patch existed: tracked run, untracked tasks.
    old = compiled_workflow(spec__podSpecPatch='')
    response, stored = admitted(webhook, old)
    assert response['allowed'] is True
    assert response['warnings'] == [
        'this pipeline was compiled without plugin support; its tasks will '
        'not be tracked by run plugins until it is recompiled'
    ]
    assert 'hooks' in stored['spec']
    # Not a Workflow, or not an AdmissionReview.
    other = webhook.admit(
        review({'kind': 'CronWorkflow', 'metadata': {}, 'spec': {}})
    )['response']
    assert other == {'uid': 'review-1', 'allowed': True}
    bad = webhook.admit({'kind': 'Status', 'request': {'uid': 'x'}})['response']
    assert bad['allowed'] is False and bad['status']['code'] == 400


def test_webhook_route_is_served_without_the_front_proxy_certificate():
    """The kube-apiserver calls admission webhooks with the TLS server
    certificate only; every other route still needs the aggregator's."""
    object_store = store.Store('sqlite://:memory:')
    webhook = plugins.Webhook(
        FakeKubernetes({('team', 'kfp-launcher'): launcher(mlflow=MLFLOW)})
    )
    running = server.serve_in_thread(object_store, webhook=webhook)
    running.verify_client = True
    running.allowed_names = ('front-proxy-client',)
    base = f'http://127.0.0.1:{running.server_address[1]}'

    class Connection:
        def getpeercert(self):
            return None

    try:
        # Plain HTTP has no peer certificate: the aggregated routes refuse.
        request = urllib.request.Request(base + API + '/experiments')
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(request)
        assert refused.value.code == 401
        request = urllib.request.Request(
            base + '/webhooks/workflows',
            data=json.dumps(review(compiled_workflow())).encode(),
            method='POST',
            headers={'Content-Type': 'application/json'},
        )
        with urllib.request.urlopen(request) as reply:
            body = json.load(reply)
        assert body['kind'] == 'AdmissionReview'
        assert body['response']['allowed'] is True
        assert body['response']['patchType'] == 'JSONPatch'
        request = urllib.request.Request(base + '/webhooks/workflows')
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(request)
        assert refused.value.code == 405
    finally:
        running.shutdown()
        running.server_close()
    # Without a webhook configured the route says so.
    bare = server.serve_in_thread(object_store)
    try:
        request = urllib.request.Request(
            f'http://127.0.0.1:{bare.server_address[1]}/webhooks/workflows',
            data=b'{}',
            method='POST',
            headers={'Content-Type': 'application/json'},
        )
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(request)
        assert refused.value.code == 501
    finally:
        bare.shutdown()
        bare.server_close()


def test_binding_follows_stock_registry_order_and_per_plugin_disable(echo):
    data = launcher(mlflow=MLFLOW, echo={'endpoint': 'http://echo'})['data']
    bound = plugins.bind_plugins(data, {'echo': {'channel': 'ops'}}, 'team')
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
    assert list(
        plugins.bind_plugins(data, {'mlflow': {'disabled': True}}, 'team')
    ) == ['echo']
    assert (
        plugins.bind_plugins(
            data,
            {'mlflow': {'disabled': True}, 'echo': {'disabled': True}},
            'team',
        )
        == {}
    )
    assert plugins.bind_plugins(None, None, 'team') == {}
    with pytest.raises(store.ApiError, match="plugin 'echo' is not configured"):
        plugins.bind_plugins(
            launcher(mlflow=MLFLOW)['data'], {'echo': {'channel': 'x'}}, 'team'
        )


def test_binding_drops_a_later_plugin_duplicate_env_var(monkeypatch, caplog):
    """Stock's dispatcher dropped a later handler's duplicate env var with an
    error log; the webhook logs and drops it the same way."""
    alpha, beta = Echo('alpha'), Echo('beta')
    alpha.name, beta.name = 'alpha', 'beta'
    monkeypatch.setitem(plugins.SUBMITTERS, 'alpha', alpha)
    monkeypatch.setitem(plugins.SUBMITTERS, 'beta', beta)
    with caplog.at_level('WARNING', logger='kfp-apiserver.plugins'):
        bound = plugins.bind_plugins(
            launcher(beta={'endpoint': 'b'}, alpha={'endpoint': 'a'})['data'],
            None,
            'team',
        )
    assert [e['name'] for e in bound['alpha']['env']] == [
        'ECHO_TOKEN',
        'SHARED',
    ]
    assert bound['beta']['env'] == []
    assert "'SHARED' from plugin 'beta' is already set by plugin 'alpha'" in (
        caplog.text
    )


def test_mlflow_binding_defaults_and_credentials_match_stock():
    # Stock's default auth is kubernetes with workspaces mapped to the namespace.
    bound = plugins.bind_plugins(
        launcher(mlflow={'endpoint': 'https://mlflow.example'})['data'],
        None,
        'team',
    )['mlflow']
    assert bound['settings'] == {
        'authType': 'kubernetes',
        'workspacesEnabled': True,
        'workspace': 'team',
    }
    basic = plugins.bind_plugins(
        launcher(
            mlflow={
                'endpoint': 'https://mlflow.example',
                'tls': {'insecureSkipVerify': True},
                'timeout': '20s',
                'settings': {
                    'authType': 'basic-auth',
                    'credentialSecretRef': {
                        'usernameKey': 'username',
                        'passwordKey': 'password',
                    },
                },
            }
        )['data'],
        None,
        'team',
    )['mlflow']
    assert basic['tls'] == {'insecureSkipVerify': True}
    assert basic['timeout'] == '20s'
    assert basic['env'] == [
        {
            'name': 'MLFLOW_TRACKING_USERNAME',
            'valueFrom': {
                'secretKeyRef': {
                    'name': 'kfp-mlflow-credentials',
                    'key': 'username',
                }
            },
        },
        {
            'name': 'MLFLOW_TRACKING_PASSWORD',
            'valueFrom': {
                'secretKeyRef': {
                    'name': 'kfp-mlflow-credentials',
                    'key': 'password',
                }
            },
        },
    ]
    for config, message in [
        (
            {'endpoint': 'https://m', 'settings': {'authType': 'bearer'}},
            'tokenKey is required',
        ),
        ({'settings': {}}, 'must have an "endpoint"'),
        (
            {'endpoint': 'https://m', 'settings': {'authType': 'magic'}},
            'Unsupported MLflow auth type',
        ),
    ]:
        with pytest.raises(store.ApiError, match=message):
            plugins.bind_plugins(launcher(mlflow=config)['data'], None, 'team')
    with pytest.raises(store.ApiError, match='must be a string'):
        plugins.bind_plugins(
            launcher(mlflow=MLFLOW)['data'],
            {'mlflow': {'experiment_name': 3}},
            'team',
        )


# -- the tenant sync hook (stock's pipelines-profile-controller)

from apiserver import tenants  # noqa: E402

ENABLED = {'pipelines.kubeflow.org/enabled': 'true'}


def platform_objects(namespace='platform', launcher=True):
    """The platform namespace's objects as the Kubernetes API returns them,
    identity and history included."""
    live = {}

    def add(api_version, kind, name, **body):
        resource = {
            'apiVersion': api_version,
            'kind': kind,
            'metadata': {
                'name': name,
                'namespace': namespace,
                'uid': 'u-' + name,
                'resourceVersion': '7',
                'managedFields': [{'manager': 'kubectl'}],
                'annotations': {
                    'kubectl.kubernetes.io/last-applied-configuration': '{}'
                },
            },
            **body,
        }
        live[(tenants.RESOURCES[kind], namespace, name)] = resource
        return resource

    rbac = 'rbac.authorization.k8s.io/v1'
    binding = {'apiGroup': 'rbac.authorization.k8s.io', 'kind': 'Role'}
    add(
        'v1',
        'ServiceAccount',
        'argo-workflow',
        secrets=[{'name': 'argo-workflow-token-abc'}],
    )
    add(rbac, 'Role', 'argo-workflow', rules=[{'verbs': ['create']}])
    add(
        rbac,
        'RoleBinding',
        'argo-workflow',
        roleRef={**binding, 'name': 'argo-workflow'},
        subjects=[{'kind': 'ServiceAccount', 'name': 'argo-workflow'}],
    )
    add('v1', 'ConfigMap', 'kfp-cache')['metadata']['labels'] = {
        'workflows.argoproj.io/configmap-type': 'Cache'
    }
    add(rbac, 'Role', 'kfp-cache', rules=[{'verbs': ['get', 'update']}])
    add(
        rbac,
        'RoleBinding',
        'kfp-cache',
        roleRef={**binding, 'name': 'kfp-cache'},
        subjects=[{'kind': 'ServiceAccount', 'name': 'argo'}],
    )
    add(rbac, 'Role', 'kfp-template-config', rules=[{'verbs': ['create']}])
    add(
        rbac,
        'RoleBinding',
        'kfp-template-config',
        roleRef={**binding, 'name': 'kfp-template-config'},
        subjects=[{'kind': 'ServiceAccount', 'name': 'argo'}],
    )
    add(
        'v1',
        'Secret',
        'my-minio-cred',
        type='Opaque',
        data={'accesskey': 'YWRtaW4=', 'secretkey': 'cGFzc3dvcmQ='},
    )
    repositories = add(
        'v1',
        'ConfigMap',
        'artifact-repositories',
        data={
            'default-v1': 's3:\n  bucket: argo-artifacts\n  endpoint: minio:9000\n'
        },
    )
    repositories['metadata']['annotations'][
        'workflows.argoproj.io/default-artifact-repository'
    ] = 'default-v1'
    if launcher:
        add(
            'v1',
            'ConfigMap',
            'kfp-launcher',
            data={'plugins.mlflow': json.dumps(MLFLOW)},
        )
    return live


class FakeNamespacedKubernetes(FakeKubernetes):
    def __init__(self, objects):
        super().__init__()
        self.objects = objects

    def get_namespaced(self, api_version, resource, namespace, name):
        return self.objects.get((resource, namespace, name))


def namespace_object(name, labels=None):
    return {
        'apiVersion': 'v1',
        'kind': 'Namespace',
        'metadata': {'name': name, 'labels': labels or {}},
    }


def sync_request(namespace):
    """What metacontroller POSTs to a DecoratorController's sync hook."""
    return {
        'controller': {'metadata': {'name': 'kfp-apiserver-platform'}},
        'object': namespace,
        'attachments': {},
    }


def test_tenant_hook_copies_the_platform_bundle_into_a_labelled_namespace():
    hook = tenants.Hook(
        FakeNamespacedKubernetes(platform_objects()), 'platform'
    )
    reply = hook.sync(sync_request(namespace_object('team-a', ENABLED)))
    attachments = reply['attachments']
    assert [(a['kind'], a['metadata']['name']) for a in attachments] == [
        ('ServiceAccount', 'argo-workflow'),
        ('Role', 'argo-workflow'),
        ('RoleBinding', 'argo-workflow'),
        ('ConfigMap', 'kfp-cache'),
        ('Role', 'kfp-cache'),
        ('RoleBinding', 'kfp-cache'),
        ('Role', 'kfp-template-config'),
        ('RoleBinding', 'kfp-template-config'),
        ('Secret', 'my-minio-cred'),
        ('ConfigMap', 'artifact-repositories'),
        ('ConfigMap', 'kfp-launcher'),
    ]
    assert all(a['metadata']['namespace'] == 'team-a' for a in attachments)
    # Only what the tenant needs: none of the platform object's identity,
    # history or token references.
    for attachment in attachments:
        assert set(attachment['metadata']) <= {
            'name',
            'namespace',
            'labels',
            'annotations',
        }
        assert 'kubectl.kubernetes.io/last-applied-configuration' not in (
            attachment['metadata'].get('annotations', {})
        )
    by_name = {(a['kind'], a['metadata']['name']): a for a in attachments}
    assert 'secrets' not in by_name[('ServiceAccount', 'argo-workflow')]
    # The workflow account is the tenant's own; the controller's is the
    # platform's.
    assert by_name[('RoleBinding', 'argo-workflow')]['subjects'] == [
        {
            'kind': 'ServiceAccount',
            'name': 'argo-workflow',
            'namespace': 'team-a',
        }
    ]
    assert by_name[('RoleBinding', 'kfp-cache')]['subjects'] == [
        {'kind': 'ServiceAccount', 'name': 'argo', 'namespace': 'platform'}
    ]
    assert (
        by_name[('RoleBinding', 'kfp-cache')]['roleRef']['name'] == 'kfp-cache'
    )
    assert by_name[('ConfigMap', 'kfp-cache')]['metadata']['labels'] == {
        'workflows.argoproj.io/configmap-type': 'Cache'
    }
    repositories = by_name[('ConfigMap', 'artifact-repositories')]
    assert repositories['metadata']['annotations'] == {
        'workflows.argoproj.io/default-artifact-repository': 'default-v1'
    }
    assert repositories['data'] == {
        'default-v1': 's3:\n  bucket: argo-artifacts\n  endpoint: minio.platform:9000\n'
    }
    assert by_name[('Secret', 'my-minio-cred')] == {
        'apiVersion': 'v1',
        'kind': 'Secret',
        'metadata': {'name': 'my-minio-cred', 'namespace': 'team-a'},
        'type': 'Opaque',
        'data': {'accesskey': 'YWRtaW4=', 'secretkey': 'cGFzc3dvcmQ='},
    }
    assert by_name[('ConfigMap', 'kfp-launcher')]['data'] == {
        'plugins.mlflow': json.dumps(MLFLOW)
    }


def test_tenant_hook_leaves_other_namespaces_and_the_platform_alone():
    hook = tenants.Hook(
        FakeNamespacedKubernetes(platform_objects()), 'platform'
    )
    assert hook.sync(sync_request(namespace_object('team-b'))) == {
        'attachments': []
    }
    assert hook.sync(
        sync_request(
            namespace_object(
                'team-b', {'pipelines.kubeflow.org/enabled': 'false'}
            )
        )
    ) == {'attachments': []}
    # The platform namespace carries the label for the webhook; it is the
    # source, not a tenant.
    assert hook.sync(sync_request(namespace_object('platform', ENABLED))) == {
        'attachments': []
    }
    # No launcher on the platform, none in the tenant.
    bare = tenants.Hook(
        FakeNamespacedKubernetes(platform_objects(launcher=False)), 'platform'
    )
    names = [
        a['metadata']['name']
        for a in bare.sync(sync_request(namespace_object('team-a', ENABLED)))[
            'attachments'
        ]
    ]
    assert len(names) == 10 and 'kfp-launcher' not in names
    # A missing required source is an error metacontroller retries, not a
    # half bundle.
    objects = platform_objects()
    del objects[('secrets', 'platform', 'my-minio-cred')]
    broken = tenants.Hook(FakeNamespacedKubernetes(objects), 'platform')
    with pytest.raises(store.ApiError) as error:
        broken.sync(sync_request(namespace_object('team-a', ENABLED)))
    assert error.value.code == 500
    assert 'Secret my-minio-cred is missing' in error.value.message
    with pytest.raises(store.ApiError) as error:
        hook.sync({'object': {}})
    assert error.value.code == 400


def test_tenant_hook_listener_serves_only_the_hook():
    """Metacontroller calls the hook over plain HTTP on its own port; that
    listener answers the hook and nothing else, and the TLS listener has no
    hook."""
    object_store = store.Store('sqlite://:memory:')
    hook = tenants.Hook(
        FakeNamespacedKubernetes(platform_objects()), 'platform'
    )
    running = server.serve_in_thread(object_store, hook=hook, hook_only=True)
    base = f'http://127.0.0.1:{running.server_address[1]}'
    try:
        request = urllib.request.Request(
            base + '/hooks/namespaces',
            data=json.dumps(
                sync_request(namespace_object('team-a', ENABLED))
            ).encode(),
            method='POST',
            headers={'Content-Type': 'application/json'},
        )
        with urllib.request.urlopen(request) as reply:
            body = json.load(reply)
        assert len(body['attachments']) == 11
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(base + '/hooks/namespaces')
        assert refused.value.code == 405
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(base + API + '/experiments')
        assert refused.value.code == 404
        with urllib.request.urlopen(base + '/healthz') as reply:
            assert json.load(reply) == {'status': 'ok'}
    finally:
        running.shutdown()
        running.server_close()
    bare = server.serve_in_thread(object_store)
    try:
        request = urllib.request.Request(
            f'http://127.0.0.1:{bare.server_address[1]}/hooks/namespaces',
            data=b'{}',
            method='POST',
            headers={'Content-Type': 'application/json'},
        )
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(request)
        assert refused.value.code == 501
    finally:
        bare.shutdown()
        bare.server_close()


# -- the database connection

EXPERIMENTS = store.RESOURCES['experiments']


def test_store_reconnects_after_the_database_goes_away(tmp_path):
    """A PostgreSQL restart closes the server's one connection; requests
    reconnect instead of failing until the pod restarts (seen after the
    deployment acceptance test's full-stack restart)."""
    object_store = store.Store(f'sqlite:///{tmp_path}/kfp.db')
    object_store.create(EXPERIMENTS, 'team', experiment('e1'))
    # The database went away.
    object_store.database.connection.close()
    listed = object_store.list(EXPERIMENTS, 'team')
    assert [item['metadata']['name'] for item in listed['items']] == ['e1']
    # A connection lost inside a transaction is not retried half-way: the
    # error surfaces, the transaction is over and the next request reconnects.
    with pytest.raises(Exception, match='closed database'):
        with object_store.database.transaction() as db:
            db.execute('SELECT 1')
            db.connection.close()
            db.execute('SELECT 1')
    assert object_store.database.connection is None
    assert object_store.database.in_transaction is False
    object_store.create(EXPERIMENTS, 'team', experiment('e2'))
    assert [
        item['metadata']['name']
        for item in object_store.list(EXPERIMENTS, 'team')['items']
    ] == ['e1', 'e2']
