# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""The aggregated API behaves like a Kubernetes API server for its three
resources: discovery, CRUD with optimistic concurrency, selectors, paging,
patches and Status errors, over SQL."""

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
