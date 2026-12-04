# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Emit SQL that seeds Argo's workflow archive with synthetic finished runs, to
measure listing cost at a tenant's scale (U43).

The rows are small (one node each) and marked with the label
``pipelines.kubeflow.org/scale-seed=true``; ``--cleanup`` emits the DELETE.

    python test/scale/seed_archived_runs.py --count 10000 \\
      | kubectl -n kfp-argo exec -i deploy/postgres -- psql -U postgres -q
"""

import argparse
import datetime
import json
import uuid

PIPELINE = 'pipelines.kubeflow.org/pipeline'
EXPERIMENT = 'pipelines.kubeflow.org/experiment'
SEED = 'pipelines.kubeflow.org/scale-seed'
NAMESPACE_UUID = uuid.UUID('6f1c0c3e-5a2b-4e4e-9b7a-2b0b1e2f3a4c')


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def workflow(index, namespace, prefix, experiment, started, finished):
    uid = str(uuid.uuid5(NAMESPACE_UUID, f'{prefix}-{index}'))
    name = f'{prefix}-{index:06d}'
    labels = {
        PIPELINE: prefix,
        SEED: 'true',
        'workflows.argoproj.io/completed': 'true',
        'workflows.argoproj.io/phase': 'Succeeded',
    }
    if experiment and index % 4 == 0:
        labels[EXPERIMENT] = experiment
    node = {
        'id': name,
        'name': name,
        'displayName': name,
        'type': 'Pod',
        'templateName': 'root',
        'phase': 'Succeeded',
        'startedAt': started,
        'finishedAt': finished,
    }
    return (
        uid,
        name,
        labels,
        {
            'apiVersion': 'argoproj.io/v1alpha1',
            'kind': 'Workflow',
            'metadata': {
                'name': name,
                'namespace': namespace,
                'uid': uid,
                'creationTimestamp': started,
                'labels': labels,
                'annotations': {
                    'pipelines.kubeflow.org/display-name': f'Scale seed {index}',
                },
            },
            'spec': {
                'entrypoint': 'root',
                'templates': [
                    {'name': 'root', 'container': {'image': 'alpine'}}
                ],
            },
            'status': {
                'phase': 'Succeeded',
                'startedAt': started,
                'finishedAt': finished,
                'nodes': {name: node},
            },
        },
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--count', type=int, default=10000)
    parser.add_argument('--namespace', default='kfp-argo')
    parser.add_argument('--cluster', default='default')
    parser.add_argument('--prefix', default='scale-seed')
    parser.add_argument(
        '--experiment',
        default='',
        help='experiment label for every fourth run (an experiment uid)',
    )
    parser.add_argument(
        '--cleanup', action='store_true', help='emit the DELETE instead'
    )
    args = parser.parse_args()
    if args.cleanup:
        print(
            'DELETE FROM argo_archived_workflows WHERE uid IN (SELECT uid FROM '
            f'argo_archived_workflows_labels WHERE name = {quote(SEED)});'
        )
        return
    base = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
    print('BEGIN;')
    for index in range(args.count):
        start = base + datetime.timedelta(minutes=index)
        started = start.strftime('%Y-%m-%dT%H:%M:%SZ')
        finished = (start + datetime.timedelta(seconds=30)).strftime(
            '%Y-%m-%dT%H:%M:%SZ'
        )
        uid, name, labels, body = workflow(
            index,
            args.namespace,
            args.prefix,
            args.experiment,
            started,
            finished,
        )
        print(
            'INSERT INTO argo_archived_workflows (uid, name, phase, namespace, '
            'workflow, startedat, finishedat, clustername, instanceid, '
            f'creationtimestamp) VALUES ({quote(uid)}, {quote(name)}, '
            f"'Succeeded', {quote(args.namespace)}, {quote(json.dumps(body))}, "
            f'{quote(started)}, {quote(finished)}, {quote(args.cluster)}, '
            f"'', {quote(started)}) ON CONFLICT DO NOTHING;"
        )
        for key, value in labels.items():
            print(
                'INSERT INTO argo_archived_workflows_labels (clustername, uid, '
                f'name, value) VALUES ({quote(args.cluster)}, {quote(uid)}, '
                f'{quote(key)}, {quote(value)}) ON CONFLICT DO NOTHING;'
            )
    print('COMMIT;')


if __name__ == '__main__':
    main()
