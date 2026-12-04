# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Time and count the HTTP requests behind SDK run listings (U43).

KFP_TEST_HOST=... KFP_TEST_NAMESPACE=... KFP_TEST_TOKEN=... \\
  uv run python test/scale/measure_sdk_listing.py
"""

import json
import os
import time

import kfp


def measure(client, label, call):
    transport = client._run_api.transport
    original = transport.request
    counted = {'requests': 0, 'bytes': 0}

    def counting(method, path, **options):
        counted['requests'] += 1
        result = original(method, path, **options)
        counted['bytes'] += len(json.dumps(result)) if result else 0
        return result

    transport.request = counting
    try:
        start = time.perf_counter()
        response = call()
        elapsed = time.perf_counter() - start
    finally:
        transport.request = original
    print(
        json.dumps(
            {
                'listing': label,
                'seconds': round(elapsed, 2),
                'requests': counted['requests'],
                'response_mib': round(counted['bytes'] / 2**20, 1),
                'page_items': len(getattr(response, 'runs', None) or []),
                'total_size': getattr(response, 'total_size', None),
            }
        )
    )


def main():
    client = kfp.Client(
        host=os.environ['KFP_TEST_HOST'],
        namespace=os.environ.get('KFP_TEST_NAMESPACE', 'kfp-argo'),
        existing_token=os.environ.get('KFP_TEST_TOKEN'),
    )
    measure(
        client,
        'list_runs(page_size=10)',
        lambda: client.list_runs(page_size=10),
    )
    measure(
        client,
        'list_runs(page_size=10, sort_by="created_at desc")',
        lambda: client.list_runs(page_size=10, sort_by='created_at desc'),
    )
    experiment = os.environ.get('KFP_TEST_EXPERIMENT_ID')
    if experiment:
        measure(
            client,
            'list_runs(experiment_id=..., page_size=10)',
            lambda: client.list_runs(experiment_id=experiment, page_size=10),
        )
    measure(
        client,
        'list_runs(filter=display_name substring)',
        lambda: client.list_runs(
            page_size=10,
            filter=json.dumps(
                {
                    'predicates': [
                        {
                            'key': 'name',
                            'operation': 'IS_SUBSTRING',
                            'string_value': 'Scale seed 12',
                        }
                    ]
                }
            ),
        ),
    )


if __name__ == '__main__':
    main()
