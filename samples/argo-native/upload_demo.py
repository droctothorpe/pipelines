# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Upload a compiled package as a pipeline version through the SDK client, the
way every pipeline reaches the native stack, and print the version's object
name for scripts (the browser suite's ``ARGO_VERSION_NAME``)."""

import argparse
import os
import uuid

import kfp


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package')
    parser.add_argument('--host', default=os.environ.get('KFP_TEST_HOST'))
    parser.add_argument(
        '--namespace', default=os.environ.get('KFP_TEST_NAMESPACE', 'kfp-argo')
    )
    parser.add_argument('--token', default=os.environ.get('KFP_TEST_TOKEN'))
    parser.add_argument('--name', default='Native demo')
    args = parser.parse_args()
    client = kfp.Client(
        host=args.host, namespace=args.namespace, existing_token=args.token
    )
    pipeline = client.upload_pipeline(
        args.package,
        pipeline_name=f'{args.name} {uuid.uuid4().hex[:8]}',
        namespace=args.namespace,
    )
    version = client.list_pipeline_versions(
        pipeline.pipeline_id
    ).pipeline_versions[0]
    print(version.name)


if __name__ == '__main__':
    main()
