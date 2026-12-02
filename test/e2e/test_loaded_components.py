# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Compiled WorkflowTemplates load as components (C44): a loaded single
component and a loaded pipeline run inside another pipeline, passing
parameters, a nullable output and an artifact across the inlined boundary."""

from typing import List, NamedTuple, Optional

import pytest
from kfp import compiler, components, dsl

from e2e import support
from e2e.support import COMPONENT


@dsl.component(**COMPONENT)
def produce(n: int, data: dsl.Output[dsl.Dataset]) -> int:
    with open(data.path, 'w') as handle:
        handle.write('x' * n)
    return n * 2


@dsl.component(**COMPONENT)
def consume(
    data: dsl.Input[dsl.Dataset],
    n: int,
    label: str = 'none',
    many: dsl.Input[List[dsl.Dataset]] = None,
) -> str:
    # An omitted optional artifact list is None, on a saved component too.
    with open(data.path) as handle:
        return f'{label}:{n}:{len(handle.read())}:{many}'


Outputs = NamedTuple(
    'Outputs', [('doubled', int), ('echo', str), ('data', dsl.Dataset)]
)


@dsl.pipeline(name='native-loaded-inner')
def inner(n: int, label: Optional[str] = None) -> Outputs:
    made = produce(n=n).set_caching_options(False)
    return Outputs(
        doubled=made.outputs['Output'], echo=label, data=made.outputs['data']
    )


@pytest.fixture(scope='module')
def loaded(tmp_path_factory):
    """``inner`` and ``produce`` compiled to files, ``consume`` saved with
    ``save_to_component_yaml``, all loaded back."""
    directory = tmp_path_factory.mktemp('loaded')
    result = {}
    for function in (inner, produce):
        path = directory / f'{function.name}.yaml'
        compiler.Compiler().compile(function, str(path))
        result[function.name] = components.load_component_from_file(str(path))
    path = directory / 'consume.yaml'
    consume.component_spec.save_to_component_yaml(str(path))
    result['consume'] = components.load_component_from_file(str(path))
    return result


@pytest.mark.full
def test_loaded_components_run_inside_a_pipeline(client, record, loaded):
    inner_component = loaded['native-loaded-inner']
    produce_component = loaded['produce']

    @dsl.pipeline(name='native-loaded-outer')
    def outer(n: int = 3) -> str:
        first = produce_component(n=n).set_caching_options(False)
        nested = inner_component(n=first.outputs['Output'], label='loaded')
        return (
            consume(
                data=nested.outputs['data'],
                n=nested.outputs['doubled'],
                label=nested.outputs['echo'],
            )
            .set_caching_options(False)
            .output
        )

    submitted, done = support.run_pipeline(client, outer)
    raw = support.workflow(client, done)
    assert done.state == 'SUCCEEDED', support.phases(raw)
    # 3 -> produce writes 3 bytes and returns 6 -> inner's produce writes 6
    # bytes and returns 12 -> consume reads the inner artifact.
    assert (
        support.node_output(support.node(raw, 'consume')) == 'loaded:12:6:None'
    )
    assert support.node(raw, 'native-loaded-inner')['type'] == 'DAG'
    record(run_id=submitted.run_id, state=done.state)


@pytest.mark.full
def test_saved_component_takes_an_artifact_and_pod_settings(
    client, record, loaded
):
    """A component saved with ``save_to_component_yaml`` is one pod: it
    receives an upstream artifact and the resources and env set on its task."""
    saved_consume = loaded['consume']

    @dsl.pipeline(name='native-saved-outer')
    def outer(n: int = 2) -> str:
        made = produce(n=n).set_caching_options(False)
        task = saved_consume(
            data=made.outputs['data'], n=made.outputs['Output'], label='saved'
        )
        return (
            task.set_cpu_limit('500m')
            .set_env_variable('KFP_LOADED', 'yes')
            .set_caching_options(False)
            .output
        )

    submitted, done = support.run_pipeline(client, outer)
    raw = support.workflow(client, done)
    assert done.state == 'SUCCEEDED', support.phases(raw)
    assert support.node_output(support.node(raw, 'consume')) == 'saved:4:2:None'
    pod = next(
        pod
        for pod in support.pods(client, raw)
        if pod['metadata']['annotations']
        .get('workflows.argoproj.io/node-name', '')
        .endswith('.consume')
    )
    main = support.main_container(pod)
    assert main['resources']['limits']['cpu'] == '500m'
    assert {'name': 'KFP_LOADED', 'value': 'yes'} in main['env']
    record(run_id=submitted.run_id, state=done.state)
