# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Compiled WorkflowTemplates load as components (C44): a loaded single
component and a loaded pipeline run inside another pipeline, passing
parameters, a nullable output and an artifact across the inlined boundary."""

from typing import NamedTuple, Optional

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
def consume(data: dsl.Input[dsl.Dataset], n: int, label: str = 'none') -> str:
    with open(data.path) as handle:
        return f'{label}:{n}:{len(handle.read())}'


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
    """``inner`` and ``produce`` compiled to files and loaded back."""
    directory = tmp_path_factory.mktemp('loaded')
    result = {}
    for function in (inner, produce):
        path = directory / f'{function.name}.yaml'
        compiler.Compiler().compile(function, str(path))
        result[function.name] = components.load_component_from_file(str(path))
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
    assert support.node_output(support.node(raw, 'consume')) == 'loaded:12:6'
    assert support.node(raw, 'native-loaded-inner')['type'] == 'DAG'
    record(run_id=submitted.run_id, state=done.state)
