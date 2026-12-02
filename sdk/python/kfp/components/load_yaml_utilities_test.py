# Copyright 2021 The Kubeflow Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Tests for public IR component loaders and unsupported legacy formats."""

import os
import tempfile
import unittest
from typing import Optional
from unittest import mock

import yaml
from absl.testing import parameterized

from kfp import compiler, components, dsl
from kfp.dsl import placeholders, structures


@dsl.container_component
def round_trip_component(
    dataset: dsl.Input[dsl.Dataset],
    model: dsl.Output[dsl.Model],
    count: dsl.OutputPath(int),
    message: str = 'hello',
    enabled: bool = False,
    number: int = 7,
    fraction: float = 1.5,
    items: list = ['a', 2],
    config: dict = {'key': True},
    optional_dataset: Optional[dsl.Input[dsl.Dataset]] = None,
):
    return dsl.ContainerSpec(
        image='alpine',
        command=['echo'],
        args=[
            message,
            enabled,
            number,
            fraction,
            items,
            config,
            dataset.path,
            dataset.uri,
            model.path,
            model.uri,
            count,
            dsl.PIPELINE_TASK_EXECUTOR_INPUT_PLACEHOLDER,
            dsl.IfPresentPlaceholder(
                input_name='optional_dataset',
                then=[
                    dsl.ConcatPlaceholder(['--dataset=', optional_dataset.uri])
                ],
                else_=['--no-dataset'],
            ),
        ],
    )


class LoadYamlTests(parameterized.TestCase):
    def load(self, entrypoint, text, directory):
        if entrypoint == 'text':
            return components.load_component_from_text(text)
        if entrypoint == 'file':
            path = os.path.join(directory, 'input.yaml')
            with open(path, 'w') as f:
                f.write(text)
            return components.load_component_from_file(path)
        response = mock.Mock(content=text.encode('utf-8'))
        url = 'https://example.com/component.yaml'
        auth = ('user', 'password')
        with mock.patch(
            'kfp.components.load_yaml_utilities.requests.get',
            return_value=response,
        ) as get:
            try:
                return components.load_component_from_url(url, auth=auth)
            finally:
                get.assert_called_once_with(url, auth=auth)
                response.raise_for_status.assert_called_once_with()

    @parameterized.product(
        entrypoint=['text', 'file', 'url'],
        definition=[
            """name: legacy-container
inputs:
- {name: message, type: String, default: hello}
implementation:
  container:
    image: alpine
    command: [echo]
    args:
    - {inputValue: message}
""",
            """name: legacy-graph
implementation:
  graph:
    tasks: {}
    outputValues: {}
""",
            # Shapes that crashed the removed v1 loader (#13756, #13745,
            # #13781) now get the same rejection.
            """name: legacy-yaml-boolean-input-name
inputs:
- {name: on, type: String}
implementation:
  container:
    image: alpine
    command: [echo, {inputValue: on}]
""",
            """name: legacy-empty-output-type
outputs:
- {name: out, type: ''}
implementation:
  container:
    image: alpine
    command: [sh, -c, 'echo hi > $0', {outputPath: out}]
""",
            """name: legacy-if-placeholder-with-else
inputs:
- {name: x, type: String, optional: true}
implementation:
  container:
    image: alpine
    command:
    - if:
        cond: {isPresent: x}
        then: [--x, {inputValue: x}]
        else: [--no-x]
""",
        ],
    )
    def test_legacy_formats_rejected(self, entrypoint, definition):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(
                ValueError, 'PipelineSpec IR.*before upgrading'
            ):
                self.load(entrypoint, definition, directory)

    @parameterized.product(entrypoint=['text', 'file', 'url'])
    def test_uncompiled_argo_workflow_rejected(self, entrypoint):
        definition = """apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  generateName: hand-written-
spec:
  entrypoint: echo
  templates:
  - name: echo
    container:
      image: alpine
      command: [echo, hello]
"""
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(
                ValueError,
                "Workflow 'hand-written-' was not compiled by the KFP SDK",
            ):
                self.load(entrypoint, definition, directory)

    def test_cron_workflow_rejected(self):
        with self.assertRaisesRegex(ValueError, 'CronWorkflow is a schedule'):
            components.load_component_from_text(
                'apiVersion: argoproj.io/v1alpha1\nkind: CronWorkflow\n'
            )

    @parameterized.product(entrypoint=['text', 'file', 'url'])
    def test_container_component_round_trip(self, entrypoint):
        """``save_to_component_yaml`` writes a WorkflowTemplate whose one
        template declares every port; loading it gives the same interface."""
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'compiled.yaml')
            round_trip_component.component_spec.save_to_component_yaml(path)
            with open(path) as f:
                text = f.read()
            manifest = yaml.safe_load(text)
            self.assertEqual(manifest['kind'], 'WorkflowTemplate')
            # One pod; the integer output adds a scalar-validation wrapper.
            self.assertEqual(
                len(
                    [
                        t
                        for t in manifest['spec']['templates']
                        if 'container' in t
                    ]
                ),
                1,
            )
            loaded = self.load(entrypoint, text, directory)
            spec = loaded.component_spec
            self.assertIsNotNone(spec.implementation.native)
            self.assertEqual(
                spec.inputs, round_trip_component.component_spec.inputs
            )
            self.assertEqual(
                spec.outputs, round_trip_component.component_spec.outputs
            )
            self.assertEqual(
                spec.inputs['dataset'].type, 'system.Dataset@0.0.1'
            )
            self.assertTrue(spec.inputs['optional_dataset'].optional)
            self.assertEqual(spec.outputs['model'].type, 'system.Model@0.0.1')
            self.assertEqual(spec.outputs['count'].type, 'Integer')
            for name, expected in {
                'message': 'hello',
                'enabled': False,
                'number': 7,
                'fraction': 1.5,
                'items': ['a', 2],
                'config': {'key': True},
            }.items():
                self.assertEqual(spec.inputs[name].default, expected)
                self.assertTrue(spec.inputs[name].optional)
            loaded.component_spec.save_to_component_yaml(path)
            reloaded = components.load_component_from_file(path)
            self.assertEqual(reloaded.component_spec, spec)

    @parameterized.product(entrypoint=['text', 'file', 'url'])
    def test_pipeline_spec_ir_still_loads(self, entrypoint):
        """Third-party and older component files are PipelineSpec IR; they load
        with the interface and container they declare."""
        from google.protobuf import json_format

        from kfp.dsl import component_definition

        text = yaml.safe_dump(
            json_format.MessageToDict(
                component_definition.serialize(
                    round_trip_component.component_spec
                )
            ),
            sort_keys=False,
        )
        with tempfile.TemporaryDirectory() as directory:
            loaded = self.load(entrypoint, text, directory)
        spec = loaded.component_spec
        self.assertEqual(
            spec.inputs, round_trip_component.component_spec.inputs
        )
        self.assertEqual(
            spec.outputs, round_trip_component.component_spec.outputs
        )
        self.assertEqual(
            spec.implementation.container.args,
            [
                placeholders.convert_command_line_element_to_string(arg)
                for arg in round_trip_component.component_spec.implementation.container.args
            ],
        )
        self.assertEqual(
            loaded.pipeline_spec.pipeline_info.name, 'round-trip-component'
        )

    @parameterized.product(entrypoint=['text', 'file', 'url'])
    def test_compiled_pipeline_loads_as_component(self, entrypoint):
        """A WorkflowTemplate the compiler wrote is a component whose interface
        is the pipeline's; saving it writes the manifest back."""

        @dsl.container_component
        def echo(message: str, out: dsl.Output[dsl.Dataset]):
            return dsl.ContainerSpec(
                image='busybox',
                command=['sh', '-c', 'echo $0 > $1'],
                args=[message, out.path],
            )

        @dsl.pipeline(description='Echoes.')
        def pipeline(
            message: str, count: int = 2, note: Optional[str] = None
        ) -> dsl.Dataset:
            return echo(message=message).outputs['out']

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'pipeline.yaml')
            compiler.Compiler().compile(pipeline, path)
            with open(path) as stream:
                text = stream.read()
            loaded = self.load(entrypoint, text, directory)
            spec = loaded.component_spec
            self.assertEqual(loaded.name, 'pipeline')
            self.assertEqual(loaded.description, 'Echoes.')
            self.assertEqual(
                spec.inputs,
                {
                    'message': structures.InputSpec(type='String'),
                    'count': structures.InputSpec(
                        type='Integer', default=2, optional=True
                    ),
                    'note': structures.InputSpec(
                        type='String', default=None, optional=True
                    ),
                },
            )
            self.assertEqual(
                spec.outputs,
                {'Output': structures.OutputSpec(type='system.Dataset@0.0.1')},
            )
            self.assertEqual(
                spec.implementation.native.manifest, yaml.safe_load(text)
            )
            with self.assertRaisesRegex(ValueError, 'has no PipelineSpec'):
                loaded.pipeline_spec
            saved = os.path.join(directory, 'saved.yaml')
            spec.save_to_component_yaml(saved)
            reloaded = components.load_component_from_file(saved)
            self.assertEqual(reloaded.component_spec, spec)
            with self.assertRaisesRegex(
                ValueError, 'Only container component definitions'
            ):
                pipeline.component_spec.save_to_component_yaml(path)

    def test_workflow_template_stands_alone(self):
        @dsl.container_component
        def echo():
            return dsl.ContainerSpec(image='busybox', command=['true'])

        @dsl.pipeline
        def pipeline():
            echo()

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, 'pipeline.yaml')
            compiler.Compiler().compile(pipeline, path)
            with open(path) as stream:
                text = stream.read()
            with self.assertRaisesRegex(ValueError, 'stands alone'):
                components.load_component_from_text(
                    text + '\n---\nplatforms: {}\n'
                )

    def test_gcs_url(self):
        response = mock.Mock(content=b'not a pipeline')
        with (
            mock.patch(
                'kfp.components.load_yaml_utilities.requests.get',
                return_value=response,
            ) as get,
            mock.patch(
                'kfp.components.load_yaml_utilities.load_component_from_text'
            ) as load,
        ):
            components.load_component_from_url('gs://bucket/component.yaml')
        get.assert_called_once_with(
            'https://storage.googleapis.com/bucket/component.yaml', auth=None
        )
        load.assert_called_once_with('not a pipeline')

    def test_http_error_is_not_loaded(self):
        response = mock.Mock()
        response.raise_for_status.side_effect = RuntimeError('HTTP error')
        with mock.patch(
            'kfp.components.load_yaml_utilities.requests.get',
            return_value=response,
        ):
            with self.assertRaisesRegex(RuntimeError, 'HTTP error'):
                components.load_component_from_url(
                    'https://example.com/component.yaml'
                )


if __name__ == '__main__':
    unittest.main()
