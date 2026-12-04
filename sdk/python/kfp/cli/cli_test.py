# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Stock's CLI shell tests: noun aliases, completion, --version, the deprecated
dsl-compile entrypoint and every command's --help."""

import itertools
import os
import re
import subprocess
import sys
from unittest import mock

import click
import pytest
from click import testing

from kfp.cli import cli, compile_


def invoke(*args, catch_exceptions=False):
    return testing.CliRunner().invoke(
        cli=cli.cli, args=list(args), catch_exceptions=catch_exceptions, obj={}
    )


class TestCliNounAliases:
    def test_aliases_singular(self):
        assert invoke('component').exit_code == 0

    def test_aliases_plural(self):
        assert invoke('components').exit_code == 0

    def test_aliases_fails(self):
        result = invoke('componentss', catch_exceptions=True)
        assert result.exit_code == 2
        assert result.output == "Error: Unrecognized command 'componentss'\n"


class TestCliAutocomplete:
    @pytest.mark.parametrize('shell', ['bash', 'zsh', 'fish'])
    def test_show_autocomplete(self, shell):
        result = invoke('--show-completion', shell)
        assert cli._create_completion(shell) in result.output
        assert result.exit_code == 0

    @pytest.mark.parametrize('shell', ['bash', 'zsh', 'fish'])
    def test_install_autocomplete_with_empty_file(self, shell, tmp_path):
        with mock.patch('os.path.expanduser', return_value=str(tmp_path)):
            target = tmp_path.joinpath(*cli.SHELL_FILES[shell])
            target.parent.mkdir(parents=True, exist_ok=True)
            result = invoke('--install-completion', shell)
        assert result.exit_code == 0
        assert target.read_text().splitlines()[-1] == cli._create_completion(
            shell
        )

    @pytest.mark.parametrize(
        'shell, has_trailing_newline',
        list(itertools.product(['bash', 'zsh', 'fish'], [True, False])),
    )
    def test_install_autocomplete_with_unempty_file(
        self, shell, has_trailing_newline, tmp_path
    ):
        with mock.patch('os.path.expanduser', return_value=str(tmp_path)):
            target = tmp_path.joinpath(*cli.SHELL_FILES[shell])
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(
                'something\nsomething else'
                + ('\n' if has_trailing_newline else '')
            )
            result = invoke('--install-completion', shell)
        assert result.exit_code == 0
        lines = target.read_text().splitlines()
        assert lines[-1] == cli._create_completion(shell)
        assert lines[1] == 'something else'


def test_version():
    result = invoke('--version')
    assert result.exit_code == 0
    assert re.match(r'^kfp \d+\.\d+\.\d+.*', result.output)


class TestDeprecatedDslCompile:
    def test_deprecated_command_is_found(self):
        result = testing.CliRunner().invoke(
            cli=compile_.compile_, args=['--help'], catch_exceptions=False
        )
        assert result.exit_code == 0

    def test_deprecation_warning(self):
        # Stock ran the installed `dsl-compile` script; its console entry
        # point is kfp.cli.compile_:main, invoked here through the module.
        result = subprocess.run(
            [
                sys.executable,
                '-c',
                'from kfp.cli.compile_ import main; main()',
                '--help',
            ],
            capture_output=True,
            text=True,
            env={**os.environ, 'PYTHONWARNINGS': 'default'},
        )
        assert result.returncode == 0, result.stderr
        assert (
            '`dsl-compile` is deprecated. Please use `kfp dsl compile` instead.'
            in (result.stdout + result.stderr)
        )


def _noun_verbs():
    info = cli.cli.to_info_dict(ctx=click.Context(cli.cli))
    return [
        (noun, verb)
        for noun, body in info['commands'].items()
        for verb in body.get('commands', {})
    ]


@pytest.mark.parametrize('noun, verb', _noun_verbs())
def test_every_command_help(noun, verb):
    with mock.patch('kfp.cli.cli.client.Client'):
        result = invoke(noun, verb, '--help')
    assert result.output.startswith('Usage: ')
    assert result.exit_code == 0
