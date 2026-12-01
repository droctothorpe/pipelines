# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Run-scoped shared workspaces using native PVC templates and pod patches."""

import copy

PATH = '/kfp-workspace'
PLACEHOLDER = '{{$.workspace_path}}'
NAME = 'kfp-workspace'
NEEDS_WORKSPACE = "any(fromJSON(inputs.parameters['kfp-workspace-strings']), {sprig.contains('/kfp-workspace', inputs.parameters[#])})"
USES_WORKSPACE = (
    NEEDS_WORKSPACE
    + " && (inputs.parameters['kfp-workspace-apply'] ?? 'true') == 'true'"
)
# Pod patch pieces for tasks that use the workspace (expr-lang fragments).
VOLUMES = "[sprig.dict('name', 'kfp-workspace', 'persistentVolumeClaim', sprig.dict('claimName', workflow.name + '-kfp-workspace'))]"
MOUNTS = "[sprig.dict('name', 'kfp-workspace', 'mountPath', '/kfp-workspace')]"


def configure(spec, workspace):
    claim = copy.deepcopy(
        workspace.get_workspace().get('kubernetes', {}).get('pvcSpecPatch', {})
    )
    modes = claim.get('accessModes')
    if (
        not isinstance(modes, list)
        or not modes
        or not all(
            mode
            in (
                'ReadWriteOnce',
                'ReadOnlyMany',
                'ReadWriteMany',
                'ReadWriteOncePod',
            )
            for mode in modes
        )
    ):
        raise ValueError(
            'Workspace PVC spec must specify accessModes in pvcSpecPatch.'
        )
    if claim.get('storageClassName') == '':
        raise ValueError(
            'Workspace storageClassName must be omitted or non-empty.'
        )
    if workspace.size.startswith('-'):
        raise ValueError('Workspace size must not be negative.')
    claim['resources'] = claim.get('resources') or {}
    claim['resources']['requests'] = claim['resources'].get('requests') or {}
    claim['resources']['requests']['storage'] = workspace.size
    for template in spec['templates']:
        for volume in template.get('volumes', []):
            if volume['name'] == NAME:
                raise ValueError(
                    'Workspace volume name conflicts with a user volume.'
                )
        for mount in template.get('container', {}).get('volumeMounts', []):
            if mount['name'] == NAME or mount['mountPath'].startswith(PATH):
                raise ValueError(
                    'Workspace path conflicts with a user volume mount.'
                )
    spec['volumeClaimTemplates'] = [{'metadata': {'name': NAME}, 'spec': claim}]
    # The workflow-level pod patch (argo_plugins.pod_patch) mounts the claim on
    # tasks that use the workspace; Argo applies template patches separately,
    # preserving dynamic resource/staging patches.
