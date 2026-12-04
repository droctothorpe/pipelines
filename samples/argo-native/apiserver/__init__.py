# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""The native stack's aggregated API: experiments, pipelines and pipeline
versions as Kubernetes resources (``pipelines.kubeflow.org/v1alpha1``)
persisted in SQL instead of etcd.

The kube-apiserver authenticates and authorizes every request with the
cluster's RBAC and proxies it here over mTLS; this server only has to verify
that the caller is the aggregator (its front-proxy client certificate) and
store objects. Clients keep using plain Kubernetes API conventions, so the SDK
and the UI address ``/apis/pipelines.kubeflow.org/v1alpha1/namespaces/...``
exactly as they address ConfigMaps.
"""
