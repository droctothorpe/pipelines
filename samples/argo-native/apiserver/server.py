# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""HTTP surface of the aggregated API: discovery, the resource routes, and the
front-proxy client-certificate check that proves a request came through the
kube-apiserver, which has already authenticated and authorized it."""

import json
import logging
import ssl
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from . import plugins, storage_state, store, tenants
from .store import API_VERSION, GROUP, RESOURCES, VERSION, ApiError

log = logging.getLogger('kfp-apiserver')

AGGREGATED_DISCOVERY = 'apidiscovery.k8s.io'


def api_group():
    version = {'groupVersion': API_VERSION, 'version': VERSION}
    return {
        'kind': 'APIGroup',
        'apiVersion': 'v1',
        'name': GROUP,
        'versions': [version],
        'preferredVersion': version,
    }


def api_resources():
    return {
        'kind': 'APIResourceList',
        'apiVersion': 'v1',
        'groupVersion': API_VERSION,
        'resources': [
            {
                'name': resource.plural,
                'singularName': resource.singular,
                'namespaced': True,
                'kind': resource.kind,
                'verbs': [
                    'create',
                    'delete',
                    'deletecollection',
                    'get',
                    'list',
                    'patch',
                    'update',
                ],
                'shortNames': list(resource.short_names),
                'storageVersionHash': '',
            }
            for resource in RESOURCES.values()
        ]
        + [
            {
                'name': storage_state.RESOURCE_PLURAL,
                'singularName': 'runstoragestate',
                'namespaced': True,
                'kind': storage_state.RESOURCE_KIND,
                'verbs': ['create'],
            }
        ],
    }


def openapi_v2():
    """Enough of a document for the aggregator to merge without complaint."""
    definitions = {}
    for resource in RESOURCES.values():
        key = f'org.kubeflow.pipelines.{VERSION}.{resource.kind}'
        definitions[key] = {
            'type': 'object',
            'x-kubernetes-group-version-kind': [
                {'group': GROUP, 'version': VERSION, 'kind': resource.kind}
            ],
            'properties': {
                'apiVersion': {'type': 'string'},
                'kind': {'type': 'string'},
                'metadata': {'type': 'object'},
                'spec': {'type': 'object'},
            },
        }
    return {
        'swagger': '2.0',
        'info': {'title': 'Kubeflow Pipelines native API', 'version': VERSION},
        'paths': {},
        'definitions': definitions,
    }


class Handler(BaseHTTPRequestHandler):
    server_version = 'kfp-apiserver'
    protocol_version = 'HTTP/1.1'

    # -- plumbing

    def log_message(self, format, *args):
        log.info(
            '%s %s %s user=%s',
            self.command,
            self.path,
            args[1] if len(args) > 1 else '',
            self.headers.get('X-Remote-User', '-'),
        )

    def send_json(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(data)))
        self.send_header('Cache-Control', 'no-cache, private')
        self.end_headers()
        self.wfile.write(data)

    def read_body(self):
        length = int(self.headers.get('Content-Length') or 0)
        raw = self.rfile.read(length) if length else b''
        if not raw:
            return None
        try:
            return json.loads(raw)
        except ValueError as error:
            raise ApiError(400, 'BadRequest', f'invalid JSON body: {error}')

    def check_client(self):
        """The TLS handshake verified any certificate presented against the
        aggregator's front-proxy CA; one must have been presented, and its
        common name must be one the cluster allows to assert identities."""
        peer = getattr(self.connection, 'getpeercert', None)
        certificate = (peer() if peer else None) or {}
        if not certificate:
            raise ApiError(
                401,
                'Unauthorized',
                'a front-proxy client certificate is required',
            )
        allowed = self.server.allowed_names
        if not allowed:
            return
        names = {
            value
            for entry in certificate.get('subject', ())
            for key, value in entry
            if key == 'commonName'
        }
        if not names & set(allowed):
            raise ApiError(
                401,
                'Unauthorized',
                f'client certificate {sorted(names)} is not an allowed '
                f'front-proxy name {sorted(allowed)}',
            )

    # -- verbs

    def do_GET(self):
        self.dispatch('GET')

    def do_POST(self):
        self.dispatch('POST')

    def do_PUT(self):
        self.dispatch('PUT')

    def do_PATCH(self):
        self.dispatch('PATCH')

    def do_DELETE(self):
        self.dispatch('DELETE')

    def dispatch(self, method):
        try:
            # The plain hook listener serves metacontroller and nothing else.
            if self.server.hook_only and urlsplit(self.path).path not in (
                tenants.HOOK_PATH,
                '/healthz',
            ):
                raise ApiError(404, 'NotFound', 'not served on this port')
            # The kube-apiserver calls admission webhooks without the
            # front-proxy certificate; that route is authenticated by the TLS
            # server certificate alone and mutates nothing but the request.
            if self.server.verify_client and not self.path.startswith(
                plugins.WEBHOOK_PATH
            ):
                self.check_client()
            code, body = self.route(method)
            self.send_json(code, body)
        except ApiError as error:
            self.send_json(error.code, error.status())
        except Exception:  # pragma: no cover - defensive
            log.exception('request failed')
            self.send_json(
                500,
                ApiError(500, 'InternalError', 'internal error').status(),
            )

    def route(self, method):
        url = urlsplit(self.path)
        query = {k: v[-1] for k, v in parse_qs(url.query).items()}
        segments = [unquote(s) for s in url.path.split('/') if s]
        if method == 'GET' and segments in (['healthz'], ['readyz'], ['livez']):
            return 200, {'status': 'ok'}
        if method == 'GET' and segments == ['openapi', 'v2']:
            return 200, openapi_v2()
        if url.path == plugins.WEBHOOK_PATH:
            if method != 'POST':
                raise ApiError(
                    405, 'MethodNotAllowed', 'admission reviews are POSTed'
                )
            if self.server.webhook is None:
                raise ApiError(
                    501,
                    'NotImplemented',
                    'the plugin webhook is not configured on this server',
                )
            body = self.read_body()
            if body is None:
                raise ApiError(
                    400, 'BadRequest', 'an AdmissionReview is required'
                )
            return 200, self.server.webhook.admit(body)
        if url.path == tenants.HOOK_PATH:
            if method != 'POST':
                raise ApiError(
                    405, 'MethodNotAllowed', 'sync requests are POSTed'
                )
            if self.server.hook is None:
                raise ApiError(
                    501,
                    'NotImplemented',
                    'the tenant hook is not configured on this server',
                )
            body = self.read_body()
            if body is None:
                raise ApiError(400, 'BadRequest', 'a sync request is required')
            return 200, self.server.hook.sync(body)
        if method == 'GET' and segments == ['apis']:
            if AGGREGATED_DISCOVERY in self.headers.get('Accept', ''):
                # Legacy discovery serves this group; the aggregator falls back.
                raise ApiError(406, 'NotAcceptable', 'aggregated discovery')
            return 200, {
                'kind': 'APIGroupList',
                'apiVersion': 'v1',
                'groups': [api_group()],
            }
        if method == 'GET' and segments == ['apis', GROUP]:
            return 200, api_group()
        if method == 'GET' and segments == ['apis', GROUP, VERSION]:
            return 200, api_resources()
        if segments[:3] != ['apis', GROUP, VERSION]:
            raise ApiError(
                404, 'NotFound', f'the path {url.path} is not served'
            )
        rest = segments[3:]
        namespace = None
        if rest[:1] == ['namespaces'] and len(rest) >= 3:
            namespace = rest[1]
            rest = rest[2:]
        if (
            not rest
            or (
                rest[0] not in RESOURCES
                and rest[0] != storage_state.RESOURCE_PLURAL
            )
            or len(rest) > 2
        ):
            raise ApiError(
                404,
                'NotFound',
                f'the server could not find the requested resource at {url.path}',
            )
        if rest[0] == storage_state.RESOURCE_PLURAL:
            if method != 'POST' or len(rest) != 1 or namespace is None:
                raise ApiError(
                    405,
                    'MethodNotAllowed',
                    f'{storage_state.RESOURCE_PLURAL} only accept create in a namespace',
                )
            if self.server.storage_states is None:
                raise ApiError(
                    501,
                    'NotImplemented',
                    'run storage state is not configured on this server',
                )
            body = self.read_body()
            if body is None:
                raise ApiError(400, 'BadRequest', 'a request body is required')
            return 201, self.server.storage_states.apply(namespace, body)
        resource = RESOURCES[rest[0]]
        name = rest[1] if len(rest) == 2 else None
        if query.get('watch') == 'true' or query.get('watch') == '1':
            raise ApiError(
                400,
                'BadRequest',
                'watch is not supported by the native pipelines API; list '
                'and poll instead',
            )
        if method == 'GET':
            if name is None:
                return 200, self.server.store.list(
                    resource,
                    namespace,
                    query.get('labelSelector', ''),
                    query.get('fieldSelector', ''),
                    int(query.get('limit') or 0),
                    query.get('continue', ''),
                )
            return 200, self.server.store.get(resource, namespace, name)
        if namespace is None:
            raise ApiError(
                405,
                'MethodNotAllowed',
                f'{resource.plural} are namespaced; address a namespace',
            )
        if method == 'POST' and name is None:
            body = self.read_body()
            if body is None:
                raise ApiError(400, 'BadRequest', 'a request body is required')
            return 201, self.server.store.create(resource, namespace, body)
        if method == 'PUT' and name is not None:
            body = self.read_body()
            if body is None:
                raise ApiError(400, 'BadRequest', 'a request body is required')
            return 200, self.server.store.update(
                resource, namespace, name, body
            )
        if method == 'PATCH' and name is not None:
            body = self.read_body()
            if body is None:
                raise ApiError(400, 'BadRequest', 'a patch body is required')
            return 200, self.server.store.patch(
                resource,
                namespace,
                name,
                body,
                self.headers.get('Content-Type', ''),
            )
        if method == 'DELETE':
            options = self.read_body() or {}
            preconditions = options.get('preconditions') or {}
            if name is not None:
                deleted = self.server.store.delete(
                    resource, namespace, name, preconditions
                )
                return 200, {
                    'kind': 'Status',
                    'apiVersion': 'v1',
                    'metadata': {},
                    'status': 'Success',
                    'details': {
                        'name': name,
                        'group': GROUP,
                        'kind': resource.plural,
                        'uid': deleted['metadata']['uid'],
                    },
                }
            listed = self.server.store.list(
                resource,
                namespace,
                query.get('labelSelector', ''),
                query.get('fieldSelector', ''),
            )
            for item in listed['items']:
                self.server.store.delete(
                    resource, namespace, item['metadata']['name']
                )
            return 200, listed
        raise ApiError(
            405, 'MethodNotAllowed', f'{method} is not allowed on {url.path}'
        )


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        address,
        object_store,
        allowed_names=(),
        verify_client=False,
        storage_states=None,
        webhook=None,
        hook=None,
        hook_only=False,
    ):
        super().__init__(address, Handler)
        self.store = object_store
        self.allowed_names = tuple(allowed_names)
        self.verify_client = verify_client
        self.storage_states = storage_states
        self.webhook = webhook
        self.hook = hook
        self.hook_only = hook_only


def serve(
    object_store,
    port=8443,
    certificate=None,
    key=None,
    client_ca=None,
    allowed_names=(),
    host='',
    storage_states=None,
    webhook=None,
    hook=None,
    hook_only=False,
):
    """Serve over TLS when a certificate is given, plain HTTP (local tests and
    development) otherwise.

    With the front-proxy CA, a client certificate it signed is verified
    when presented and required on every route but the admission
    webhook's, which the kube-apiserver calls without one. ``hook_only``
    is the plain listener for metacontroller's tenant sync hook, which
    serves that route and nothing else.
    """
    server = Server(
        (host, port),
        object_store,
        allowed_names,
        verify_client=bool(client_ca),
        storage_states=storage_states,
        webhook=webhook,
        hook=hook,
        hook_only=hook_only,
    )
    if certificate:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.load_cert_chain(certificate, key)
        if client_ca:
            context.verify_mode = ssl.CERT_OPTIONAL
            context.load_verify_locations(client_ca)
        server.socket = context.wrap_socket(server.socket, server_side=True)
    log.info(
        'serving %s on port %s (%s)',
        'the tenant hook' if hook_only else API_VERSION,
        server.server_address[1],
        'mTLS' if client_ca else 'TLS' if certificate else 'plain HTTP',
    )
    return server


def serve_in_thread(
    object_store,
    port=0,
    storage_states=None,
    webhook=None,
    hook=None,
    hook_only=False,
):
    """A plain-HTTP server on a loopback port for tests."""
    server = serve(
        object_store,
        port=port,
        host='127.0.0.1',
        storage_states=storage_states,
        webhook=webhook,
        hook=hook,
        hook_only=hook_only,
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def cluster_front_proxy_config(directory):
    """The aggregator's front-proxy CA and allowed names, from the ``extension-
    apiserver-authentication`` ConfigMap every cluster publishes in kube-
    system, read with the pod's own service account."""
    import os
    import urllib.request

    root = '/var/run/secrets/kubernetes.io/serviceaccount'
    with open(f'{root}/token') as handle:
        token = handle.read().strip()
    host = os.environ.get('KUBERNETES_SERVICE_HOST', 'kubernetes.default.svc')
    port = os.environ.get('KUBERNETES_SERVICE_PORT', '443')
    context = ssl.create_default_context(cafile=f'{root}/ca.crt')
    request = urllib.request.Request(
        f'https://{host}:{port}/api/v1/namespaces/kube-system/configmaps/'
        'extension-apiserver-authentication',
        headers={'Authorization': f'Bearer {token}'},
    )
    with urllib.request.urlopen(request, context=context, timeout=30) as reply:
        data = json.load(reply).get('data', {})
    ca = data.get('requestheader-client-ca-file', '')
    if not ca:
        raise RuntimeError(
            'extension-apiserver-authentication has no requestheader-client-ca-file;'
            ' the cluster has no aggregation layer configured'
        )
    path = os.path.join(directory, 'front-proxy-ca.crt')
    with open(path, 'w') as handle:
        handle.write(ca)
    names = json.loads(data.get('requestheader-allowed-names') or '[]')
    return path, names


def main(argv=None):
    import argparse
    import os
    import tempfile

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--database-url',
        default=os.environ.get('KFP_DB_URL', 'sqlite:///kfp.db'),
        help='sqlite:///path, postgresql://user:pass@host/db or '
        'mysql://user:pass@host/db (env KFP_DB_URL)',
    )
    parser.add_argument('--port', type=int, default=8443)
    parser.add_argument(
        '--tls-cert', default=os.environ.get('KFP_API_TLS_CERT')
    )
    parser.add_argument('--tls-key', default=os.environ.get('KFP_API_TLS_KEY'))
    parser.add_argument(
        '--client-ca',
        default=os.environ.get('KFP_API_CLIENT_CA'),
        help='the aggregator front-proxy CA bundle; requests must present a '
        'certificate it signed',
    )
    parser.add_argument(
        '--allowed-names',
        default=os.environ.get('KFP_API_ALLOWED_NAMES', ''),
        help='comma-separated client certificate common names accepted '
        '(empty accepts any certificate the CA signed)',
    )
    parser.add_argument(
        '--archive-cluster-name',
        default=os.environ.get('KFP_ARCHIVE_CLUSTER_NAME', 'default'),
        help="Argo's archive clusterName whose rows carry run storage state "
        '(empty disables run storage-state writes)',
    )
    parser.add_argument(
        '--client-ca-from-cluster',
        action='store_true',
        default=os.environ.get('KFP_API_CLIENT_CA_FROM_CLUSTER') == 'true',
        help='read the front-proxy CA and allowed names from kube-system',
    )
    parser.add_argument(
        '--hook-port',
        type=int,
        default=int(os.environ.get('KFP_HOOK_PORT') or 0),
        help="plain-HTTP port for metacontroller's tenant sync hook, which "
        "copies this deployment's per-namespace pipeline resources into "
        'every namespace labelled for pipelines (0 disables it)',
    )
    parser.add_argument(
        '--namespace',
        default=os.environ.get('KFP_NAMESPACE', ''),
        help='the platform namespace the tenant hook copies from',
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stdout)
    client_ca = args.client_ca
    allowed = [name for name in args.allowed_names.split(',') if name]
    if args.client_ca_from_cluster:
        client_ca, allowed = cluster_front_proxy_config(tempfile.mkdtemp())
        log.info('front-proxy allowed names: %s', allowed)
    object_store = store.Store(args.database_url)
    kubernetes = storage_state.LiveWorkflows()
    states = None
    if args.archive_cluster_name:
        states = storage_state.StorageStates(
            storage_state.ArchiveRows(
                object_store.database, args.archive_cluster_name
            ),
            kubernetes,
        )
    server = serve(
        object_store,
        args.port,
        args.tls_cert,
        args.tls_key,
        client_ca,
        allowed,
        storage_states=states,
        webhook=plugins.Webhook(kubernetes),
    )
    if args.hook_port:
        if not args.namespace:
            parser.error(
                '--namespace (KFP_NAMESPACE) is required with --hook-port'
            )
        hooks = serve(
            object_store,
            args.hook_port,
            hook=tenants.Hook(kubernetes, args.namespace),
            hook_only=True,
        )
        threading.Thread(target=hooks.serve_forever, daemon=True).start()
    server.serve_forever()


if __name__ == '__main__':
    main()
