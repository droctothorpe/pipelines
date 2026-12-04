# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Kubernetes object semantics over two SQL tables.

``kfp_objects`` holds one row per object with its JSON body; ``kfp_labels``
holds one row per label so selectors run in the database. The SQL is the
portable subset DB-API drivers share: SQLite for tests and local use,
PostgreSQL (psycopg) and MySQL (PyMySQL) in clusters, where the tables sit
beside Argo's archive in the same database.
"""

import base64
import copy
import datetime
import json
import logging
import re
import threading
import uuid
from dataclasses import dataclass
from urllib.parse import unquote, urlsplit

log = logging.getLogger('kfp-apiserver.store')

GROUP = 'pipelines.kubeflow.org'
VERSION = 'v1alpha1'
API_VERSION = f'{GROUP}/{VERSION}'


@dataclass(frozen=True)
class Resource:
    plural: str
    singular: str
    kind: str
    short_names: tuple = ()


RESOURCES = {
    resource.plural: resource
    for resource in (
        Resource('experiments', 'experiment', 'Experiment', ('exp',)),
        Resource('pipelines', 'pipeline', 'Pipeline', ('pl',)),
        Resource(
            'pipelineversions', 'pipelineversion', 'PipelineVersion', ('plv',)
        ),
    )
}
KINDS = {resource.kind: resource for resource in RESOURCES.values()}

NAME = re.compile(r'^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$')
LABEL_VALUE = re.compile(r'^([A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?)?$')
LABEL_KEY = re.compile(
    r'^([a-z0-9]([-a-z0-9.]*[a-z0-9])?/)?[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$'
)


class ApiError(Exception):
    """A Kubernetes ``Status`` failure."""

    def __init__(self, code, reason, message, details=None):
        super().__init__(message)
        self.code = code
        self.reason = reason
        self.message = message
        self.details = details or {}

    def status(self):
        return {
            'kind': 'Status',
            'apiVersion': 'v1',
            'metadata': {},
            'status': 'Failure',
            'message': self.message,
            'reason': self.reason,
            'details': self.details,
            'code': self.code,
        }


def not_found(resource, name):
    return ApiError(
        404,
        'NotFound',
        f'{resource.plural}.{GROUP} "{name}" not found',
        {'name': name, 'group': GROUP, 'kind': resource.plural},
    )


def invalid(message, resource=None, name=''):
    details = {'group': GROUP}
    if resource:
        details['kind'] = resource.plural
    if name:
        details['name'] = name
    return ApiError(422, 'Invalid', message, details)


def now():
    """RFC 3339 with microseconds: Kubernetes clients parse fractional
    seconds, and creation order must stay stable for objects created within
    the same second (two uploads of a pipeline version, say)."""
    return (
        datetime.datetime.now(datetime.timezone.utc)
        .isoformat(timespec='microseconds')
        .replace('+00:00', 'Z')
    )


# ---------------------------------------------------------------- selectors


def parse_label_selector(text):
    """Kubernetes label selector syntax to ``(key, operator, values)`` tuples;
    operators are ``=``, ``!=``, ``in``, ``notin``, ``exists`` and
    ``!exists``."""
    requirements = []
    text = (text or '').strip()
    position = 0
    while position < len(text):
        rest = text[position:]
        match = re.match(
            r'\s*(!?)([A-Za-z0-9][-A-Za-z0-9_./]*)\s*'
            r'(?:(==|=|!=)\s*([-A-Za-z0-9_.]*)|'
            r'\s(in|notin)\s*\(([^)]*)\))?\s*(,|$)',
            rest,
        )
        if not match:
            raise invalid(f'unable to parse label selector: {text!r}')
        negated, key, equality, value, membership, values, _ = match.groups()
        if negated:
            if equality or membership:
                raise invalid(f'unable to parse label selector: {text!r}')
            requirements.append((key, '!exists', ()))
        elif equality:
            requirements.append(
                (key, '!=' if equality == '!=' else '=', (value,))
            )
        elif membership:
            requirements.append(
                (
                    key,
                    membership,
                    tuple(v.strip() for v in values.split(',') if v.strip()),
                )
            )
        else:
            requirements.append((key, 'exists', ()))
        position += match.end()
    return requirements


def parse_field_selector(text):
    fields = {}
    for part in (text or '').split(','):
        part = part.strip()
        if not part:
            continue
        key, sep, value = part.partition('=')
        if not sep or key not in ('metadata.name', 'metadata.namespace'):
            raise invalid(
                f'field label not supported: {key!r}; '
                'only metadata.name and metadata.namespace are'
            )
        fields[key] = value.lstrip('=')
    return fields


def matches_labels(labels, requirements):
    for key, operator, values in requirements:
        present = key in labels
        if operator == 'exists' and not present:
            return False
        if operator == '!exists' and present:
            return False
        if operator in ('=', 'in') and (
            not present or labels[key] not in values
        ):
            return False
        if operator in ('!=', 'notin') and present and labels[key] in values:
            return False
    return True


# ---------------------------------------------------------------- patches


def merge_patch(target, patch):
    """RFC 7386 JSON merge patch."""
    if not isinstance(patch, dict):
        return copy.deepcopy(patch)
    result = copy.deepcopy(target) if isinstance(target, dict) else {}
    for key, value in patch.items():
        if value is None:
            result.pop(key, None)
        else:
            result[key] = merge_patch(result.get(key), value)
    return result


def json_patch(target, operations):
    """RFC 6902 JSON patch, the subset kubectl and clients emit."""
    document = copy.deepcopy(target)
    if not isinstance(operations, list):
        raise invalid('a JSON patch must be a list of operations')
    for operation in operations:
        op = operation.get('op')
        path = operation.get('path', '')
        tokens = [
            unquote(t).replace('~1', '/').replace('~0', '~')
            for t in path.split('/')[1:]
        ]
        if path and not path.startswith('/'):
            raise invalid(f'invalid JSON pointer {path!r}')
        parent = document
        for token in tokens[:-1]:
            parent = _child(parent, token, path)
        if op == 'test':
            current = _child(parent, tokens[-1], path) if tokens else document
            if current != operation.get('value'):
                raise ApiError(
                    409, 'Conflict', f'test operation failed at {path}'
                )
        elif op in ('add', 'replace'):
            value = copy.deepcopy(operation.get('value'))
            if not tokens:
                document = value
            elif isinstance(parent, list):
                index = len(parent) if tokens[-1] == '-' else int(tokens[-1])
                if op == 'add':
                    parent.insert(index, value)
                else:
                    parent[index] = value
            else:
                if op == 'replace' and tokens[-1] not in parent:
                    raise invalid(f'path {path!r} does not exist')
                parent[tokens[-1]] = value
        elif op == 'remove':
            if isinstance(parent, list):
                del parent[int(tokens[-1])]
            elif tokens[-1] in parent:
                del parent[tokens[-1]]
            else:
                raise invalid(f'path {path!r} does not exist')
        else:
            raise invalid(f'unsupported JSON patch operation {op!r}')
    return document


def _child(parent, token, path):
    try:
        if isinstance(parent, list):
            return parent[int(token)]
        return parent[token]
    except (KeyError, IndexError, ValueError, TypeError):
        raise invalid(f'path {path!r} does not exist') from None


# ---------------------------------------------------------------- database


class Dialect:
    placeholder = '?'
    large_text = 'TEXT'
    cast_json = None

    def connect(self, url):
        raise NotImplementedError

    def sql(self, statement):
        return statement.replace('?', self.placeholder)

    def integrity_error(self):
        raise NotImplementedError

    def connection_errors(self):
        """The driver's errors for a connection that has gone away."""
        raise NotImplementedError


class Sqlite(Dialect):
    def connect(self, url):
        import sqlite3

        path = url.removeprefix('sqlite://')
        if path.startswith('/'):
            path = path[1:] if path.startswith('//') else path
        connection = sqlite3.connect(
            path or ':memory:', check_same_thread=False, isolation_level=None
        )
        return connection

    def integrity_error(self):
        import sqlite3

        return sqlite3.IntegrityError

    def connection_errors(self):
        import sqlite3

        # A closed connection: "Cannot operate on a closed database".
        return (sqlite3.ProgrammingError,)


class Postgres(Dialect):
    placeholder = '%s'
    cast_json = 'CAST(%s AS JSONB)'

    def connect(self, url):
        import psycopg

        connection = psycopg.connect(url, autocommit=True)
        return connection

    def integrity_error(self):
        import psycopg

        return psycopg.errors.IntegrityError

    def connection_errors(self):
        import psycopg

        # "the connection is closed", "server closed the connection
        # unexpectedly" after a PostgreSQL restart.
        return (psycopg.OperationalError, psycopg.InterfaceError)


class Mysql(Dialect):
    placeholder = '%s'
    large_text = 'LONGTEXT'
    cast_json = 'CAST(%s AS JSON)'

    def connect(self, url):
        import pymysql

        parts = urlsplit(url)
        connection = pymysql.connect(
            host=parts.hostname,
            port=parts.port or 3306,
            user=unquote(parts.username or ''),
            password=unquote(parts.password or ''),
            database=parts.path.lstrip('/'),
            autocommit=True,
            charset='utf8mb4',
        )
        return connection

    def integrity_error(self):
        import pymysql

        return pymysql.err.IntegrityError

    def connection_errors(self):
        import pymysql

        return (pymysql.err.OperationalError, pymysql.err.InterfaceError)


def dialect_for(url):
    scheme = urlsplit(url).scheme
    if scheme == 'sqlite':
        return Sqlite()
    if scheme in ('postgresql', 'postgres'):
        return Postgres()
    if scheme == 'mysql':
        return Mysql()
    raise ValueError(f'Unsupported database URL scheme {scheme!r}')


class Database:
    """One connection, serialized: metadata traffic is light and this keeps
    every driver's transaction semantics identical."""

    def __init__(self, url):
        self.url = url
        self.dialect = dialect_for(url)
        self.connection = self.dialect.connect(url)
        self.lock = threading.RLock()
        self.in_transaction = False

    def execute(self, statement, parameters=()):
        if self.connection is None:
            self.connection = self.dialect.connect(self.url)
        try:
            return self._run(statement, parameters)
        except self.dialect.connection_errors():
            # The database went away (a restart): drop the connection. A
            # statement outside a transaction is retried on a new one; inside
            # one the error surfaces, since the transaction's earlier
            # statements are gone with the connection.
            self.connection = None
            if self.in_transaction:
                raise
            log.warning('database connection lost; reconnecting')
            self.connection = self.dialect.connect(self.url)
            return self._run(statement, parameters)

    def _run(self, statement, parameters):
        cursor = self.connection.cursor()
        cursor.execute(self.dialect.sql(statement), tuple(parameters))
        return cursor

    def transaction(self):
        return _Transaction(self)


class _Transaction:
    def __init__(self, database):
        self.database = database

    def __enter__(self):
        self.database.lock.acquire()
        try:
            self.database.execute('BEGIN')
        except BaseException:
            self.database.lock.release()
            raise
        self.database.in_transaction = True
        return self.database

    def __exit__(self, kind, value, traceback):
        try:
            # A lost connection took the transaction with it.
            if self.database.connection is not None:
                self.database.execute('ROLLBACK' if kind else 'COMMIT')
        finally:
            self.database.in_transaction = False
            self.database.lock.release()


# ---------------------------------------------------------------- store

SCHEMA = [
    """CREATE TABLE IF NOT EXISTS kfp_objects (
    kind VARCHAR(64) NOT NULL,
    namespace VARCHAR(63) NOT NULL,
    name VARCHAR(253) NOT NULL,
    uid VARCHAR(36) NOT NULL,
    resource_version BIGINT NOT NULL,
    created_at VARCHAR(32) NOT NULL,
    body {large_text} NOT NULL,
    PRIMARY KEY (kind, namespace, name),
    UNIQUE (uid)
)""",
    """CREATE TABLE IF NOT EXISTS kfp_labels (
    kind VARCHAR(64) NOT NULL,
    namespace VARCHAR(63) NOT NULL,
    name VARCHAR(253) NOT NULL,
    label VARCHAR(317) NOT NULL,
    value VARCHAR(63) NOT NULL,
    PRIMARY KEY (kind, namespace, name, label)
)""",
]
INDEXES = ['CREATE INDEX kfp_labels_i1 ON kfp_labels (label, value)']


class Store:
    def __init__(self, url):
        self.database = Database(url)
        self.create_schema()

    def create_schema(self):
        with self.database.transaction() as db:
            for statement in SCHEMA:
                db.execute(statement.format(large_text=db.dialect.large_text))
        for statement in INDEXES:
            try:
                with self.database.transaction() as db:
                    db.execute(statement)
            except Exception:
                # Only MariaDB knows CREATE INDEX IF NOT EXISTS; an existing
                # index is the one outcome a failure here can mean.
                pass

    # -- validation

    @staticmethod
    def validate(resource, body, namespace):
        if not isinstance(body, dict):
            raise invalid('the request body must be a JSON object', resource)
        if body.get('kind', resource.kind) != resource.kind or body.get(
            'apiVersion', API_VERSION
        ) not in (API_VERSION,):
            raise ApiError(
                400,
                'BadRequest',
                f'the body is a {body.get("apiVersion")} {body.get("kind")}, '
                f'not a {API_VERSION} {resource.kind}',
            )
        metadata = body.get('metadata') or {}
        if not isinstance(metadata, dict):
            raise invalid('metadata must be an object', resource)
        if metadata.get('namespace') not in (None, '', namespace):
            raise ApiError(
                400,
                'BadRequest',
                f'the namespace of the object ({metadata["namespace"]}) does '
                f'not match the namespace on the request ({namespace})',
            )
        if not NAME.match(namespace or '') or len(namespace) > 63:
            raise invalid(f'invalid namespace {namespace!r}', resource)
        labels = metadata.get('labels') or {}
        annotations = metadata.get('annotations') or {}
        for mapping, what in ((labels, 'labels'), (annotations, 'annotations')):
            if not isinstance(mapping, dict) or not all(
                isinstance(k, str) and isinstance(v, str)
                for k, v in mapping.items()
            ):
                raise invalid(f'metadata.{what} must map strings to strings')
        for key, value in labels.items():
            if (
                not LABEL_KEY.match(key)
                or len(key.rsplit('/', 1)[-1]) > 63
                or not LABEL_VALUE.match(value)
                or len(value) > 63
            ):
                raise invalid(
                    f'invalid label {key!r}: {value!r}',
                    resource,
                    metadata.get('name', ''),
                )
        spec = body.get('spec')
        if spec is not None and not isinstance(spec, dict):
            raise invalid('spec must be an object', resource)

    # -- reads

    def get(self, resource, namespace, name):
        rows = self.database.execute(
            'SELECT body FROM kfp_objects WHERE kind = ? AND namespace = ? '
            'AND name = ?',
            (resource.kind, namespace, name),
        ).fetchall()
        if not rows:
            raise not_found(resource, name)
        return json.loads(rows[0][0])

    def list(
        self,
        resource,
        namespace=None,
        label_selector='',
        field_selector='',
        limit=0,
        continue_token='',
    ):
        requirements = parse_label_selector(label_selector)
        fields = parse_field_selector(field_selector)
        clauses, parameters = ['o.kind = ?'], [resource.kind]
        namespace = namespace or fields.get('metadata.namespace')
        if namespace:
            clauses.append('o.namespace = ?')
            parameters.append(namespace)
        if 'metadata.name' in fields:
            clauses.append('o.name = ?')
            parameters.append(fields['metadata.name'])
        for key, operator, values in requirements:
            exists = (
                'EXISTS (SELECT 1 FROM kfp_labels l WHERE l.kind = o.kind '
                'AND l.namespace = o.namespace AND l.name = o.name '
                'AND l.label = ?'
            )
            parameters.append(key)
            if values:
                exists += (
                    ' AND l.value IN (' + ','.join('?' * len(values)) + ')'
                )
                parameters.extend(values)
            exists += ')'
            negative = operator in ('!=', 'notin', '!exists')
            clauses.append(('NOT ' if negative else '') + exists)
        offset = 0
        if continue_token:
            try:
                padded = continue_token + '=' * (-len(continue_token) % 4)
                offset = int(
                    json.loads(base64.urlsafe_b64decode(padded))['offset']
                )
            except (ValueError, KeyError, TypeError):
                raise ApiError(
                    410, 'Expired', 'The provided continue parameter is invalid'
                ) from None
        statement = (
            'SELECT o.body, o.resource_version FROM kfp_objects o WHERE '
            + ' AND '.join(clauses)
            + ' ORDER BY o.namespace, o.name'
        )
        rows = self.database.execute(statement, parameters).fetchall()
        items = [json.loads(body) for body, _ in rows]
        latest = max((version for _, version in rows), default=0)
        metadata = {'resourceVersion': str(latest)}
        if limit and limit > 0:
            page = items[offset : offset + limit]
            remaining = len(items) - offset - len(page)
            if remaining > 0:
                metadata['continue'] = base64.urlsafe_b64encode(
                    json.dumps({'offset': offset + limit}).encode()
                ).decode()
                metadata['remainingItemCount'] = remaining
            items = page
        return {
            'apiVersion': API_VERSION,
            'kind': resource.kind + 'List',
            'metadata': metadata,
            'items': items,
        }

    # -- writes

    def create(self, resource, namespace, body):
        self.validate(resource, body, namespace)
        body = copy.deepcopy(body)
        metadata = body.setdefault('metadata', {})
        name = metadata.get('name') or ''
        if not name and metadata.get('generateName'):
            name = metadata['generateName'] + uuid.uuid4().hex[:5]
        if not NAME.match(name) or len(name) > 253:
            raise invalid(
                f'metadata.name: Invalid value: {name!r}: a lowercase RFC 1123 '
                'subdomain must consist of lower case alphanumeric '
                "characters, '-' or '.'",
                resource,
                name,
            )
        metadata.update(
            name=name,
            namespace=namespace,
            uid=str(uuid.uuid4()),
            resourceVersion='1',
            creationTimestamp=now(),
            generation=1,
        )
        metadata.pop('generateName', None)
        body.update(apiVersion=API_VERSION, kind=resource.kind)
        try:
            with self.database.transaction() as db:
                db.execute(
                    'INSERT INTO kfp_objects (kind, namespace, name, uid, '
                    'resource_version, created_at, body) '
                    'VALUES (?, ?, ?, ?, ?, ?, ?)',
                    (
                        resource.kind,
                        namespace,
                        name,
                        metadata['uid'],
                        1,
                        metadata['creationTimestamp'],
                        json.dumps(body),
                    ),
                )
                self._write_labels(db, resource, namespace, name, metadata)
        except self.database.dialect.integrity_error():
            raise ApiError(
                409,
                'AlreadyExists',
                f'{resource.plural}.{GROUP} "{name}" already exists',
                {'name': name, 'group': GROUP, 'kind': resource.plural},
            ) from None
        return body

    def update(self, resource, namespace, name, body):
        self.validate(resource, body, namespace)
        body = copy.deepcopy(body)
        metadata = body.setdefault('metadata', {})
        if metadata.get('name', name) != name:
            raise ApiError(
                400,
                'BadRequest',
                f'the name of the object ({metadata["name"]}) does not match '
                f'the name on the URL ({name})',
            )
        with self.database.transaction() as db:
            rows = db.execute(
                'SELECT body, resource_version FROM kfp_objects WHERE '
                'kind = ? AND namespace = ? AND name = ?',
                (resource.kind, namespace, name),
            ).fetchall()
            if not rows:
                raise not_found(resource, name)
            current, version = json.loads(rows[0][0]), int(rows[0][1])
            expected = metadata.get('resourceVersion')
            if expected not in (None, '', str(version)):
                raise ApiError(
                    409,
                    'Conflict',
                    f'Operation cannot be fulfilled on {resource.plural}.'
                    f'{GROUP} "{name}": the object has been modified; please '
                    'apply your changes to the latest version and try again',
                    {'name': name, 'group': GROUP, 'kind': resource.plural},
                )
            if metadata.get('uid') not in (
                None,
                '',
                current['metadata']['uid'],
            ):
                raise ApiError(
                    409,
                    'Conflict',
                    f'Precondition failed: UID in precondition: '
                    f'{metadata["uid"]}, UID in object meta: '
                    f'{current["metadata"]["uid"]}',
                )
            generation = current['metadata'].get('generation', 1)
            if body.get('spec') != current.get('spec'):
                generation += 1
            metadata.update(
                name=name,
                namespace=namespace,
                uid=current['metadata']['uid'],
                resourceVersion=str(version + 1),
                creationTimestamp=current['metadata']['creationTimestamp'],
                generation=generation,
            )
            body.update(apiVersion=API_VERSION, kind=resource.kind)
            db.execute(
                'UPDATE kfp_objects SET resource_version = ?, body = ? WHERE '
                'kind = ? AND namespace = ? AND name = ? AND resource_version = ?',
                (
                    version + 1,
                    json.dumps(body),
                    resource.kind,
                    namespace,
                    name,
                    version,
                ),
            )
            db.execute(
                'DELETE FROM kfp_labels WHERE kind = ? AND namespace = ? '
                'AND name = ?',
                (resource.kind, namespace, name),
            )
            self._write_labels(db, resource, namespace, name, metadata)
        return body

    def patch(self, resource, namespace, name, patch, content_type):
        current = self.get(resource, namespace, name)
        kind = content_type.split(';')[0].strip()
        if kind == 'application/json-patch+json':
            patched = json_patch(current, patch)
        elif kind in (
            'application/merge-patch+json',
            'application/strategic-merge-patch+json',
            'application/apply-patch+yaml',
        ):
            # These objects hold no lists that need strategic merging.
            patched = merge_patch(current, patch)
        else:
            raise ApiError(
                415,
                'UnsupportedMediaType',
                f'unsupported patch content type {kind!r}',
            )
        if not isinstance(patched, dict):
            raise invalid('the patched object must be a JSON object', resource)
        patched.setdefault('metadata', {}).setdefault(
            'resourceVersion', current['metadata']['resourceVersion']
        )
        return self.update(resource, namespace, name, patched)

    def delete(self, resource, namespace, name, preconditions=None):
        with self.database.transaction() as db:
            rows = db.execute(
                'SELECT body FROM kfp_objects WHERE kind = ? AND namespace = ? '
                'AND name = ?',
                (resource.kind, namespace, name),
            ).fetchall()
            if not rows:
                raise not_found(resource, name)
            current = json.loads(rows[0][0])
            expected = (preconditions or {}).get('uid')
            if expected and expected != current['metadata']['uid']:
                raise ApiError(
                    409,
                    'Conflict',
                    f'Precondition failed: UID in precondition: {expected}, '
                    f'UID in object meta: {current["metadata"]["uid"]}',
                )
            expected = (preconditions or {}).get('resourceVersion')
            if expected and expected != current['metadata']['resourceVersion']:
                raise ApiError(
                    409,
                    'Conflict',
                    'Precondition failed: ResourceVersion in precondition: '
                    f'{expected}, ResourceVersion in object meta: '
                    f'{current["metadata"]["resourceVersion"]}',
                )
            db.execute(
                'DELETE FROM kfp_labels WHERE kind = ? AND namespace = ? '
                'AND name = ?',
                (resource.kind, namespace, name),
            )
            db.execute(
                'DELETE FROM kfp_objects WHERE kind = ? AND namespace = ? '
                'AND name = ?',
                (resource.kind, namespace, name),
            )
        return current

    @staticmethod
    def _write_labels(db, resource, namespace, name, metadata):
        for label, value in (metadata.get('labels') or {}).items():
            db.execute(
                'INSERT INTO kfp_labels (kind, namespace, name, label, value) '
                'VALUES (?, ?, ?, ?, ?)',
                (resource.kind, namespace, name, label, value),
            )
