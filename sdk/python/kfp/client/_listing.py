# Copyright 2026 The Kubeflow Authors
# SPDX-License-Identifier: Apache-2.0
"""Public SDK filtering and opaque pagination over native resource
inventories."""

import base64
import datetime
import hashlib
import json
from urllib.parse import unquote

from kfp.server_api import ApiException

OPERATIONS = {
    1: 'EQUALS',
    2: 'NOT_EQUALS',
    3: 'GREATER_THAN',
    5: 'GREATER_THAN_EQUALS',
    6: 'LESS_THAN',
    7: 'LESS_THAN_EQUALS',
    8: 'IN',
    9: 'IS_SUBSTRING',
}


def _scalar(value):
    if isinstance(value, datetime.datetime):
        return value.isoformat()
    return value


# Stock accepted its storage column names as filter and sort keys and matched
# names and descriptions without regard to case.
ALIASES = {'name': 'display_name', 'status': 'state'}
CASE_INSENSITIVE = {'display_name', 'description'}
DEFAULT_PAGE_SIZE = 20
MAX_PAGE_SIZE = 200
# The labels the client puts on every run, which Argo Server can select on.
EXPERIMENT_LABEL = 'pipelines.kubeflow.org/experiment'
VERSION_LABEL = 'pipelines.kubeflow.org/version-id'
STORAGE_STATE_LABEL = 'pipelines.kubeflow.org/storage-state'
VALUE_KEYS = (
    'string_value',
    'stringValue',
    'int_value',
    'intValue',
    'long_value',
    'longValue',
    'timestamp_value',
    'timestampValue',
    'string_values',
    'stringValues',
    'int_values',
    'intValues',
    'long_values',
    'longValues',
)


def normal_page_size(page_size):
    if (
        isinstance(page_size, bool)
        or not isinstance(page_size, int)
        or page_size < 0
    ):
        raise ApiException(
            status=400, reason='page_size must be a non-negative integer.'
        )
    return min(page_size or DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE)


def predicates(filter):
    """The filter's predicates, validated."""
    try:
        result = json.loads(unquote(filter))['predicates'] if filter else []
        if not isinstance(result, list):
            raise ValueError('predicates must be a list')
    except (ValueError, KeyError, TypeError) as error:
        raise ApiException(status=400, reason='Invalid filter JSON.') from error
    if any(not isinstance(predicate, dict) for predicate in result):
        raise ApiException(
            status=400, reason='Filter predicates must be objects.'
        )
    return result


def predicate_value(predicate):
    """A predicate's operation name and its one value."""
    operation = predicate.get('operation')
    operation = OPERATIONS.get(operation, operation)
    provided = [candidate for candidate in VALUE_KEYS if candidate in predicate]
    if len(provided) != 1:
        raise ApiException(
            status=400,
            reason='A filter predicate must contain exactly one value.',
        )
    return operation, predicate[provided[0]]


def query_identity(scope, sort_by, filter):
    return hashlib.sha256(
        json.dumps([scope, sort_by, filter], sort_keys=True).encode()
    ).hexdigest()


def decode_offset(page_token, identity):
    if not page_token:
        return 0
    try:
        token = json.loads(base64.urlsafe_b64decode(page_token.encode()))
        offset = token['offset']
        if token['query'] != identity or type(offset) is not int or offset < 0:
            raise ValueError('Token does not belong to this query')
    except (ValueError, KeyError, TypeError) as error:
        raise ApiException(
            status=400, reason='Invalid page token for this query.'
        ) from error
    return offset


def encode_token(identity, offset):
    return base64.urlsafe_b64encode(
        json.dumps({'query': identity, 'offset': offset}).encode()
    ).decode()


def sort_direction(sort_by):
    """``True``/``False`` for ascending/descending ``created_at``, the one
    order Argo Server can page; ``None`` for any other sort."""
    fields = [
        part.strip().split() for part in (sort_by or 'created_at').split(',')
    ]
    if (
        len(fields) != 1
        or not fields[0]
        or fields[0][0].lower() != 'created_at'
    ):
        return None
    if len(fields[0]) == 1:
        return True
    if len(fields[0]) == 2 and fields[0][1].lower() in ('asc', 'desc'):
        return fields[0][1].lower() == 'asc'
    return None


def argo_run_query(
    filter, sort_by, experiment=None, archived_experiments=(), identities=None
):
    """How Argo Server can page a run listing itself, or ``None`` when the
    request needs the whole inventory.

    Argo lists by label selector and pages by offset, newest first. Equality
    on ``experiment_id``, ``pipeline_version_id`` and ``storage_state`` are
    labels on every run; any other predicate (display-name substrings, run
    state, timestamps) and any sort but ``created_at`` fall back.
    ``experiment`` is the listing's experiment filter; ``identities`` maps an
    experiment id to every label value that names it (uid and name).
    ``archived_experiments`` are the identities whose runs count as archived
    without a label of their own.
    """
    ascending = sort_direction(sort_by)
    if ascending is None:
        return None
    identities = identities or (lambda value: [value])
    selectors = []

    def in_set(label, values, negate=False):
        values = sorted({str(value) for value in values})
        if len(values) == 1:
            return f'{label}{"!=" if negate else "="}{values[0]}'
        return f'{label} {"notin" if negate else "in"} ({",".join(values)})'

    if experiment:
        selectors.append(in_set(EXPERIMENT_LABEL, identities(experiment)))
    for predicate in predicates(filter):
        key = str(predicate.get('key') or '').lower()
        key = ALIASES.get(key, key)
        operation, value = predicate_value(predicate)
        if operation != 'EQUALS' or not isinstance(value, str):
            return None
        if key == 'experiment_id':
            selectors.append(in_set(EXPERIMENT_LABEL, identities(value)))
        elif key == 'pipeline_version_id':
            selectors.append(in_set(VERSION_LABEL, [value]))
        elif key == 'storage_state' and value == 'AVAILABLE':
            selectors.append(f'{STORAGE_STATE_LABEL}!=ARCHIVED')
            if archived_experiments:
                selectors.append(
                    in_set(EXPERIMENT_LABEL, archived_experiments, negate=True)
                )
        elif key == 'storage_state' and value == 'ARCHIVED':
            if archived_experiments:
                # Runs of an archived experiment carry no label of their own;
                # the union needs the whole inventory.
                return None
            selectors.append(f'{STORAGE_STATE_LABEL}=ARCHIVED')
        else:
            return None
    return {'selectors': selectors, 'ascending': ascending}


def _field(item, key):
    key = (key or '').lower()
    if key in item.openapi_types:
        return key
    alias = ALIASES.get(key)
    if alias in item.openapi_types:
        return alias
    if key == 'id':
        for candidate in item.openapi_types:
            if (
                candidate.endswith('_id')
                and not candidate.startswith(
                    ('pipeline_version', 'experiment', 'pipeline')
                )
                or candidate
                == type(item).__name__.removeprefix('V2').lower() + '_id'
            ):
                return candidate
        identities = [
            name for name in item.openapi_types if name.endswith('_id')
        ]
        if identities:
            return identities[0]
    return None


def _fold(key, value):
    return (
        value.lower()
        if key in CASE_INSENSITIVE and isinstance(value, str)
        else value
    )


def _matches(item, predicate):
    key = _field(item, predicate.get('key'))
    if key is None:
        raise ApiException(
            status=400, reason=f'Unknown filter field: {predicate.get("key")}'
        )
    value = _fold(key, _scalar(getattr(item, key, None)))
    operation, expected = predicate_value(predicate)
    if operation == 'IN':
        if isinstance(expected, dict):
            expected = expected.get('values', [])
        if not isinstance(expected, list):
            raise ApiException(
                status=400, reason='IN requires a list of values.'
            )
        return value in [_fold(key, candidate) for candidate in expected]
    expected = _fold(key, expected)
    if operation == 'EQUALS':
        return value == expected
    if operation == 'NOT_EQUALS':
        return value != expected
    if operation == 'IS_SUBSTRING':
        return (
            isinstance(value, str)
            and isinstance(expected, str)
            and expected in value
        )
    if value is None:
        return False
    try:
        if operation == 'GREATER_THAN':
            return value > expected
        if operation == 'GREATER_THAN_EQUALS':
            return value >= expected
        if operation == 'LESS_THAN':
            return value < expected
        if operation == 'LESS_THAN_EQUALS':
            return value <= expected
    except TypeError as error:
        raise ApiException(
            status=400, reason='Filter value has the wrong type.'
        ) from error
    raise ApiException(
        status=400, reason=f'Unknown filter operation: {operation}'
    )


def page(
    items,
    *,
    scope,
    page_token='',
    page_size=DEFAULT_PAGE_SIZE,
    sort_by='',
    filter=None,
):
    page_size = normal_page_size(page_size)
    # Validate filter syntax even when the inventory is empty where possible.
    conditions = predicates(filter)
    values = [
        item
        for item in items
        if all(_matches(item, predicate) for predicate in conditions)
    ]
    # Stock sorted by creation time ascending when no order was given.
    fields = [
        part.strip().split() for part in (sort_by or 'created_at').split(',')
    ]
    for field in reversed(fields):
        if (
            not field
            or len(field) > 2
            or (len(field) == 2 and field[1].lower() not in ('asc', 'desc'))
        ):
            raise ApiException(status=400, reason='Invalid sort_by expression.')
        name = _field(values[0], field[0]) if values else field[0].lower()
        if name is None:
            raise ApiException(
                status=400, reason=f'Unknown sort field: {field[0]}'
            )
        values.sort(
            key=lambda item: (
                getattr(item, name, None) is not None,
                _fold(name, _scalar(getattr(item, name, None))) or '',
            ),
            reverse=len(field) == 2 and field[1].lower() == 'desc',
        )
    identity = query_identity(scope, sort_by, filter)
    offset = decode_offset(page_token, identity)
    next_token = ''
    if offset + page_size < len(values):
        next_token = encode_token(identity, offset + page_size)
    return values[offset : offset + page_size], len(values), next_token
