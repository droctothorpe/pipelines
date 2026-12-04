// Copyright 2026 The Kubeflow Authors
// SPDX-License-Identifier: Apache-2.0
import { useState } from 'react';
import { keepPreviousData, useQuery, useQueryClient } from '@tanstack/react-query';
import CustomTable, { type Row, type Column } from './CustomTable';
import type { ListRequest } from 'src/lib/NativeViewTypes';
export interface NativeRow extends Row {
  name: string;
  created?: string;
  sortValues?: Record<string, string>;
}
export function tablePage(rows: NativeRow[], request: ListRequest) {
  const filter = request.filter
    ? JSON.parse(decodeURIComponent(request.filter)).predicates?.[0]?.string_value || ''
    : '';
  const filtered = rows.filter((row) =>
    row.name.toLocaleLowerCase().includes(filter.toLocaleLowerCase()),
  );
  const key = request.sortBy?.split(' ')[0] || 'name';
  const value = (row: NativeRow) =>
    key === 'created_at' ? row.created || '' : (row.sortValues?.[key] ?? row.name);
  filtered.sort(
    (a, b) =>
      (value(a).localeCompare(value(b)) || a.id.localeCompare(b.id)) *
      (request.orderAscending ? 1 : -1),
  );
  const start = Number(request.pageToken || 0),
    size = request.pageSize || 10;
  return {
    rows: filtered.slice(start, start + size),
    next: start + size < filtered.length ? String(start + size) : '',
  };
}
export default function NativeTable({
  rows,
  columns,
  selected = [],
  select,
  filterLabel,
  expand,
  toggle,
  emptyMessage,
  filterActions,
  disablePaging,
  noFilterBox,
  disableSorting,
  radio = false,
}: {
  rows: NativeRow[];
  columns: Column[];
  selected?: string[];
  select?: (ids: string[]) => void;
  filterLabel: string;
  expand?: (row: Row) => React.ReactNode;
  toggle?: (id: string) => void;
  emptyMessage?: string;
  filterActions?: React.ReactNode;
  disablePaging?: boolean;
  noFilterBox?: boolean;
  disableSorting?: boolean;
  radio?: boolean;
}) {
  const [request, setRequest] = useState<ListRequest>({
    pageSize: 10,
    sortBy: 'created_at',
    orderAscending: false,
  });
  const page = tablePage(rows, request);
  return (
    <CustomTable
      columns={columns}
      rows={page.rows}
      dataVersion={rows}
      emptyMessage={emptyMessage}
      filterActions={filterActions}
      disablePaging={disablePaging}
      noFilterBox={noFilterBox}
      disableSorting={disableSorting}
      useRadioButtons={radio}
      selectedIds={selected}
      updateSelection={select}
      disableSelection={!select}
      filterLabel={filterLabel}
      initialSortColumn='created_at'
      reload={async (request) => {
        setRequest({ ...request });
        return tablePage(rows, request).next;
      }}
      getExpandComponent={expand && toggle ? (index) => expand(page.rows[index]) : undefined}
      toggleExpansion={toggle ? (index) => toggle(page.rows[index].id) : undefined}
    />
  );
}
const NO_ROWS: NativeRow[] = [];
export interface TablePage {
  rows: NativeRow[];
  next: string;
}
/**
 * A table whose pages come from the server: `page` answers one `ListRequest`
 * (page size, Argo's offset token, sort, filter text) and the shown page is
 * refetched on `refetchInterval`. Pages that cannot be served that way (a text
 * filter, another sort) are the caller's to answer from the inventory.
 */
export function PagedTable({
  page,
  pageKey,
  refetchInterval = 5000,
  columns,
  selected = [],
  select,
  filterLabel,
  emptyMessage,
  filterActions,
  noFilterBox,
  disableSorting,
}: {
  page: (request: ListRequest) => Promise<TablePage>;
  pageKey: unknown[];
  refetchInterval?: number | false;
  columns: Column[];
  selected?: string[];
  select?: (ids: string[]) => void;
  filterLabel: string;
  emptyMessage?: string;
  filterActions?: React.ReactNode;
  noFilterBox?: boolean;
  disableSorting?: boolean;
}) {
  const client = useQueryClient();
  // The stock table's first reload, so the mount costs one request.
  const [request, setRequest] = useState<ListRequest>({
    pageSize: 10,
    sortBy: 'created_at desc',
    orderAscending: false,
    filter: '',
    pageToken: '',
  });
  const key = (request: ListRequest) => [...pageKey, request];
  const served = useQuery({
    queryKey: key(request),
    queryFn: () => page(request),
    refetchInterval,
    placeholderData: keepPreviousData,
  });
  // react-query keeps the same object while the page's content is unchanged,
  // so dataVersion changes only when something did.
  const rows = served.data?.rows ?? NO_ROWS;
  return (
    <CustomTable
      columns={columns}
      rows={rows}
      dataVersion={served.data}
      emptyMessage={
        served.isPending
          ? 'Loading...'
          : served.error
            ? `Could not list runs: ${(served.error as Error).message || served.error}`
            : emptyMessage
      }
      filterActions={filterActions}
      noFilterBox={noFilterBox}
      disableSorting={disableSorting}
      selectedIds={selected}
      updateSelection={select}
      disableSelection={!select}
      filterLabel={filterLabel}
      initialSortColumn='created_at'
      reload={async (next) => {
        const merged = { ...request, ...next };
        // The table re-reads its tokens when the page's content changes; the
        // page just fetched answers that without another request.
        const cached =
          JSON.stringify(merged) === JSON.stringify(request)
            ? client.getQueryData<TablePage>(key(merged))
            : undefined;
        if (cached) return cached.next;
        setRequest(merged);
        // One fetch, shared with the query the new request renders.
        const result = await client.fetchQuery({
          queryKey: key(merged),
          queryFn: () => page(merged),
        });
        return result.next;
      }}
    />
  );
}
