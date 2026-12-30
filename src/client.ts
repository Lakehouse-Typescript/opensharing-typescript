import {
  activeProfile,
  check,
  fileBytes,
  malformed,
  result,
  tableVersion,
  type FileReference,
} from './transport.js';
import {
  invalid,
  isRecord,
  objectName,
  parseProfile,
  type Changes,
  type ListOptions,
  type Page,
  type Profile,
  type Query,
  type QueryOptions,
  type Schema,
  type Share,
  type SharedTable,
  type Snapshot,
  type TableName,
} from './protocol.js';
import {
  readDelta,
  readChanges,
  readerFeatures,
  type ChangeReadOptions,
  type DeltaReadOptions,
} from './read.js';

export { SharingError, createProfile, parseProfile } from './protocol.js';
export type { FileReference } from './transport.js';
export type {
  Action,
  Changes,
  DeltaFile,
  EndStreamAction,
  FileInfo,
  ListOptions,
  Page,
  Profile,
  Query,
  QueryOptions,
  QueryResult,
  RecipientToken,
  ResponseFormat,
  Schema,
  Share,
  ShareDetails,
  SharedFile,
  SharedTable,
  Snapshot,
  TableFormat,
  TableName,
} from './protocol.js';
export type { DeltaReadOptions, ChangeReadOptions, ChangeRow } from './read.js';

export interface ClientOptions {
  fetch?: typeof fetch;
}

function segment(value: string, kind: 'share' | 'schema' | 'table') {
  objectName(value, kind);
  return encodeURIComponent(value);
}
function tables(share: string, schema: string) {
  return '/shares/' + segment(share, 'share') + '/schemas/' + segment(schema, 'schema') + '/tables';
}
function tablePath({ share, schema, name }: TableName) {
  return tables(share, schema) + '/' + segment(name, 'table');
}
function suffix(options: object) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(options)) if (value !== undefined) params.set(key, String(value));
  return params.size ? '?' + params.toString() : '';
}

function readOptions(maxFiles?: number, signal?: AbortSignal): QueryOptions {
  if (maxFiles !== undefined && (!Number.isSafeInteger(maxFiles) || maxFiles < 1 || maxFiles > 2147483647))
    invalid('Use a positive 32-bit integer for maxFiles');
  return {
    responseFormat: 'delta',
    readerFeatures,
    includeEndStreamAction: true,
    ...(signal && { signal }),
  };
}

function changeColumns(columns?: readonly string[]) {
  if (columns === undefined) {
    return;
  }
  if (!Array.isArray(columns)) {
    invalid('Expected a list of change columns');
  }
  const names = new Set<string>();
  for (const name of columns) {
    if (typeof name !== 'string' || names.has(name)) {
      invalid('Expected distinct change column names');
    }
    names.add(name);
  }
  names.delete('_change_type');
  names.delete('_commit_version');
  names.delete('_commit_timestamp');
  return [...names];
}

export class SharingClient {
  readonly #profile: Profile;
  readonly #fetch: typeof fetch;
  constructor(profile: Profile | string, options: ClientOptions = {}) {
    this.#profile = parseProfile(profile);
    this.#fetch = options.fetch ?? globalThis.fetch.bind(globalThis);
  }
  async #send(path: string, init: RequestInit = {}) {
    activeProfile(this.#profile);
    const headers = new Headers(init.headers);
    headers.set('Authorization', 'Bearer ' + this.#profile.bearerToken);
    return check(
      await this.#fetch(this.#profile.endpoint + path, {
        ...init,
        headers,
        credentials: 'omit',
        redirect: 'error',
        cache: 'no-store',
        referrerPolicy: 'no-referrer',
      }),
    );
  }
  async #page<T>(path: string, options: ListOptions): Promise<Page<T>> {
    const value: unknown = await (await this.#send(path + suffix(options))).json();
    if (
      !isRecord(value) ||
      (value.items !== undefined && !Array.isArray(value.items)) ||
      (value.nextPageToken !== undefined && typeof value.nextPageToken !== 'string')
    )
      malformed('Invalid list response');
    return {
      items: (value.items ?? []) as T[],
      ...(value.nextPageToken && { nextPageToken: value.nextPageToken }),
    };
  }
  listShares(options: ListOptions = {}) {
    return this.#page<Share>('/shares', options);
  }
  async getShare(share: string): Promise<Share> {
    const data = await (await this.#send('/shares/' + segment(share, 'share'))).json();
    if (!isRecord(data?.share) || typeof data.share.name !== 'string') malformed('Missing share');
    return data.share as unknown as Share;
  }
  listSchemas(share: string, options: ListOptions = {}) {
    return this.#page<Schema>('/shares/' + segment(share, 'share') + '/schemas', options);
  }
  listTables(share: string, schema: string, options: ListOptions = {}) {
    return this.#page<SharedTable>(tables(share, schema), options);
  }
  listAllTables(share: string, options: ListOptions = {}) {
    return this.#page<SharedTable>('/shares/' + segment(share, 'share') + '/all-tables', options);
  }
  async getTable(table: TableName, signal?: AbortSignal): Promise<SharedTable> {
    const data = await (await this.#send(tablePath(table), { signal: signal ?? null })).json();
    if (typeof data?.name !== 'string' || typeof data?.schema !== 'string' || typeof data?.share !== 'string')
      malformed('Missing table');
    return data;
  }
  async *#pages<T>(load: (options: ListOptions) => Promise<Page<T>>, size: number) {
    if (!Number.isSafeInteger(size) || size < 1) invalid('Use a positive page size');
    const seen = new Set<string>();
    let request: ListOptions = { maxResults: size };
    for (;;) {
      const { items, nextPageToken } = await load(request);
      if (nextPageToken && seen.has(nextPageToken)) malformed('Repeated page token');
      yield* items;
      if (!nextPageToken) return;
      seen.add(nextPageToken);
      request = { maxResults: size, pageToken: nextPageToken };
    }
  }
  shares(pageSize = 100) {
    return this.#pages((options) => this.listShares(options), pageSize);
  }
  schemas(share: string, pageSize = 100) {
    return this.#pages((options) => this.listSchemas(share, options), pageSize);
  }
  tables(share: string, schema?: string, pageSize = 100) {
    return this.#pages(
      (options) =>
        schema === undefined ? this.listAllTables(share, options) : this.listTables(share, schema, options),
      pageSize,
    );
  }
  async getTableVersion(table: TableName, startingTimestamp?: string, signal?: AbortSignal) {
    return tableVersion(
      await this.#send(tablePath(table) + '/version' + suffix({ startingTimestamp }), {
        signal: signal ?? null,
      }),
    );
  }
  async #actions(path: string, options: QueryOptions, body?: Query) {
    const values: string[] = [];
    if (options.responseFormat) values.push('responseformat=' + options.responseFormat);
    if (options.readerFeatures) values.push('readerfeatures=' + options.readerFeatures.join(','));
    if (options.includeEndStreamAction) values.push('includeendstreamaction=true');
    const headers = new Headers({ Accept: 'application/x-ndjson' });
    if (values.length) headers.set('delta-sharing-capabilities', values.join(';'));
    if (options.fileIdHash) headers.set('fileidhash', options.fileIdHash);
    if (body) headers.set('Content-Type', 'application/json');
    const response = await this.#send(path, {
      headers,
      signal: options.signal ?? null,
      ...(body && { method: 'POST', body: JSON.stringify(body) }),
    });
    try {
      return result(response, options);
    } catch (error) {
      await response.body?.cancel();
      throw error;
    }
  }
  getTableMetadata(table: TableName, snapshot: Snapshot = {}, options: QueryOptions = {}) {
    return this.#actions(tablePath(table) + '/metadata' + suffix(snapshot), options);
  }
  queryTable(table: TableName, query: Query = {}, options: QueryOptions = {}) {
    return this.#actions(tablePath(table) + '/query', options, query);
  }
  queryChanges(table: TableName, bounds: Changes, options: QueryOptions = {}) {
    return this.#actions(tablePath(table) + '/changes' + suffix(bounds), options);
  }
  download(file: FileReference, signal?: AbortSignal) {
    return fileBytes(this.#fetch, file, undefined, signal);
  }
  scan(table: TableName, options: DeltaReadOptions = {}) {
    const target = { ...table };
    const { version, timestamp, maxFiles, columns, where, ...rest } = options;
    const read = {
      ...rest,
      ...(columns !== undefined && { columns: [...columns] }),
      ...(where !== undefined && { where: typeof where === 'object' ? structuredClone(where) : where }),
    };
    const query = {
      ...(version !== undefined && { version }),
      ...(timestamp !== undefined && { timestamp }),
      ...(maxFiles !== undefined && { maxFiles }),
      ...(read.where === undefined &&
        read.limit !== undefined &&
        Number.isInteger(read.limit) &&
        read.limit >= 0 &&
        read.limit <= 2147483647 && { limitHint: read.limit }),
    };
    return readDelta(
      (pageToken) =>
        this.queryTable(
          target,
          pageToken ? { ...query, pageToken } : query,
          readOptions(maxFiles, read.signal),
        ),
      this.#fetch,
      read,
      version,
    );
  }
  async read(table: TableName, options: DeltaReadOptions = {}) {
    const rows = [];
    for await (const row of this.scan(table, options)) rows.push(row);
    return rows;
  }
  /** Project data columns locally and keep the type, version and timestamp on every change. */
  changes(table: TableName, bounds: ChangeReadOptions, signal?: AbortSignal) {
    const target = { ...table };
    const { columns, ...range } = bounds;
    const projection = changeColumns(columns);
    const query = { ...range, includeHistoricalMetadata: true, includeHistoricalProtocol: true };
    return readChanges(
      (pageToken) =>
        this.queryChanges(
          target,
          pageToken ? { ...query, pageToken } : query,
          readOptions(query.maxFiles, signal),
        ),
      this.#fetch,
      query,
      signal,
      projection,
    );
  }
}
