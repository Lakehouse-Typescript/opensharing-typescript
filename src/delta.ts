import { createHash } from 'node:crypto';
import { once } from 'node:events';
import type { ServerResponse } from 'node:http';
import {
  openTable,
  type DeltaStorage,
  type DeltaTable,
  type Metadata,
  type Protocol,
} from 'delta-typescript';
import { parseIcebergJson, stringifyIcebergJson } from 'iceberg-typescript/metadata';
import {
  capabilities,
  cdfEnabled,
  checkFeatures,
  lineWriter,
  metadataLine,
  protocolLine,
  type Capabilities,
  type FileAction,
} from './actions.js';
import type { Access } from './catalog.js';
import { body, numberParam, type Context } from './http.js';
import { selectFiles } from './predicates.js';
import { invalid, missing, SharingError, type ResponseFormat } from './protocol.js';
import { assertIdentity } from './storage.js';

function integer(value: unknown, name: string) {
  if (value === undefined) return;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0)
    invalid('Expected a nonnegative integer for ' + name);
  return value;
}

function time(value: unknown) {
  if (value === undefined) return;
  if (
    typeof value !== 'string' ||
    !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]00:00)$/i.test(value) ||
    !Number.isFinite(Date.parse(value))
  )
    invalid('Use an ISO 8601 timestamp in UTC');
  return Date.parse(value);
}

function parameters(ctx: Context, keys: readonly string[]) {
  const values: Record<string, unknown> = {};
  for (const key of keys) {
    const value = ctx.params.get(key);
    if (value === null) continue;
    if (key.startsWith('include')) {
      if (!/^(true|false)$/i.test(value)) invalid('Expected a boolean for ' + key);
      values[key] = value.toLowerCase() === 'true';
    } else
      values[key] =
        key === 'maxFiles' || key.toLowerCase().endsWith('version') ? numberParam(ctx.params, key) : value;
  }
  return values;
}

async function history(table: DeltaTable, storage: DeltaStorage) {
  const versions = new Map<number, number>();
  // Conventional Delta commits use log file times, even when commitInfo is absent.
  // A single listing also avoids downloading every commit before serving a short range.
  if (!table.protocol.writerFeatures?.includes('inCommitTimestamp')) {
    const listing = await (storage.listWithModificationTimes?.('_delta_log') ?? storage.list('_delta_log'));
    const commits = listing.filter(
      ({ name }) => /^\d{20}\.json$/.test(name) && BigInt(name.slice(0, 20)) <= table.version,
    );
    if (commits.every(({ modifiedAt }) => Number.isFinite(modifiedAt))) {
      let previous = -Infinity;
      for (const entry of commits.sort((a, b) => a.name.localeCompare(b.name))) {
        previous = Math.max(previous + 1, Math.trunc(Number(entry.modifiedAt)));
        versions.set(Number(entry.name.slice(0, 20)), previous);
      }
      return versions;
    }
  }
  // The Delta reader handles tables that enabled in-commit timestamps mid-history.
  for (const item of (await table.history()).reverse()) {
    const timestamp = item.timestamp ?? (await storage.stat?.(commitKey(item.version)))?.modifiedAt;
    if (timestamp != null) versions.set(Number(item.version), Math.trunc(Number(timestamp)));
  }
  return versions;
}
function at(times: Map<number, number>, target: number, after: boolean) {
  let previous: number | undefined;
  for (const [version, timestamp] of times) {
    if (after && timestamp >= target) return version;
    if (timestamp <= target) previous = version;
  }
  if (after || previous === undefined) invalid('Timestamp outside the retained history');
  return previous;
}

interface Refresh {
  keyId: string;
  grantId: string;
  tableId: string;
  version: number;
  expiresAt: number;
}
interface FileCursor extends Refresh {
  offset: number;
  commit?: number;
  /** A snapshot has one commit time across all pages, even if log file times change. */
  snapshotTime?: number | null;
  size: number;
  selection: string;
}

type FilePage = Omit<FileCursor, 'version'> & { version?: number };

interface ChangeRange {
  version: number;
  end: number;
  last: number;
  header: DeltaTable;
  times: Map<number, number>;
}

// An adjacent page can reuse its pinned history. An intervening reader or garbage
// collection simply makes the next request rebuild it from the retained log.
const recentRange = new WeakMap<Context['files'], { token: string; range: WeakRef<ChangeRange> }>();

function filePage(
  ctx: Context,
  access: Access,
  query: Record<string, unknown>,
  changes: boolean,
): FilePage | undefined {
  const size = integer(query.maxFiles, 'maxFiles');
  const token = query.pageToken;
  if (size === undefined && token === undefined) return;
  if (!changes && query.startingVersion !== undefined)
    invalid('Use the changes endpoint to page a commit range');
  if (size !== undefined && (size < 1 || size > 2147483647))
    invalid('Use a positive 32-bit integer for maxFiles');
  // Keep the cursor small even when the request contains large predicate hints.
  const kind = changes ? 'changes' : 'snapshot';
  const selection = createHash('sha256')
    .update(
      JSON.stringify(
        changes
          ? [
              query.startingVersion,
              query.startingTimestamp,
              query.endingVersion,
              query.endingTimestamp,
              query.includeHistoricalMetadata,
              query.includeHistoricalProtocol,
            ]
          : [query.version, query.timestamp, query.limitHint, query.predicateHints, query.jsonPredicateHints],
      ),
    )
    .digest('hex');
  const { files } = ctx;
  if (token === undefined) {
    return {
      ...files.ticket(access, 86_400_000),
      selection,
      size: size!,
      offset: 0,
    };
  }
  if (typeof token !== 'string') invalid('Expected a file page token');
  const cursor = files.tokens.verify<FileCursor>(kind, token);
  if (
    cursor.keyId !== access.recipient.keyId ||
    cursor.grantId !== access.grantId ||
    cursor.tableId !== access.table.id ||
    cursor.expiresAt <= files.catalog.now() ||
    cursor.selection !== selection
  )
    invalid('Supply an active page token for the same query');
  return { ...cursor, size: size ?? cursor.size };
}

async function plan(
  ctx: Context,
  access: Access,
  latest: DeltaTable,
  storage: DeltaStorage,
  action: string,
  query: Record<string, unknown>,
) {
  const changes = action === 'changes';
  const incremental = changes || query.startingVersion !== undefined;
  const startTime = time(query.startingTimestamp);
  const endTime = time(query.endingTimestamp);
  const timestamp = time(query.timestamp);
  let start = integer(query.startingVersion, 'startingVersion');
  let end = integer(query.endingVersion, 'endingVersion');
  let version = integer(query.version, 'version');
  const limit = integer(query.limitHint, 'limitHint');
  for (const key of ['includeHistoricalMetadata', 'includeHistoricalProtocol', 'includeRefreshToken']) {
    if (query[key] !== undefined && typeof query[key] !== 'boolean') invalid('Expected a boolean for ' + key);
  }
  if ([version, timestamp, start, startTime].filter((v) => v !== undefined).length > 1)
    invalid('Choose one snapshot or starting boundary');
  if (changes && start === undefined && startTime === undefined)
    invalid('Supply startingVersion or startingTimestamp');
  if (end !== undefined && endTime !== undefined) invalid('Choose one ending boundary');
  if (end !== undefined && !incremental) invalid('endingVersion requires startingVersion');
  if (!changes && (startTime !== undefined || endTime !== undefined))
    invalid('Timestamp ranges are available on changes');
  if (!access.table.history && (incremental || version !== undefined || timestamp !== undefined))
    throw new SharingError(403, 'PERMISSION_DENIED', 'The provider shares the current snapshot only');
  const page = filePage(ctx, access, query, changes);
  if (
    (query.refreshToken !== undefined || query.includeRefreshToken) &&
    (incremental || version !== undefined || timestamp !== undefined)
  )
    invalid('Use refresh tokens for current snapshot queries');
  if (query.refreshToken !== undefined) {
    if (typeof query.refreshToken !== 'string') invalid('Invalid refresh token');
    const refresh = ctx.files.tokens.verify<Refresh>('refresh', query.refreshToken);
    if (
      refresh.keyId !== access.recipient.keyId ||
      refresh.grantId !== access.grantId ||
      refresh.tableId !== access.table.id ||
      refresh.expiresAt <= ctx.files.catalog.now()
    )
      invalid('Invalid or expired refresh token');
    if (page?.version !== undefined && refresh.version !== page.version)
      invalid('Refresh and page tokens must select the same version');
    version = refresh.version;
  }
  const historical = incremental && (!changes || query.includeHistoricalMetadata === true);
  const needsTimes = incremental || version !== undefined || timestamp !== undefined;
  if (changes && page?.version !== undefined) {
    if (page.version > Number(latest.version)) invalid('Version unavailable');
    const recent = recentRange.get(ctx.files);
    const range = recent && recent.token === query.pageToken && recent.range.deref();
    if (range) return { ...range, changes, incremental, historical, limit, page };
  }
  // A change feed pins the upper bound as well as the header schema, including
  // when the original request left the ending version open.
  if (changes && page?.version !== undefined && page.version !== Number(latest.version)) {
    latest = await latest.atVersion(page.version).catch(() => invalid('Version unavailable'));
    assertIdentity(access.table, latest.metadata.id);
  }
  if (!changes) version = page?.version ?? version;
  const last = Number(latest.version);
  if ((start ?? version ?? 0) > last) invalid('Version is after the latest commit');
  // Recipients checkpoint the inclusive end after draining the feed. Returning a
  // shorter range would acknowledge commits that have yet to arrive.
  if (changes && end !== undefined && end > last) invalid('endingVersion is after the latest commit');
  let times: Map<number, number>;
  if (!incremental && page?.version !== undefined && page.snapshotTime !== undefined) {
    times = new Map();
    if (page.snapshotTime !== null) times.set(page.version, page.snapshotTime);
  } else {
    times = needsTimes ? await history(latest, storage) : new Map();
  }
  if (startTime !== undefined) start = at(times, startTime, true);
  if (endTime !== undefined) {
    if (endTime > (times.get(last) ?? Infinity)) invalid('endingTimestamp is after the latest commit');
    end = at(times, endTime, false);
  }
  if (timestamp !== undefined && version === undefined) version = at(times, timestamp, false);
  version = start ?? version ?? last;
  end = Math.min(end ?? last, last);
  if (version > last || end < version) invalid('Invalid version range');
  const first =
    version === last ? latest : await latest.atVersion(version).catch(() => invalid('Version unavailable'));
  assertIdentity(access.table, first.metadata.id);
  if (changes && !cdfEnabled(first.metadata))
    invalid('Change Data Feed was disabled at the starting version');
  const header = changes && !historical ? latest : first;
  return { version, end, changes, incremental, historical, header, times, limit, page, last };
}

interface CommitAction {
  protocol?: Protocol;
  metaData?: Metadata;
  add?: FileAction;
  remove?: FileAction;
  cdc?: FileAction;
  commitInfo?: { operation?: string; operationMetrics?: Record<string, string> };
}

function commitKey(version: number | bigint) {
  return '_delta_log/' + String(version).padStart(20, '0') + '.json';
}

async function commit(storage: DeltaStorage, version: number) {
  const bytes = await storage
    .read(commitKey(version))
    .catch(() => invalid('Missing retained commit ' + version));
  return new TextDecoder()
    .decode(bytes)
    .split('\n')
    .filter((line) => line.trim())
    .map((line) => parseIcebergJson(line) as CommitAction);
}

function noOpMerge(actions: CommitAction[]) {
  const info = actions.find((row) => row.commitInfo)?.commitInfo;
  return (
    info?.operation === 'MERGE' &&
    ['numTargetRowsInserted', 'numTargetRowsUpdated', 'numTargetRowsDeleted'].every(
      (k) => info.operationMetrics?.[k] === '0',
    )
  );
}

type Plan = Awaited<ReturnType<typeof plan>>;

interface SnapshotFiles {
  key: string | undefined;
  totals: { numFiles: number; size: bigint };
  selected: readonly FileAction[];
}

// Keep at most one unsigned selection per provider. A continuation can always
// rebuild it after collection or an intervening query using the pinned version.
const recentSelection = new WeakMap<Context['files'], WeakRef<SnapshotFiles>>();

function snapshotFiles(files: Context['files'], read: Plan, query: Record<string, unknown>): SnapshotFiles {
  const { page, header, version, limit } = read;
  const key = page && JSON.stringify([page.tableId, page.grantId, page.keyId, version, page.selection]);
  if (page?.offset) {
    const previous = recentSelection.get(files)?.deref();
    if (previous && previous.key === key) return previous;
  }
  const list = header.files();
  // A checkpoint can reorder the same version's add actions between requests.
  const ordered = page ? list.toSorted((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0)) : list;
  const selected = selectFiles(
    ordered,
    query.jsonPredicateHints,
    limit,
    Array.isArray(query.predicateHints) && !!query.predicateHints.length,
  );
  const totals = { numFiles: list.length, size: list.reduce((sum, file) => sum + BigInt(file.size), 0n) };
  const snapshot = { key, totals, selected };
  if (page && page.offset + page.size < selected.length) recentSelection.set(files, new WeakRef(snapshot));
  return snapshot;
}

async function* changes(
  storage: DeltaStorage,
  options: Capabilities,
  format: ResponseFormat,
  read: Plan,
  writer: ReturnType<typeof lineWriter>,
  protocolHistory: boolean,
) {
  const { page } = read;
  let remaining = page?.size ?? Infinity;
  for (let version = page?.commit ?? read.version; version <= read.end; version++) {
    const timestamp = read.times.get(version);
    if (timestamp === undefined) invalid('Missing commit timestamp for version ' + version);
    const actions = await commit(storage, version);
    const useCdc = read.changes && actions.some((a) => a.cdc);
    const skip = read.changes && !useCdc && noOpMerge(actions);
    // The prior page already emitted the history actions up to the cursor.
    const emitHistory = version > read.version && version !== page?.commit;
    for (const { protocol, metaData } of actions) {
      if (protocol) {
        checkFeatures(protocol, options, format);
        if (emitHistory && protocolHistory && format === 'delta')
          yield protocolLine(protocol, format, version);
      }
      if (metaData) {
        if (read.changes && !cdfEnabled(metaData)) invalid('Change Data Feed disabled at version ' + version);
        if (emitHistory && read.historical) yield metadataLine(metaData, format, version);
      }
    }
    if (skip) continue;
    if (read.changes && !useCdc) {
      // A vector replacement reuses the underlying data file. Emitting both
      // files as complete row images would repeat every unaffected row.
      const removed = new Map(
        actions.flatMap(({ remove }) => (remove?.dataChange ? [[remove.path, remove] as const] : [])),
      );
      for (const { add } of actions) {
        if (
          add?.dataChange &&
          removed.has(add.path) &&
          (add.deletionVector || removed.get(add.path)?.deletionVector)
        )
          invalid('Reading a deletion vector replacement requires explicit CDC files');
      }
    }
    let previousFiles: ReturnType<DeltaTable['files']> | undefined;
    const start = page?.commit === version ? page.offset : 0;
    for (let offset = start; offset < actions.length; offset++) {
      const { cdc, add, remove } = actions[offset]!;
      if (useCdc ? !cdc : !add?.dataChange && !remove?.dataChange) continue;
      // Stop at the next eligible action, before signing its file URL.
      if (remaining-- === 0) return { commit: version, offset };
      if (useCdc) {
        if (cdc) yield await writer.file('cdf', cdc, version, timestamp);
        continue;
      }
      if (add?.dataChange) yield await writer.file('add', add, version, timestamp);
      if (remove?.dataChange) {
        let file = remove;
        if (file.size == null || !file.partitionValues) {
          previousFiles ??= (await openTable(storage, { version: version - 1 })).files();
          const original = previousFiles.find((f) => f.path === file.path);
          if (!original) invalid('Missing removed file metadata');
          file = { ...file, size: original.size, partitionValues: original.partitionValues };
        }
        yield await writer.file('remove', file, version, timestamp);
      }
    }
  }
}

async function write(res: ServerResponse, line: unknown) {
  if (res.destroyed) throw new Error('Connection closed');
  if (!res.write(stringifyIcebergJson(line) + '\n'))
    await once(res, 'drain', { signal: AbortSignal.timeout(30_000) });
}

export async function delta(ctx: Context, access: Access, action: string) {
  const { req, res, files, params } = ctx;
  if (
    !['version', 'query', 'changes', 'metadata'].includes(action) ||
    (req.method !== (action === 'query' ? 'POST' : 'GET') && !(action === 'version' && req.method === 'HEAD'))
  )
    missing('Route');
  const query =
    action === 'query'
      ? await body(req)
      : parameters(
          ctx,
          action === 'changes'
            ? [
                'startingTimestamp',
                'endingTimestamp',
                'startingVersion',
                'endingVersion',
                'includeHistoricalMetadata',
                'includeHistoricalProtocol',
                'maxFiles',
                'pageToken',
              ]
            : ['version', 'timestamp'],
        );
  const storage = await files.sources.delta(access.table.location);
  const latest = await openTable(storage);
  assertIdentity(access.table, latest.metadata.id);
  if (action === 'version') {
    const date = time(params.get('startingTimestamp') ?? undefined);
    if (date !== undefined && !access.table.history)
      throw new SharingError(403, 'PERMISSION_DENIED', 'History access required');
    const version = date === undefined ? latest.version : at(await history(latest, storage), date, true);
    files.catalog.active(access.recipient.keyId, access.grantId, access.table.id);
    res.writeHead(200, { 'Delta-Table-Version': String(version) }).end();
    return;
  }
  const options = capabilities(ctx);
  const read = await plan(ctx, access, latest, storage, action, query);
  const { header, incremental, version, page } = read;
  const { protocol, metadata } = header;
  const format = protocol.minReaderVersion === 1 && options.formats.includes('parquet') ? 'parquet' : 'delta';
  if (!options.formats.includes(format)) invalid('Request a Delta response for this table protocol');
  if (action !== 'metadata') {
    checkFeatures(protocol, options, format);
    const mode = metadata.configuration['delta.columnMapping.mode'];
    if (mode && mode !== 'none' && !options.features.includes('columnmapping'))
      invalid('Advertise columnMapping in readerFeatures');
  }
  const writer = lineWriter(ctx, access, format, options);
  const snapshot = read.changes ? undefined : snapshotFiles(files, read, query);
  const end = action !== 'metadata' && (options.end || query.includeRefreshToken === true || !!page);
  const protocolHistory = incremental && query.includeHistoricalProtocol === true;
  const stream = incremental ? changes(storage, options, format, read, writer, protocolHistory) : undefined;
  // Validate the first change before committing a successful HTTP status.
  const first = await stream?.next();
  files.catalog.active(access.recipient.keyId, access.grantId, access.table.id);
  res.setHeader('Content-Type', 'application/x-ndjson; charset=utf-8');
  res.setHeader('Delta-Table-Version', version);
  res.setHeader(
    'Delta-Sharing-Capabilities',
    'responseformat=' + format + (end ? ';includeendstreamaction=true' : ''),
  );
  if (options.hash) res.setHeader('fileidhash', options.hash);
  try {
    await write(
      res,
      protocolLine(
        protocol,
        format,
        protocolHistory && header.version === BigInt(version) ? version : undefined,
      ),
    );
    await write(
      res,
      metadataLine(
        metadata,
        format,
        read.changes && !read.historical ? undefined : version,
        snapshot?.totals,
      ),
    );
    let nextPageToken: string | undefined;
    if (stream && first) {
      let line = first;
      while (!line.done) {
        await write(res, line.value);
        line = await stream.next();
      }
      if (page && line.value) {
        nextPageToken = files.tokens.sign('changes', {
          ...page,
          version: read.last,
          ...line.value,
        } satisfies FileCursor);
        recentRange.set(files, { token: nextPageToken, range: new WeakRef(read) });
      }
    } else if (action === 'query' && snapshot) {
      const { selected } = snapshot;
      const offset = page?.offset ?? 0;
      const stop = page ? Math.min(offset + page.size, selected.length) : selected.length;
      if (page && stop < selected.length)
        nextPageToken = files.tokens.sign('snapshot', {
          ...page,
          version,
          snapshotTime: read.times.get(version) ?? null,
          offset: stop,
        } satisfies FileCursor);
      const historical = query.version !== undefined || query.timestamp !== undefined;
      for (let i = offset; i < stop; i++)
        await write(
          res,
          await writer.file(
            'file',
            selected[i]!,
            historical ? version : undefined,
            historical ? read.times.get(version) : undefined,
          ),
        );
    }
    if (end) {
      const refresh = query.includeRefreshToken
        ? files.tokens.sign('refresh', {
            tableId: access.table.id,
            grantId: access.grantId,
            keyId: access.recipient.keyId,
            version,
            expiresAt: files.catalog.now() + 86_400_000,
          })
        : undefined;
      await write(res, writer.end(refresh, nextPageToken));
    }
    res.end();
  } catch (error) {
    if (!end || res.destroyed) throw error;
    const message = error instanceof SharingError ? error.message : 'Failed to read data files';
    res.end(
      stringifyIcebergJson({
        endStreamAction: {
          errorMessage: message,
          httpStatusErrorCode: error instanceof SharingError ? error.status : 500,
        },
      }) + '\n',
    );
  }
}
