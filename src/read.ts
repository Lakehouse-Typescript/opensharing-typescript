import { openTable, type BrowserReadOptions, type DeltaStorage, type Row } from 'delta-typescript/browser';
import { stringifyIcebergJson } from 'iceberg-typescript';
import { isRecord, type Action, type Query, type QueryResult, type Snapshot } from './protocol.js';
import { fileBytes, malformed, type FileReference } from './transport.js';

export type DeltaReadOptions = Snapshot &
  Pick<Query, 'maxFiles'> &
  Pick<BrowserReadOptions, 'columns' | 'limit' | 'where' | 'signal'>;
export interface ChangeRow extends Row {
  _change_type: 'insert' | 'delete' | 'update_preimage' | 'update_postimage';
  _commit_version: bigint;
  _commit_timestamp: Date;
}
export const readerFeatures = [
  'columnMapping',
  'deletionVectors',
  'timestampNtz',
  'typeWidening',
  'typeWidening-preview',
  'variantType',
  'variantShredding',
  'vacuumProtocolCheck',
  'v2Checkpoint',
];

type DataFile = {
  kind: 'add' | 'remove' | 'cdc';
  data: Record<string, unknown>;
  url: string;
  version: number | undefined;
  timestamp: number | undefined;
};

function unpack(action: Action): DataFile | undefined {
  if ('protocol' in action || 'metaData' in action || 'endStreamAction' in action) return;
  const file =
    'file' in action
      ? action.file
      : 'add' in action
        ? action.add
        : 'remove' in action
          ? action.remove
          : action.cdf;
  const { version, timestamp } = file;
  if ('deltaSingleAction' in file) {
    const single = file.deltaSingleAction;
    const kind = single.add ? 'add' : single.remove ? 'remove' : 'cdc';
    const data = single[kind];
    if (!data || typeof data.path !== 'string') malformed('Missing Delta file action');
    return { kind, data, url: data.path, version, timestamp };
  }
  const kind = 'remove' in action ? 'remove' : 'cdf' in action ? 'cdc' : 'add';
  const { url, partitionValues, size, stats } = file;
  return { kind, data: { partitionValues, size, stats }, url, version, timestamp };
}

// Present one immutable commit to the Delta reader. Only the signed URLs in
// this response are reachable, and storage requests carry no profile token.
class SnapshotLog implements DeltaStorage {
  readonly #files = new Map<string, FileReference>();
  readonly #lines: string[] = [];
  readonly #fetch: typeof fetch;
  constructor(
    protocol: Record<string, unknown>,
    metadata: Record<string, unknown>,
    fetcher: typeof fetch,
    cdc = false,
  ) {
    this.#fetch = fetcher;
    const raw = metadata.deltaMetadata ?? metadata;
    if (!isRecord(raw) || typeof raw.schemaString !== 'string') malformed('Invalid Delta metadata');
    const schema = JSON.parse(raw.schemaString);
    const configuration = isRecord(raw.configuration) ? { ...raw.configuration } : {};
    if (cdc) {
      // CDC files carry _change_type by name, even when the table's columns have IDs.
      // Resolve the data columns by their physical names in this one-file snapshot.
      if (configuration['delta.columnMapping.mode'] === 'id')
        configuration['delta.columnMapping.mode'] = 'name';
      schema.fields.push({
        name: '_change_type',
        type: 'string',
        nullable: false,
        metadata: { 'delta.columnMapping.physicalName': '_change_type' },
      });
    }
    const metaData = { ...raw, schemaString: JSON.stringify(schema), configuration };
    this.#lines.push(
      stringifyIcebergJson({ protocol: protocol.deltaProtocol ?? { minWriterVersion: 2, ...protocol } }),
      stringifyIcebergJson({ metaData }),
    );
  }
  add({ data, url }: DataFile) {
    const path = 'file-' + this.#files.size + '.parquet';
    const { size } = data;
    if (typeof size !== 'number' && typeof size !== 'bigint') malformed('Missing Delta file size');
    this.#files.set(path, { url, size });
    const add = { modificationTime: 0, ...data, path, dataChange: true };
    const vector = data.deletionVector;
    if (isRecord(vector) && vector.storageType !== 'i') {
      if (vector.storageType !== 'p' || typeof vector.pathOrInlineDv !== 'string')
        malformed('Expected a signed vector URL');
      const key = path + '.bin';
      this.#files.set(key, { url: vector.pathOrInlineDv });
      Object.assign(add, { deletionVector: { ...vector, pathOrInlineDv: key } });
    }
    this.#lines.push(stringifyIcebergJson({ add }));
  }
  async list(directory: string) {
    return directory === '_delta_log' ? [{ name: '00000000000000000000.json', modifiedAt: 0 }] : [];
  }
  async read(key: string, range?: { start: number; end: number }, signal?: AbortSignal) {
    if (key === '_delta_log/00000000000000000000.json')
      return new TextEncoder().encode(this.#lines.join('\n') + '\n');
    const file = this.#files.get(key);
    if (!file) malformed('Missing shared file reference');
    return fileBytes(this.#fetch, file, range, signal);
  }
}

type LoadPage = (token?: string) => Promise<QueryResult>;

function sameJson(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (Array.isArray(a) && Array.isArray(b))
    return a.length === b.length && a.every((value, i) => sameJson(value, b[i]));
  if (!isRecord(a) || !isRecord(b)) return false;
  const keys = Object.keys(a);
  return (
    keys.length === Object.keys(b).length &&
    keys.every((key) => Object.hasOwn(b, key) && sameJson(a[key], b[key]))
  );
}

// Page statistics and descriptive fields may vary. The table and its read schema must agree.
function sameHeader(a: Action, b: Action): boolean {
  if (!('metaData' in a) || !('metaData' in b)) return sameJson(a, b);
  const left = a.metaData.deltaMetadata ?? a.metaData;
  const right = b.metaData.deltaMetadata ?? b.metaData;
  if (!isRecord(left) || !isRecord(right) || a.metaData.version !== b.metaData.version) return false;
  for (const key of ['id', 'format', 'partitionColumns', 'configuration'])
    if (!sameJson(left[key], right[key])) return false;
  if (left.schemaString === right.schemaString) return true;
  if (typeof left.schemaString !== 'string' || typeof right.schemaString !== 'string') return false;
  try {
    return sameJson(JSON.parse(left.schemaString), JSON.parse(right.schemaString));
  } catch {
    return false;
  }
}

// Every response repeats the initial protocol and metadata. Only forward them once,
// so that a later page cannot undo schema evolution in the middle of a change feed.
async function* fileActions(load: LoadPage, signal?: AbortSignal): AsyncGenerator<Action> {
  let token: string | undefined;
  const headers: Action[] = [];
  let initial: Pick<QueryResult, 'version' | 'format'> | undefined;
  const seen = new Set<string>();
  do {
    signal?.throwIfAborted();
    const page = await load(token);
    initial ??= { version: page.version, format: page.format };
    let index = 0;
    let next: string | undefined;
    for await (const action of page.actions) {
      signal?.throwIfAborted();
      if (index < 2) {
        if (
          initial.version !== page.version ||
          initial.format !== page.format ||
          (token && !sameHeader(headers[index]!, action))
        )
          malformed('Delta response changed between pages');
        headers[index++] = action;
        if (token) continue;
      }
      if ('endStreamAction' in action) next = action.endStreamAction.nextPageToken;
      else yield action;
    }
    if (next && seen.has(next)) malformed('Repeated file page token');
    if (next) seen.add(next);
    // Flush only after validating the full page, including a legacy response without an end marker.
    yield { endStreamAction: next ? { nextPageToken: next } : {} };
    token = next;
  } while (token);
}

export async function* readDelta(load: LoadPage, fetcher: typeof fetch, options: BrowserReadOptions) {
  let remaining = options.limit;
  let protocol: Record<string, unknown> | undefined, metadata: Record<string, unknown> | undefined;
  let log: SnapshotLog | undefined;
  for await (const action of fileActions(load, options.signal)) {
    if ('protocol' in action && !protocol) {
      protocol = action.protocol;
      continue;
    }
    if ('metaData' in action && !metadata) {
      metadata = action.metaData;
      continue;
    }
    if (!protocol || !metadata) malformed('Missing snapshot metadata');
    log ??= new SnapshotLog(protocol, metadata, fetcher);
    if (!('endStreamAction' in action)) {
      const file = unpack(action);
      if (!file || file.kind !== 'add') malformed('Unexpected snapshot action');
      log.add(file);
      continue;
    }
    const raw = metadata.deltaMetadata ?? metadata;
    if (action.endStreamAction.nextPageToken && (!isRecord(raw) || typeof raw.id !== 'string' || !raw.id))
      malformed('Missing table ID on a snapshot page');
    const table = await openTable(log);
    // A page contains files. The row limit applies after filtering across the entire snapshot.
    for await (const row of table.scan(
      remaining === undefined ? options : { ...options, limit: remaining },
    )) {
      yield row;
      if (remaining !== undefined && --remaining === 0) return;
    }
    if (remaining === 0) return;
    log = undefined;
  }
}

export async function* readChanges(
  load: LoadPage,
  fetcher: typeof fetch,
  signal?: AbortSignal,
): AsyncGenerator<ChangeRow> {
  let protocol: Record<string, unknown> | undefined, metadata: Record<string, unknown> | undefined;
  for await (const action of fileActions(load, signal)) {
    if ('protocol' in action) {
      protocol = action.protocol;
      continue;
    }
    if ('metaData' in action) {
      metadata = action.metaData;
      continue;
    }
    const file = unpack(action);
    if (!file) continue;
    if (!protocol || !metadata || file.version === undefined || file.timestamp === undefined)
      malformed('Incomplete change metadata');
    const log = new SnapshotLog(protocol, metadata, fetcher, file.kind === 'cdc');
    log.add(file);
    const table = await openTable(log);
    for await (const row of table.scan(signal ? { signal } : {})) {
      const change = file.kind === 'add' ? 'insert' : file.kind === 'remove' ? 'delete' : row._change_type;
      if (
        change !== 'insert' &&
        change !== 'delete' &&
        change !== 'update_preimage' &&
        change !== 'update_postimage'
      )
        malformed('Invalid change type');
      yield {
        ...row,
        _change_type: change,
        _commit_version: BigInt(file.version),
        _commit_timestamp: new Date(file.timestamp),
      };
    }
  }
}
