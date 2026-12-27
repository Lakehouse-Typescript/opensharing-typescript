import { openTable, type BrowserReadOptions, type DeltaStorage, type Row } from 'delta-typescript/browser';
import { stringifyIcebergJson } from 'iceberg-typescript';
import { isRecord, type Action, type QueryResult, type Snapshot } from './protocol.js';
import { fileBytes, malformed } from './transport.js';

export type DeltaReadOptions = Snapshot & Pick<BrowserReadOptions, 'columns' | 'limit' | 'where' | 'signal'>;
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
  if ('protocol' in action || 'metaData' in action) return;
  if ('endStreamAction' in action) {
    if (action.endStreamAction.nextPageToken) malformed('This query requires additional pages');
    return;
  }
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
  readonly #urls = new Map<string, string>();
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
    const path = 'file-' + this.#urls.size + '.parquet';
    this.#urls.set(path, url);
    const add = { modificationTime: 0, ...data, path, dataChange: true };
    const vector = data.deletionVector;
    if (isRecord(vector) && vector.storageType !== 'i') {
      if (vector.storageType !== 'p' || typeof vector.pathOrInlineDv !== 'string')
        malformed('Expected a signed vector URL');
      const key = path + '.bin';
      this.#urls.set(key, vector.pathOrInlineDv);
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
    const url = this.#urls.get(key);
    if (!url) malformed('Missing shared file reference');
    return fileBytes(this.#fetch, url, range, signal);
  }
}

export async function* readDelta(response: QueryResult, fetcher: typeof fetch, options: BrowserReadOptions) {
  let protocol: Record<string, unknown> | undefined;
  let log: SnapshotLog | undefined;
  for await (const action of response.actions) {
    if ('protocol' in action && !protocol) protocol = action.protocol;
    else if ('metaData' in action && protocol && !log)
      log = new SnapshotLog(protocol, action.metaData, fetcher);
    else {
      const file = unpack(action);
      if (file && file.kind === 'add' && log) log.add(file);
      else if (!('endStreamAction' in action)) malformed('Unexpected snapshot action');
    }
  }
  if (!log) malformed('Missing snapshot metadata');
  yield* (await openTable(log)).scan(options);
}

export async function* readChanges(
  response: QueryResult,
  fetcher: typeof fetch,
  signal?: AbortSignal,
): AsyncGenerator<ChangeRow> {
  let protocol: Record<string, unknown> | undefined, metadata: Record<string, unknown> | undefined;
  for await (const action of response.actions) {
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
