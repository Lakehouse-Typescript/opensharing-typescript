import { realpath } from 'node:fs/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { FileStorage, openTable, type DeltaStorage } from 'delta-typescript';
import { LocalTable } from 'iceberg-typescript/table';
import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { StorageCredential } from 'iceberg-typescript/rest';
import { invalid, SharingError, type TableName } from './protocol.js';
import type { Access, TableRecord, TableRegistration } from './catalog.js';

export interface StorageRequest extends TableName {
  location: string;
  recipient: string;
  expiresAt: number;
}
export interface IcebergSource {
  metadataLocation: string;
  metadata: TableMetadata;
}
export interface RemoteStorage {
  delta?: {
    storage(location: string): DeltaStorage | Promise<DeltaStorage>;
    /** Sign exactly this decoded table-relative object key for GET. */
    sign(request: StorageRequest & { key: string }): Promise<string>;
  };
  iceberg?: {
    load(location: string): Promise<IcebergSource>;
    /** Issue read-only credentials for this table root, expiring by expiresAt. */
    credentials(request: StorageRequest): Promise<StorageCredential[]>;
  };
}

export function requestFor({ table, recipient }: Access, expiresAt: number): StorageRequest {
  const { share, schema, name, location } = table;
  return { share, schema, name, location, recipient: recipient.name, expiresAt };
}

export function isLocal(location: string) {
  return location.startsWith('file:');
}

// Iceberg uses a single-slash Hadoop file URI for paths containing literal URI characters.
export function diskPath(location: string) {
  return /^file:\/(?!\/)/.test(location) ? location.slice(5) : fileURLToPath(location);
}

export function assertIdentity(table: TableRecord, id: string | undefined) {
  if (!id || table.sourceId !== id)
    throw new SharingError(409, 'SOURCE_CHANGED', 'The provider must register the replacement table');
}

export class Sources {
  constructor(readonly remote: RemoteStorage = {}) {}
  async register(input: TableRegistration) {
    const { format, history } = input;
    if (format !== 'delta' && format !== 'iceberg') invalid('Expected delta or iceberg');
    if (history !== undefined && typeof history !== 'boolean') invalid('history must be a boolean');
    if (format === 'iceberg' && history === false)
      invalid('Iceberg directory access includes retained history');
    let location = input.location;
    if (!location || typeof location !== 'string') invalid('Supply a table directory or storage URI');
    if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(location) || isLocal(location)) {
      const path = await realpath(isLocal(location) ? diskPath(location) : location);
      location = pathToFileURL(path).href;
    } else {
      const url = new URL(location);
      if (url.username || url.password || url.search || url.hash || !url.hostname)
        invalid('Use a storage URI without credentials, query, or fragment');
      location = location.replace(/\/+$/, '');
    }
    const iceberg = format === 'iceberg' ? await this.iceberg(location) : undefined;
    const sourceId = iceberg
      ? iceberg.metadata['table-uuid']
      : (await openTable(await this.delta(location))).metadata.id;
    if (iceberg) location = iceberg.metadata.location;
    if (!sourceId) invalid('Use a table with a stable UUID');
    return { location, sourceId };
  }
  async delta(location: string): Promise<DeltaStorage> {
    if (isLocal(location)) return new FileStorage(new URL(location), { allowExternalFiles: false });
    if (!this.remote.delta) invalid('Configure remote Delta storage');
    return this.remote.delta.storage(location);
  }
  async iceberg(location: string) {
    if (isLocal(location)) {
      const table = await LocalTable.open(diskPath(location));
      if (!isLocal(table.location()) || diskPath(table.location()) !== diskPath(location))
        invalid('Iceberg metadata must point to the registered table root');
      return { metadataLocation: table.metadataLocation, metadata: table.metadata };
    }
    if (!this.remote.iceberg) invalid('Configure remote Iceberg storage');
    const value = await this.remote.iceberg.load(location);
    if (value.metadata.location !== location) invalid('Iceberg location differs from its registered root');
    return value;
  }
}
