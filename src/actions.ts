import { createHash } from 'node:crypto';
import type { AddFile, Metadata, Protocol } from 'delta-typescript';
import type { Access } from './catalog.js';
import type { Context } from './http.js';
import { invalid, type ResponseFormat } from './protocol.js';

export interface Capabilities {
  formats: ResponseFormat[];
  features: string[];
  end: boolean;
  hash: ResponseFormat | undefined;
}

function format(value: string): ResponseFormat {
  if (value !== 'delta' && value !== 'parquet') invalid('Expected parquet or delta');
  return value;
}
export function capabilities({ req }: Context): Capabilities {
  const fields = new Map<string, string>();
  for (const entry of String(req.headers['delta-sharing-capabilities'] ?? '')
    .toLowerCase()
    .split(';')) {
    const [key, value] = entry.split('=');
    if (key && value !== undefined) fields.set(key.trim(), value.trim());
  }
  const end = fields.get('includeendstreamaction') ?? 'false';
  if (!['true', 'false'].includes(end)) invalid('Expected a boolean includeEndStreamAction');
  const hash = req.headers.fileidhash;
  return {
    formats: (fields.get('responseformat') ?? 'parquet').split(',').map((v) => format(v.trim())),
    features: (fields.get('readerfeatures') ?? '').split(',').map((f) => f.trim()),
    end: end === 'true',
    hash: hash === undefined ? undefined : format(String(hash).trim().toLowerCase()),
  };
}

export function checkFeatures(protocol: Protocol, options: Capabilities, format: ResponseFormat) {
  if (format === 'parquet' && protocol.minReaderVersion !== 1)
    invalid('Request a Delta response for this table protocol');
  if (options.formats.includes('delta')) {
    for (const feature of protocol.readerFeatures ?? []) {
      if (!options.features.includes(feature.toLowerCase()))
        invalid('Required Delta reader feature: ' + feature);
    }
  }
}

export function protocolLine(protocol: Protocol, format: ResponseFormat, version?: number) {
  return {
    protocol:
      format === 'delta'
        ? { deltaProtocol: protocol, version }
        : { minReaderVersion: protocol.minReaderVersion },
  };
}
export function cdfEnabled(metadata: Metadata) {
  return metadata.configuration?.['delta.enableChangeDataFeed']?.toLowerCase() === 'true';
}
export function metadataLine(
  metadata: Metadata,
  format: ResponseFormat,
  version?: number,
  totals?: { numFiles: number; size: bigint },
) {
  const info = {
    version,
    ...totals,
    accessModes: ['url'],
  };
  const { id, name, description, schemaString, partitionColumns } = metadata;
  return {
    metaData:
      format === 'delta'
        ? { ...info, deltaMetadata: metadata }
        : {
            ...info,
            id,
            name,
            description,
            format: { provider: 'parquet' },
            schemaString,
            partitionColumns,
            configuration: cdfEnabled(metadata) ? { enableChangeDataFeed: 'true' } : {},
          },
  };
}

type Vector = NonNullable<AddFile['deletionVector']>;
function vectorPath(dv: Vector) {
  if (dv.storageType === 'p') return dv.pathOrInlineDv;
  if (dv.storageType !== 'u' || dv.pathOrInlineDv.length < 20) invalid('Invalid deletion vector descriptor');
  // A relative Delta vector ends in a Z85-encoded 16-byte UUID.
  const alphabet = '0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#';
  const text = dv.pathOrInlineDv.slice(-20);
  const prefix = dv.pathOrInlineDv.slice(0, -20);
  let hex = '';
  for (let i = 0; i < 20; i += 5) {
    let group = 0;
    for (const char of text.slice(i, i + 5)) {
      const n = alphabet.indexOf(char);
      if (n < 0) invalid('Invalid deletion vector UUID');
      group = group * 85 + n;
    }
    if (group > 0xffffffff) invalid('Invalid deletion vector UUID');
    hex += group.toString(16).padStart(8, '0');
  }
  const uuid = [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join(
    '-',
  );
  return (prefix ? prefix + '/' : '') + 'deletion_vector_' + uuid + '.bin';
}

export type FileAction = Pick<
  AddFile,
  'path' | 'size' | 'partitionValues' | 'dataChange' | 'stats' | 'deletionVector'
>;
export function lineWriter(ctx: Context, access: Access, format: ResponseFormat, options: Capabilities) {
  const { files, endpoint } = ctx;
  const ticket = files.ticket(access);
  const url = (key: string) => files.deltaUrl(endpoint, access, ticket, key);
  const hash = (key: string) =>
    createHash((options.hash ?? format) === 'delta' ? 'sha256' : 'md5')
      .update(key)
      .digest('hex');
  let hasFiles = false;
  return {
    end(refreshToken?: string, nextPageToken?: string) {
      return {
        endStreamAction: {
          refreshToken,
          nextPageToken,
          minUrlExpirationTimestamp: hasFiles ? ticket.expiresAt : undefined,
        },
      };
    },
    async file(
      kind: 'file' | 'add' | 'remove' | 'cdf',
      file: FileAction,
      version?: number,
      timestamp?: number,
    ): Promise<unknown> {
      const { path, partitionValues, size, stats, deletionVector } = file;
      if (!path || size == null || !partitionValues) invalid('Incomplete Delta file metadata');
      const signed = await url(path);
      hasFiles = true;
      const info = { id: hash(path), version, timestamp, expirationTimestamp: ticket.expiresAt };
      if (format === 'parquet') {
        if (deletionVector) invalid('Deletion vectors require a Delta response');
        return { [kind]: { ...info, url: signed, partitionValues, size, stats } };
      }
      const key = kind === 'file' ? 'add' : kind === 'cdf' ? 'cdc' : kind;
      const action = { ...file, path: signed };
      let deletionVectorFileId: string | undefined;
      if (deletionVector && deletionVector.storageType !== 'i') {
        const dvPath = vectorPath(deletionVector);
        action.deletionVector = { ...deletionVector, storageType: 'p', pathOrInlineDv: await url(dvPath) };
        deletionVectorFileId = hash(dvPath);
      }
      if (key === 'cdc') action.dataChange = false;
      return { file: { ...info, deletionVectorFileId, deltaSingleAction: { [key]: action } } };
    },
  };
}
