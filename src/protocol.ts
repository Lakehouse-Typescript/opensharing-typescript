export class SharingError extends Error {
  override readonly name = 'SharingError';
  constructor(
    readonly status: number,
    readonly errorCode: string,
    message: string,
  ) {
    super(message);
  }
}

export function invalid(message: string): never {
  throw new SharingError(400, 'INVALID_PARAMETER_VALUE', message);
}

export function missing(kind: string): never {
  throw new SharingError(404, 'RESOURCE_DOES_NOT_EXIST', kind + ' not found');
}

export function unauthorized(): never {
  throw new SharingError(401, 'UNAUTHENTICATED', 'Supply a valid, active recipient credential');
}

export function objectName(value: string, kind: 'share' | 'schema' | 'table' | 'recipient'): string {
  if (
    typeof value !== 'string' ||
    !value ||
    [...value].length > 255 ||
    /[\x00-\x20/\x7f]/u.test(value) ||
    value === '.' ||
    value === '..' ||
    ((kind === 'schema' || kind === 'table') && value.includes('.'))
  ) {
    invalid('Invalid ' + kind + ' name');
  }
  return value.toLowerCase();
}

export function endpointUrl(value: string): string {
  if (typeof value !== 'string' || !URL.canParse(value)) invalid('Expected an HTTP(S) endpoint');
  const url = new URL(value);
  if (!['https:', 'http:'].includes(url.protocol) || url.username || url.password || url.search || url.hash)
    invalid('Expected an HTTP(S) endpoint without credentials, query, or fragment');
  return url.href.replace(/\/+$/, '');
}

export interface Profile {
  shareCredentialsVersion: 1;
  endpoint: string;
  icebergEndpoint?: string;
  bearerToken: string;
  expirationTime?: string;
}

export interface RecipientToken {
  name: string;
  bearerToken: string;
  expirationTime?: string;
}

export function createProfile(endpoint: string, token: RecipientToken): Profile {
  const base = endpointUrl(endpoint);
  return parseProfile({
    shareCredentialsVersion: 1,
    endpoint: base,
    icebergEndpoint: base + '/iceberg',
    bearerToken: token.bearerToken,
    expirationTime: token.expirationTime,
  });
}

export function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function parseProfile(input: unknown): Profile {
  if (typeof input === 'string') {
    try {
      input = JSON.parse(input);
    } catch {
      invalid('Expected a JSON profile');
    }
  }
  if (!isRecord(input) || input.shareCredentialsVersion !== 1)
    invalid('Unsupported profile version. Use a version 1 profile or upgrade the client.');
  if (typeof input.endpoint !== 'string') invalid('Missing profile endpoint');
  const endpoint = endpointUrl(input.endpoint);
  const { bearerToken, icebergEndpoint, expirationTime } = input;
  if (typeof bearerToken !== 'string' || !/^[\x21-\x7e]+$/.test(bearerToken)) invalid('Invalid bearer token');
  if (
    icebergEndpoint !== undefined &&
    (typeof icebergEndpoint !== 'string' || endpointUrl(icebergEndpoint) !== endpoint + '/iceberg')
  )
    invalid('Expected icebergEndpoint at endpoint/iceberg');
  if (
    expirationTime !== undefined &&
    (typeof expirationTime !== 'string' || !Number.isFinite(Date.parse(expirationTime)))
  )
    invalid('Invalid expirationTime');
  return {
    shareCredentialsVersion: 1,
    endpoint,
    bearerToken,
    ...(icebergEndpoint && { icebergEndpoint: endpoint + '/iceberg' }),
    ...(expirationTime && { expirationTime }),
  };
}

export interface ShareDetails {
  displayName?: string;
  comment?: string;
  properties?: Record<string, string>;
}

export interface Share extends ShareDetails {
  name: string;
  id?: string;
}
export interface Schema {
  share: string;
  name: string;
}
export interface TableName {
  share: string;
  schema: string;
  name: string;
}
export type TableFormat = 'delta' | 'iceberg';
export interface SharedTable extends TableName {
  id?: string;
  shareId?: string;
  format?: TableFormat[];
  accessModes?: ('dir' | 'url')[];
  location?: string;
  auxiliaryLocations?: string[];
}
export interface Page<T> {
  items: T[];
  nextPageToken?: string;
}
export interface ListOptions {
  maxResults?: number;
  pageToken?: string;
}
export interface Snapshot {
  version?: number;
  timestamp?: string;
}
interface FilePage {
  /** Maximum number of data files per response. */
  maxFiles?: number;
  /** Continue the same query with the cursor from the previous end marker. */
  pageToken?: string;
}
export interface Query extends Snapshot, FilePage {
  startingVersion?: number;
  endingVersion?: number;
  includeHistoricalProtocol?: boolean;
  predicateHints?: string[];
  jsonPredicateHints?: string;
  limitHint?: number;
  includeRefreshToken?: boolean;
  refreshToken?: string;
}
export interface Changes extends FilePage {
  startingVersion?: number;
  startingTimestamp?: string;
  endingVersion?: number;
  endingTimestamp?: string;
  includeHistoricalMetadata?: boolean;
  includeHistoricalProtocol?: boolean;
}

export type ResponseFormat = 'parquet' | 'delta';
export interface QueryOptions {
  responseFormat?: ResponseFormat;
  readerFeatures?: readonly string[];
  includeEndStreamAction?: boolean;
  fileIdHash?: ResponseFormat;
  signal?: AbortSignal;
}
export interface FileInfo {
  id: string;
  version?: number;
  timestamp?: number;
  expirationTimestamp?: number;
}
export interface SharedFile extends FileInfo {
  url: string;
  size: number;
  partitionValues: Record<string, string | null>;
  stats?: string;
}
export interface DeltaFile extends FileInfo {
  deltaSingleAction: Partial<Record<'add' | 'remove' | 'cdc', Record<string, unknown> & { path: string }>>;
  deletionVectorFileId?: string;
}
export interface EndStreamAction {
  errorMessage?: string;
  httpStatusErrorCode?: number;
  refreshToken?: string;
  minUrlExpirationTimestamp?: number;
  nextPageToken?: string;
}
export type Action =
  | { protocol: Record<string, unknown> }
  | { metaData: Record<string, unknown> }
  | { file: SharedFile | DeltaFile }
  | { add: SharedFile }
  | { remove: SharedFile }
  | { cdf: SharedFile }
  | { endStreamAction: EndStreamAction };
export interface QueryResult {
  version: number;
  format: ResponseFormat;
  actions: AsyncIterable<Action>;
}
