import {
  RestCatalog,
  type RestCatalogOptions,
  type RestFileIOContext,
  type RestTableResponse,
  type StorageCredential,
} from 'iceberg-typescript/rest';
import type { FileIO } from 'iceberg-typescript/table';
import { invalid, objectName, parseProfile, type Profile } from './protocol.js';
import { activeProfile, check, malformed } from './transport.js';

export type SharedIcebergCatalog = Pick<
  RestCatalog,
  | 'listNamespaces'
  | 'loadNamespace'
  | 'listTables'
  | 'iterateTables'
  | 'loadTableMetadata'
  | 'loadTableCredentials'
  | 'scan'
  | 'scanAppends'
  | 'scanChanges'
  | 'scanMetadata'
  | 'countRows'
  | 'planTableScan'
  | 'scanRowBatches'
  | 'scanColumns'
  | 'reportMetrics'
  | 'flushMetrics'
>;

export interface IcebergOptions extends Pick<
  RestCatalogOptions,
  'fetch' | 'fileIO' | 'timeoutMs' | 's3' | 'gcs' | 'azure'
> {
  /** Use the Iceberg SDK's object store adapters with cloud credentials. */
  storage?: 'provider' | 'cloud';
}

function providerIO(endpoint: string, fetcher: typeof fetch) {
  return function (table: RestTableResponse, context: RestFileIOContext): FileIO {
    let credentials = table.storageCredentials;
    let pending: Promise<StorageCredential[]> | undefined;
    async function refresh() {
      pending ??= context.loadCredentials().finally(() => {
        pending = undefined;
      });
      credentials = await pending;
    }
    function config() {
      const values = credentials.find((item) => item.prefix === table.metadata.location)?.config;
      if (!values?.['opensharing.token'] || values['opensharing.endpoint'] !== endpoint + '/files')
        malformed('Expected provider storage credentials. For a cloud table, select cloud storage.');
      return values;
    }
    async function request(location: string, signal?: AbortSignal, range?: string, head = false) {
      const url = new URL(endpoint + '/files');
      url.searchParams.set('location', location);
      if (!credentials.length || Number(config()['opensharing.expires-at-ms']) <= Date.now()) await refresh();
      for (let attempt = 0; ; attempt++) {
        const token = config()['opensharing.token'];
        const response = await fetcher(url, {
          method: head ? 'HEAD' : 'GET',
          credentials: 'omit',
          redirect: 'error',
          referrerPolicy: 'no-referrer',
          headers: { Authorization: 'Bearer ' + token, ...(range && { Range: range }) },
          signal: signal ?? null,
        });
        if (response.status !== 401 || attempt > 0) return check(response);
        await response.body?.cancel();
        await refresh();
      }
    }
    return {
      async read(location, signal) {
        return new Uint8Array(await (await request(location, signal)).arrayBuffer());
      },
      async size(location, signal) {
        const length = (await request(location, signal, undefined, true)).headers.get('content-length');
        if (!length || !/^\d+$/.test(length)) malformed('Missing file size');
        return BigInt(length);
      },
      async readRange(location, offset, length, expectedSize, signal) {
        if (length === 0) return new Uint8Array();
        const span = offset + '-' + (offset + BigInt(length) - 1n);
        const response = await request(location, signal, 'bytes=' + span);
        const content = response.headers.get('content-range');
        if (
          response.status !== 206 ||
          !content?.startsWith('bytes ' + span + '/') ||
          (expectedSize !== undefined && content !== 'bytes ' + span + '/' + expectedSize)
        )
          malformed('Unexpected Iceberg file range');
        const bytes = new Uint8Array(await response.arrayBuffer());
        if (bytes.length !== length) malformed('Incomplete Iceberg file range');
        return bytes;
      },
    };
  };
}

export async function connectIceberg(
  input: Profile | string,
  share: string,
  options: IcebergOptions = {},
): Promise<SharedIcebergCatalog> {
  const profile = parseProfile(input);
  activeProfile(profile);
  if (!profile.icebergEndpoint) invalid('This profile needs an icebergEndpoint to read Iceberg tables');
  const { storage = 'provider', fileIO, ...settings } = options;
  const fetcher = settings.fetch ?? globalThis.fetch.bind(globalThis);
  const io = fileIO ?? (storage === 'provider' ? providerIO(profile.endpoint, fetcher) : undefined);
  return RestCatalog.connect(profile.icebergEndpoint, {
    ...settings,
    warehouse: objectName(share, 'share'),
    accessDelegation: 'vended-credentials',
    token: () => {
      activeProfile(profile);
      return profile.bearerToken;
    },
    fetch: (url, init) =>
      fetcher(url, { ...init, credentials: 'omit', redirect: 'error', referrerPolicy: 'no-referrer' }),
    ...(io && { fileIO: io }),
  });
}
