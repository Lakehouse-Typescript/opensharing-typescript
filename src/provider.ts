import { createServer, type RequestListener } from 'node:http';
import { once } from 'node:events';
import { Catalog, describe, names, type TableRegistration } from './catalog.js';
import { Files } from './files.js';
import { iceberg } from './iceberg.js';
import { delta } from './delta.js';
import { json, page, respondError, type Context } from './http.js';
import { endpointUrl, invalid, missing, objectName, type ShareDetails, type TableName } from './protocol.js';
import { Sources, type IcebergSource, type RemoteStorage } from './storage.js';

export interface ProviderOptions {
  database?: string;
  fileTtlMs?: number;
  /** Maximum lifetime for credentials vended to external object stores. */
  storageCredentialTtlMs?: number;
  allowedOrigins?: readonly string[];
  remote?: RemoteStorage;
  /** Resolve a canonical local table URI through a trusted catalog. Return undefined for LocalTable. */
  loadLocalIceberg?: (location: string) => Promise<IcebergSource | undefined>;
  now?: () => number;
  onError?: (error: unknown) => void;
}
export interface ListenOptions {
  host?: string;
  port?: number;
  /** Public HTTP(S) URL including the path where this listener is mounted. */
  endpoint?: string;
}
export interface SharingServer {
  endpoint: string;
  close(): Promise<void>;
}

async function discovery(ctx: Context) {
  const { req, res, recipient, path, files } = ctx;
  const catalog = files.catalog;
  const [root, share, schemas, schema, tables, name, action] = path;
  if (root !== 'shares') missing('Route');
  const get = req.method === 'GET';
  if (get && path.length === 1)
    return json(
      res,
      page(ctx, (window) => catalog.shares(recipient, window)),
    );
  if (!share) missing('Share');
  const grant = catalog.requireShare(share, recipient);
  const { grantId, ...granted } = grant;
  if (get && path.length === 2) return json(res, { share: granted });
  if (schemas === 'schemas' && schema && tables === 'tables' && name) {
    const table = catalog.table(granted.id, schema, name);
    if (get && path.length === 6) return json(res, describe(table));
    const legacyVersion = req.method === 'HEAD' && path.length === 6;
    const operation = legacyVersion ? 'version' : action;
    if (table.format !== 'delta' || !operation || (!legacyVersion && path.length !== 7)) missing('Route');
    return delta(ctx, { recipient, table, grantId }, operation);
  }
  if (get && schemas === 'all-tables' && path.length === 3)
    return json(
      res,
      page(ctx, (window) => catalog.tables(granted.id, window).map(describe), grantId),
    );
  if (schemas !== 'schemas') missing('Route');
  if (get && path.length === 3) {
    return json(
      res,
      page(ctx, (window) => catalog.schemas(grant, window), grantId),
    );
  }
  if (!schema || tables !== 'tables') missing('Route');
  const key = objectName(schema, 'schema');
  if (!catalog.hasSchema(granted.id, key)) missing('Schema');
  if (get && path.length === 5)
    return json(
      res,
      page(ctx, (window) => catalog.tables(granted.id, { ...window, schema: key }).map(describe), grantId),
    );
  missing('Route');
}

export class SharingProvider {
  readonly #catalog: Catalog;
  readonly #files: Files;
  readonly #origins: Set<string>;
  readonly #onError: ProviderOptions['onError'];
  constructor(options: ProviderOptions = {}) {
    this.#origins = new Set(options.allowedOrigins);
    this.#catalog = new Catalog(options.database ?? ':memory:', options.now ?? Date.now);
    this.#files = new Files(
      this.#catalog,
      new Sources(options.remote, options.loadLocalIceberg),
      options.fileTtlMs ?? 300_000,
      options.storageCredentialTtlMs ?? 960_000,
    );
    this.#onError = options.onError;
  }
  createShare(name: string, details?: ShareDetails) {
    return this.#catalog.createShare(name, details);
  }
  dropShare(name: string) {
    this.#catalog.dropShare(name);
  }
  listShares() {
    return this.#catalog.shares();
  }
  listTables(share: string) {
    return this.#catalog.tables(this.#catalog.shareId(share)).map(describe);
  }
  async addTable(input: TableRegistration) {
    const table = { ...input, ...names(input) };
    const shareId = this.#catalog.shareId(table.share);
    const { location, sourceId } = await this.#files.sources.register(table);
    return this.#catalog.add({ ...table, location }, shareId, sourceId);
  }
  removeTable(table: TableName) {
    this.#catalog.remove(table);
  }
  createRecipient(name: string, expiresAt?: Date) {
    return this.#catalog.issue(name, expiresAt, false);
  }
  rotateRecipient(name: string, expiresAt?: Date) {
    return this.#catalog.issue(name, expiresAt, true);
  }
  dropRecipient(name: string) {
    this.#catalog.dropRecipient(name);
  }
  listRecipients() {
    return this.#catalog.recipients();
  }
  grant(share: string, recipient: string) {
    this.#catalog.grant(share, recipient);
  }
  revoke(share: string, recipient: string) {
    return this.#catalog.revoke(share, recipient);
  }
  listGrants() {
    return this.#catalog.grants();
  }
  close() {
    this.#catalog.close();
  }

  handler(publicEndpoint: string): RequestListener {
    const endpoint = endpointUrl(publicEndpoint);
    const prefix = new URL(endpoint).pathname.replace(/\/$/, '') + '/';
    return async (req, res) => {
      let isIceberg = false;
      res.setHeader('Cache-Control', 'private, no-store');
      res.setHeader('Referrer-Policy', 'no-referrer');
      res.setHeader('Vary', 'Origin');
      try {
        const url = new URL(req.url ?? '/', 'http://localhost');
        if (!url.pathname.startsWith(prefix)) missing('Route');
        const raw = url.pathname.slice(prefix.length).split('/');
        isIceberg = raw[0] === 'iceberg';
        const origin = req.headers.origin;
        if (origin && this.#origins.has(origin)) {
          res.setHeader('Access-Control-Allow-Origin', origin);
          res.setHeader(
            'Access-Control-Expose-Headers',
            'Delta-Table-Version, Delta-Sharing-Capabilities, fileidhash, Content-Range, Accept-Ranges',
          );
          if (req.method === 'OPTIONS') {
            res.setHeader('Access-Control-Allow-Methods', 'GET, HEAD, POST, OPTIONS');
            res.setHeader(
              'Access-Control-Allow-Headers',
              'Authorization, Content-Type, Range, Delta-Sharing-Capabilities, fileidhash, X-Iceberg-Access-Delegation, X-Client-Version, X-Client-Git-Commit-Short, X-Iceberg-Client-Version',
            );
            res.writeHead(204).end();
            return;
          }
        }
        let path: string[];
        try {
          path = raw.map(decodeURIComponent);
        } catch {
          invalid('Invalid path encoding');
        }
        const params = url.searchParams;
        if (path[0] === 'files' && path.length <= 2) {
          await this.#files.send(req, res, path[1], params);
          return;
        }
        const recipient = this.#catalog.authenticate(req.headers.authorization);
        const ctx = { req, res, path, params, endpoint, files: this.#files, recipient };
        if (isIceberg) await iceberg(ctx);
        else await discovery(ctx);
      } catch (error) {
        respondError(res, error, isIceberg);
        this.#onError?.(error);
      }
    };
  }
  async listen({
    host = '127.0.0.1',
    port = 0,
    endpoint: publicUrl,
  }: ListenOptions = {}): Promise<SharingServer> {
    const server = createServer();
    const base = publicUrl === undefined ? undefined : endpointUrl(publicUrl);
    server.listen(port, host);
    await once(server, 'listening');
    const address = server.address();
    if (!address || typeof address === 'string') throw new Error('Expected a TCP listener');
    const hostname = host.includes(':') ? '[' + host + ']' : host;
    const endpoint = base ?? `http://${hostname}:${address.port}/open-sharing`;
    server.on('request', this.handler(endpoint));
    return {
      endpoint,
      close: () =>
        new Promise<void>((resolve, reject) => server.close((err) => (err ? reject(err) : resolve()))),
    };
  }
}

export type RecipientInfo = ReturnType<SharingProvider['listRecipients']>[number];
export type ShareGrant = ReturnType<SharingProvider['listGrants']>[number];
