import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { constants } from 'node:fs';
import { open, realpath } from 'node:fs/promises';
import { resolve, sep } from 'node:path';
import { pipeline } from 'node:stream/promises';
import type { IncomingMessage, ServerResponse } from 'node:http';
import type { StorageCredential } from 'iceberg-typescript/rest';
import { invalid, missing, SharingError, unauthorized } from './protocol.js';
import type { Access, Catalog } from './catalog.js';
import { diskPath, isLocal, requestFor, type Sources } from './storage.js';

interface Ticket {
  keyId: string;
  grantId: string;
  tableId: string;
  expiresAt: number;
  key?: string;
}

export class Tokens {
  readonly #key = randomBytes(32);
  sign(kind: string, value: unknown) {
    const data = Buffer.from(JSON.stringify(value)).toString('base64url');
    return data + '.' + this.#mac(kind, data).toString('base64url');
  }
  #mac(kind: string, data: string) {
    return createHmac('sha256', this.#key)
      .update(kind + '.' + data)
      .digest();
  }
  verify<T>(kind: string, token: string): T {
    const [data, signature, extra] = token.split('.');
    if (!data || !signature || extra !== undefined || !/^[\w-]{43}$/.test(signature))
      invalid('Invalid ' + kind + ' token');
    const expected = this.#mac(kind, data);
    if (!timingSafeEqual(expected, Buffer.from(signature, 'base64url')))
      invalid('Invalid ' + kind + ' token');
    return JSON.parse(Buffer.from(data, 'base64url').toString());
  }
}

function localKey(raw: string): string {
  let key: string;
  try {
    key = decodeURIComponent(raw);
  } catch {
    invalid('Invalid file path encoding');
  }
  if (
    /^[a-z][a-z0-9+.-]*:/i.test(key) ||
    key.includes('\\') ||
    key.includes('\0') ||
    key.split('/').some((part) => !part || part === '.' || part === '..') ||
    key.startsWith('_delta_log/')
  )
    invalid('Expected a table-relative data file');
  return key;
}

export class Files {
  readonly tokens = new Tokens();
  constructor(
    readonly catalog: Catalog,
    readonly sources: Sources,
    readonly ttl: number,
    readonly credentialTtl: number,
  ) {
    if (!Number.isSafeInteger(credentialTtl) || credentialTtl < 1)
      invalid('storageCredentialTtlMs must be a positive integer');
    if (!Number.isSafeInteger(ttl) || ttl < 1) invalid('fileTtlMs must be a positive integer');
  }
  ticket({ table, recipient, grantId }: Access, ttl = this.ttl): Ticket {
    const { keyId, expires } = recipient;
    return {
      keyId,
      grantId,
      tableId: table.id,
      expiresAt: Math.min(this.catalog.now() + ttl, expires ?? Infinity),
    };
  }
  async deltaUrl(endpoint: string, access: Access, ticket: Ticket, raw: string) {
    const key = localKey(raw);
    if (isLocal(access.table.location)) {
      // Delta Kernel recognizes an HTTP object URL by its signed permissions query.
      const [payload, signature] = this.tokens.sign('file', { ...ticket, key }).split('.');
      return endpoint + '/files/' + payload + '?sp=r&sig=' + signature;
    }
    const adapter = this.sources.remote.delta;
    if (!adapter) invalid('Configure remote Delta storage');
    const url = await adapter.sign({ ...requestFor(access, ticket.expiresAt), key });
    this.catalog.active(ticket.keyId, ticket.grantId, ticket.tableId);
    if (!/^https?:\/\//i.test(url)) invalid('Expected a signed HTTP(S) URL');
    return url;
  }
  async icebergCredentials(endpoint: string, access: Access): Promise<StorageCredential[]> {
    const { location } = access.table;
    const ticket = this.ticket(access, isLocal(location) ? this.ttl : this.credentialTtl);
    if (isLocal(location)) {
      return [
        {
          prefix: location,
          config: {
            'opensharing.endpoint': endpoint + '/files',
            'opensharing.token': this.tokens.sign('directory', ticket),
            'opensharing.expires-at-ms': String(ticket.expiresAt),
          },
        },
      ];
    }
    const adapter = this.sources.remote.iceberg;
    if (!adapter) invalid('Configure remote Iceberg storage');
    const credentials = await adapter.credentials(requestFor(access, ticket.expiresAt));
    this.catalog.active(ticket.keyId, ticket.grantId, ticket.tableId);
    if (!credentials.length || credentials.some((c) => c.prefix.replace(/\/+$/, '') !== location))
      invalid('Issue credentials scoped to the registered table root');
    return credentials;
  }
  async send(
    req: IncomingMessage,
    res: ServerResponse,
    fileToken: string | undefined,
    params: URLSearchParams,
  ) {
    if (req.method !== 'GET' && req.method !== 'HEAD') missing('Route');
    if (fileToken && params.get('sp') !== 'r') unauthorized();
    const token = fileToken
      ? fileToken + '.' + params.get('sig')
      : req.headers.authorization?.match(/^Bearer (\S+)$/i)?.[1];
    if (!token) unauthorized();
    let ticket: Ticket;
    try {
      ticket = this.tokens.verify<Ticket>(fileToken ? 'file' : 'directory', token);
    } catch {
      unauthorized();
    }
    const { keyId, grantId, tableId, expiresAt } = ticket;
    if (expiresAt <= this.catalog.now()) unauthorized();
    const table = this.catalog.active(keyId, grantId, tableId);
    if (!isLocal(table.location)) unauthorized();
    const root = diskPath(table.location);
    const location = params.get('location');
    let path: string;
    if (table.format === 'delta' && ticket.key) path = resolve(root, ticket.key);
    else if (table.format === 'iceberg' && !ticket.key && location?.startsWith(table.location + '/')) {
      try {
        path = resolve(diskPath(location));
      } catch {
        missing('File');
      }
    } else missing('File');
    if (!path.startsWith(root + sep)) missing('File');
    const canonical = await realpath(path).catch(() => missing('File'));
    if (canonical !== path) missing('File');
    const handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK).catch(
      () => missing('File'),
    );
    try {
      const stat = await handle.stat();
      if (!stat.isFile()) missing('File');
      const { size } = stat;
      const range = req.headers.range;
      let start = 0,
        end = size - 1;
      if (range !== undefined) {
        const match = /^bytes=(\d*)-(\d*)$/.exec(range);
        if (match?.[1]) {
          start = Number(match[1]);
          if (match[2]) end = Math.min(end, Number(match[2]));
        } else if (match?.[2]) start = Math.max(0, size - Number(match[2]));
        else start = size;
        if (!Number.isSafeInteger(start) || start > end || start >= size) {
          res.setHeader('Content-Range', 'bytes */' + size);
          throw new SharingError(416, 'INVALID_RANGE', 'Unsatisfiable byte range');
        }
        res.statusCode = 206;
        res.setHeader('Content-Range', `bytes ${start}-${end}/${size}`);
      }
      res.setHeader('Accept-Ranges', 'bytes');
      res.setHeader('Content-Type', 'application/octet-stream');
      res.setHeader('Content-Length', end - start + 1);
      if (req.method === 'HEAD' || !size) {
        res.end();
        return;
      }
      await pipeline(handle.createReadStream({ start, end, autoClose: false }), res);
    } finally {
      await handle.close();
    }
  }
}
