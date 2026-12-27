import type { IncomingMessage, ServerResponse } from 'node:http';
import { stringifyIcebergJson } from 'iceberg-typescript/metadata';
import type { Recipient } from './catalog.js';
import type { Files } from './files.js';
import { invalid, isRecord, SharingError, type Page } from './protocol.js';

export interface Context {
  req: IncomingMessage;
  res: ServerResponse;
  endpoint: string;
  path: string[];
  params: URLSearchParams;
  recipient: Recipient;
  files: Files;
}

export function json(res: ServerResponse, body: unknown, status = 200) {
  const data = stringifyIcebergJson(body);
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
  res.end(data);
}

export async function body(req: IncomingMessage): Promise<Record<string, unknown>> {
  let size = 0;
  const data: Buffer[] = [];
  for await (const chunk of req) {
    size += chunk.length;
    if (size > 1024 * 1024) throw new SharingError(413, 'REQUEST_TOO_LARGE', 'Use a body up to 1 MiB');
    data.push(chunk);
  }
  const text = Buffer.concat(data).toString().trim();
  if (!text) return {};
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    invalid('Malformed JSON body');
  }
  if (!isRecord(value)) invalid('Expected a JSON object');
  return value;
}

export function numberParam(params: URLSearchParams, name: string) {
  const text = params.get(name);
  if (text === null) return undefined;
  if (!/^\d+$/.test(text) || !Number.isSafeInteger(Number(text)))
    invalid('Expected a nonnegative integer for ' + name);
  return Number(text);
}

export function page<T>(ctx: Context, items: T[], iceberg = false): Page<T> {
  const { params, path, recipient, files } = ctx;
  const size = numberParam(params, iceberg ? 'pageSize' : 'maxResults') ?? 500;
  if (size > 2147483647 || (iceberg && size === 0)) invalid('Invalid page size');
  const token = params.get('pageToken');
  if (iceberg && token === null) return { items };
  const scope = JSON.stringify([recipient.keyId, ...path, params.get('parent')]);
  const cursor = token
    ? files.tokens.verify<{ scope: string; offset: number }>('page', token)
    : { scope, offset: 0 };
  if (cursor.scope !== scope) invalid('Page token belongs to another list');
  const end = cursor.offset + Math.min(size, 1000);
  return {
    items: items.slice(cursor.offset, end),
    ...(end < items.length && { nextPageToken: files.tokens.sign('page', { scope, offset: end }) }),
  };
}

export function respondError(res: ServerResponse, error: unknown, iceberg: boolean) {
  if (res.headersSent) {
    res.destroy();
    return;
  }
  const { message, status, errorCode } =
    error instanceof SharingError
      ? error
      : new SharingError(500, 'INTERNAL_ERROR', 'The provider could not complete this request');
  if (status === 401) res.setHeader('WWW-Authenticate', 'Bearer');
  if (iceberg) {
    const type =
      (
        {
          400: 'BadRequestException',
          401: 'NotAuthorizedException',
          403: 'ForbiddenException',
          404: message.startsWith('Namespace') ? 'NoSuchNamespaceException' : 'NoSuchTableException',
          409: 'CommitFailedException',
          405: 'UnsupportedOperationException',
        } as Record<number, string>
      )[status] ?? 'RESTException';
    json(res, { error: { message, type, code: status } }, status);
  } else json(res, { errorCode, message }, status);
}
