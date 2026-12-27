import { parseIcebergJson } from 'iceberg-typescript';
import {
  isRecord,
  SharingError,
  type Action,
  type Profile,
  type QueryOptions,
  type QueryResult,
} from './protocol.js';

export function malformed(message: string): never {
  throw new SharingError(502, 'INVALID_RESPONSE', message);
}

export function activeProfile(profile: Profile) {
  if (profile.expirationTime && Date.parse(profile.expirationTime) <= Date.now())
    throw new SharingError(401, 'PROFILE_EXPIRED', 'Refresh the expired sharing profile');
}

export async function check(response: Response) {
  if (response.ok) return response;
  const payload: unknown = await response.json().catch(() => undefined);
  const error = isRecord(payload) && isRecord(payload.error) ? payload.error : payload;
  const code = isRecord(error) ? (error.errorCode ?? error.type) : undefined;
  throw new SharingError(
    response.status,
    typeof code === 'string' ? code : 'HTTP_ERROR',
    isRecord(error) && typeof error.message === 'string'
      ? error.message
      : 'Sharing request failed (' + response.status + ')',
  );
}

export async function fileBytes(
  fetcher: typeof fetch,
  url: string,
  range?: { start: number; end: number },
  signal?: AbortSignal,
) {
  if (!/^https?:\/\//i.test(url)) malformed('Invalid shared file URL');
  if (range && range.end === range.start) return new Uint8Array();
  const headers = new Headers();
  if (range) headers.set('Range', `bytes=${range.start}-${range.end - 1}`);
  const response = await check(
    await fetcher(url, {
      headers,
      credentials: 'omit',
      redirect: 'error',
      referrerPolicy: 'no-referrer',
      signal: signal ?? null,
    }),
  );
  const bytes = new Uint8Array(await response.arrayBuffer());
  if (!range) return bytes;
  if (response.status === 200 && bytes.length >= range.end) return bytes.subarray(range.start, range.end);
  if (
    response.status !== 206 ||
    bytes.length !== range.end - range.start ||
    !response.headers.get('content-range')?.startsWith(`bytes ${range.start}-${range.end - 1}/`)
  )
    malformed('Unexpected shared file byte range');
  return bytes;
}

export function tableVersion(response: Response): number {
  const value = response.headers.get('delta-table-version');
  if (!value || !/^\d+$/.test(value) || !Number.isSafeInteger(Number(value)))
    malformed('Invalid Delta-Table-Version header');
  return Number(value);
}

async function* lines(response: Response) {
  const reader = response.body?.getReader();
  if (!reader) malformed('Missing response body');
  const decoder = new TextDecoder('utf-8', { fatal: true });
  const fragments: string[] = [];
  try {
    for (;;) {
      const { value, done } = await reader.read();
      let chunk: string;
      try {
        chunk = decoder.decode(value, { stream: !done });
      } catch {
        malformed('Invalid UTF-8 in response stream');
      }
      // Scan each chunk once, even when a long metadata line spans many reads.
      let start = 0;
      for (let i = chunk.indexOf('\n'); i >= 0; i = chunk.indexOf('\n', start)) {
        const tail = chunk.slice(start, i);
        const line = (fragments.length ? fragments.join('') + tail : tail).trim();
        fragments.length = 0;
        start = i + 1;
        if (line) yield line;
      }
      if (start < chunk.length) fragments.push(chunk.slice(start));
      if (done) break;
    }
    const last = fragments.join('').trim();
    if (last) yield last;
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

async function* actions(response: Response, expectEnd: boolean): AsyncGenerator<Action> {
  let index = 0,
    ended = false;
  for await (const line of lines(response)) {
    let action: unknown;
    try {
      action = parseIcebergJson(line);
    } catch {
      malformed('Invalid NDJSON line');
    }
    if (!isRecord(action) || Object.keys(action).length !== 1 || ended)
      malformed('Invalid response action sequence');
    const [kind] = Object.keys(action);
    if (!kind || !isRecord(action[kind])) malformed('Expected an action object');
    if (kind === 'endStreamAction') {
      const end = action[kind];
      if (end.errorMessage !== undefined)
        throw new SharingError(
          typeof end.httpStatusErrorCode === 'number' ? end.httpStatusErrorCode : 500,
          'STREAM_ERROR',
          String(end.errorMessage),
        );
      ended = true;
    }
    if ((index === 0 && kind !== 'protocol') || (index === 1 && kind !== 'metaData'))
      malformed('Expected protocol followed by metaData');
    index++;
    if (['protocol', 'metaData', 'file', 'add', 'remove', 'cdf', 'endStreamAction'].includes(kind))
      yield action as unknown as Action;
  }
  if (index < 2 || (expectEnd && !ended)) malformed('Incomplete Delta response stream');
}

export function result(response: Response, options: QueryOptions): QueryResult {
  const fields = new Map(
    (response.headers.get('delta-sharing-capabilities') ?? '')
      .toLowerCase()
      .split(';')
      .map((part) => {
        const [key, value] = part.split('=');
        return [key?.trim(), value?.trim()] as const;
      }),
  );
  const format = fields.get('responseformat') ?? 'parquet';
  if (format !== 'parquet' && format !== 'delta') malformed('Unsupported response format');
  if (format === 'delta' && options.responseFormat !== 'delta')
    malformed('The provider returned an unrequested Delta response');
  if (options.fileIdHash && response.headers.get('fileidhash')?.toLowerCase() !== options.fileIdHash)
    malformed('Missing or incorrect fileidhash response');
  return {
    version: tableVersion(response),
    format,
    actions: actions(response, fields.get('includeendstreamaction') === 'true'),
  };
}
