import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SharingClient } from 'opensharing-typescript/client';
import { fileBytes, fullFileSize, rangeBytes } from '../dist/transport.js';
import { orders, setup } from './fixture.mjs';

const url = 'https://objects.example/data';
const invalid = { status: 502, errorCode: 'INVALID_RESPONSE' };
const partial = (range, body = 'data') =>
  new Response(body, { status: 206, headers: { 'Content-Range': range } });

test('downloads check the size supplied by the file action and require a complete object', async () => {
  const profile = { endpoint: 'https://share.example', shareCredentialsVersion: 1, bearerToken: 'example' };
  let response = () => new Response('data');
  const client = new SharingClient(profile, { fetch: async () => response() });
  for (const file of [{ url }, { url, size: 4 }, { url, size: 4n }])
    assert.equal((await client.download(file)).length, 4);
  for (const size of [0, 3, 5, -1, 2.5, 9007199254740993n])
    await assert.rejects(client.download({ url, size }), invalid);
  response = () => partial('bytes 0-3/20');
  await assert.rejects(client.download({ url }), invalid);
  response = () => new Response(null, { status: 204 });
  await assert.rejects(client.download({ url }), invalid);
});

test('complete reads check the declared length of identity responses and the decoded size of compressed ones', async () => {
  const truncated = async () => new Response('abc', { headers: { 'Content-Length': '4' } });
  await assert.rejects(fileBytes(truncated, { url }), invalid);
  await assert.rejects(fileBytes(truncated, { url, size: 3 }), invalid);
  const decoded = async () =>
    new Response('abc', { headers: { 'Content-Length': '23', 'Content-Encoding': 'gzip' } });
  assert.equal((await fileBytes(decoded, { url, size: 3 })).length, 3);
  await assert.rejects(fileBytes(decoded, { url, size: 23 }), invalid);
  const head = new Response(null, { headers: { 'Content-Length': '9007199254740993' } });
  assert.equal(await fullFileSize(head), 9007199254740993n);
  await assert.rejects(
    fullFileSize(new Response(null, { status: 206, headers: { 'Content-Length': '4' } })),
    invalid,
  );
});

test('a partial response matches both the requested span and the size of the original object', async () => {
  for (const range of [
    { start: 3, end: 1 },
    { start: -1, end: 1 },
    { start: 0, end: 21 },
  ])
    await assert.rejects(fileBytes(assert.fail, { url, size: 20 }, range), invalid);
  const read = (content, body) =>
    fileBytes(async () => partial(content, body), { url, size: 20 }, { start: 4, end: 8 });
  for (const content of ['bytes 4-7/3', 'bytes 4-7/21', 'bytes 4-7/20x', 'bytes 0-3/20', 'bytes 4-7/*'])
    await assert.rejects(read(content), invalid);
  await assert.rejects(read('bytes 4-7/20', 'abc'), invalid);
  assert.equal((await read('Bytes 4-7/20')).length, 4);
  assert.equal((await rangeBytes(partial('bytes 4-7/*'), 4n, 4)).length, 4);
  await assert.rejects(rangeBytes(partial('bytes 4-7/7'), 4n, 4), invalid);
  const start = 9007199254740993n;
  const size = start + 4n;
  const response = () => partial(`bytes ${start}-${size - 1n}/${size}`);
  assert.equal((await rangeBytes(response(), start, 4, size)).length, 4);
  await assert.rejects(rangeBytes(response(), start, 4, size + 1n), invalid);
});

test('a server that ignores Range can return a full snapshot file of the expected size', async (t) => {
  const { client } = await setup(t);
  const { actions } = await client.queryTable(orders);
  const { file } = (await Array.fromAsync(actions)).find((action) => action.file);
  const whole = await client.download(file);
  const range = { start: 2, end: 9 };
  const ignoreRange = (url, init) => {
    assert.equal(init.headers.get('Range'), 'bytes=2-8');
    return fetch(url, { ...init, headers: {} });
  };
  for (const get of [fetch, ignoreRange])
    assert.deepEqual(await fileBytes(get, file, range), whole.slice(2, 9));
  for (const get of [fetch, ignoreRange])
    await assert.rejects(fileBytes(get, { ...file, size: file.size + 1 }, range), invalid);
});

test('a snapshot checks file metadata before passing a truncated response to Parquet', async (t) => {
  const { profile } = await setup(t);
  const client = new SharingClient(profile, {
    async fetch(url, init) {
      if (init.method === 'POST') return fetch(url, init);
      const whole = await fetch(url, { ...init, headers: {} });
      return new Response((await whole.arrayBuffer()).slice(0, -1));
    },
  });
  await assert.rejects(client.read(orders), (error) => error.cause?.errorCode === 'INVALID_RESPONSE');
});

test('a bad range cancels the response before consuming the body', async () => {
  let cancelled = false;
  const body = new ReadableStream({
    cancel() {
      cancelled = true;
    },
  });
  await assert.rejects(rangeBytes(partial('bytes 0-3/4', body), 1n, 3), invalid);
  assert.equal(cancelled, true);
});
