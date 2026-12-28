import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SharingClient } from 'opensharing-typescript/client';
import { added, orders, setup } from './fixture.mjs';

const collect = (client, args) => Array.fromAsync(client.changes(orders, args));
async function page(client, args) {
  const response = await client.queryChanges(orders, args);
  const actions = await Array.fromAsync(response.actions);
  const { nextPageToken } = actions.pop().endStreamAction;
  return { version: response.version, headers: actions.slice(0, 2), files: actions.slice(2), nextPageToken };
}

test('paged changes preserve the full feed through schema evolution and CDC updates', async (t) => {
  const { delta, client } = await setup(t);
  const first = await delta.append([added]);
  const evolved = await first.addColumns([{ name: 'note', type: 'string', nullable: true, metadata: {} }]);
  const next = await evolved.append([
    { ...added, id: 4n, note: 'one' },
    { ...added, id: 5n, region: 'US', note: 'two' },
  ]);
  const latest = await next.update({ where: 'id = 1', values: { units: 42 } });
  const all = await collect(client, { startingVersion: 0 });
  assert.equal(all.length, 7);
  assert.equal(all.find((row) => row.id === 5n).note, 'two');
  assert.deepEqual(
    all
      .slice(-2)
      .map((row) => row._change_type)
      .sort(),
    ['update_postimage', 'update_preimage'],
  );
  for (const maxFiles of [1, 2, 3, 6, 100]) {
    assert.deepEqual(await collect(client, { startingVersion: 0, maxFiles }), all);
  }
  const history = await latest.history();
  const timestamp = (v) =>
    new Date(Number(history.find((item) => Number(item.version) === v).timestamp)).toISOString();
  assert.deepEqual(
    await collect(client, { startingTimestamp: timestamp(1), endingTimestamp: timestamp(3), maxFiles: 1 }),
    all.filter((row) => row._commit_version >= 1n && row._commit_version <= 3n),
  );
});

test('a continuation keeps its original end and headers when new commits arrive', async (t) => {
  const { delta, client } = await setup(t);
  const first = await page(client, { startingVersion: 0, maxFiles: 1 });
  assert.equal(first.files.length, 1);
  assert.ok(first.nextPageToken);
  const appended = await delta.append([added]);
  await appended.addColumns([{ name: 'note', type: 'string', nullable: true, metadata: {} }]);
  const second = await page(client, { startingVersion: 0, pageToken: first.nextPageToken });
  assert.equal(second.version, first.version);
  assert.deepEqual(second.headers, first.headers);
  assert.equal(second.files.length, 1);
  assert.notEqual(second.files[0].add.id, first.files[0].add.id);
  assert.equal(second.nextPageToken, undefined);
  assert.equal((await collect(client, { startingVersion: 0, maxFiles: 1 })).length, 3);
});

test('change cursors bind to the grant, feed and query bounds and expire with the original request', async (t) => {
  let now = Date.now();
  const { client, provider } = await setup(t, { now: () => now });
  const start = { startingVersion: 0, maxFiles: 1 };
  const { nextPageToken: pageToken } = await page(client, start);
  for (const invalid of [
    { maxFiles: 0 },
    { maxFiles: -1 },
    { maxFiles: 1.1 },
    { maxFiles: 2147483648 },
    { pageToken: 'invalid' },
    { pageToken, endingVersion: 0 },
    { pageToken, includeHistoricalMetadata: true },
  ])
    await assert.rejects(client.queryChanges(orders, { ...start, ...invalid }), { status: 400 });
  await assert.rejects(client.queryTable(orders, { pageToken }), { status: 400 });
  provider.revoke('store', 'retailer');
  provider.grant('store', 'retailer');
  await assert.rejects(client.queryChanges(orders, { ...start, pageToken }), { status: 400 });
  const cursor = await page(client, start);
  now += 86_400_000;
  await assert.rejects(client.queryChanges(orders, { ...start, pageToken: cursor.nextPageToken }), {
    status: 400,
  });
});

test('breaking or cancelling a change feed releases the response and skips later pages', async (t) => {
  const { profile } = await setup(t);
  let requests = 0;
  const client = new SharingClient(profile, {
    fetch(url, init) {
      if (new URL(url).pathname.endsWith('/changes')) requests++;
      return fetch(url, init);
    },
  });
  const args = { startingVersion: 0, maxFiles: 1 };
  const it = client.changes(orders, args);
  assert.equal((await it.next()).done, false);
  await it.return();
  assert.equal(requests, 1);
  const abort = new AbortController();
  const feed = client.changes(orders, args, abort.signal);
  assert.equal((await feed.next()).done, false);
  const reason = new Error('stop');
  abort.abort(reason);
  await assert.rejects(feed.next(), (error) => error === reason);
  assert.equal(requests, 2);
});

test('a refreshed snapshot can continue with just its page token after a new commit', async (t) => {
  const { client, delta } = await setup(t);
  async function snapshot(query) {
    const response = await client.queryTable(orders, query);
    const actions = await Array.fromAsync(response.actions);
    return { version: response.version, files: actions.slice(2, -1), ...actions.at(-1).endStreamAction };
  }
  const original = await snapshot({ includeRefreshToken: true });
  await delta.append([added]);
  const latest = await snapshot({ includeRefreshToken: true });
  const first = await snapshot({ refreshToken: original.refreshToken, maxFiles: 1 });
  const second = await snapshot({ pageToken: first.nextPageToken });
  assert.equal(second.version, original.version);
  assert.equal(second.nextPageToken, undefined);
  const ids = (files) => files.map(({ file }) => file.id).sort();
  assert.deepEqual(ids([...first.files, ...second.files]), ids(original.files));
  await assert.rejects(
    client.queryTable(orders, { pageToken: first.nextPageToken, refreshToken: latest.refreshToken }),
    { status: 400 },
  );
});

test('external change pages preserve opaque tokens and reject drift, cycles and stream failures', async (t) => {
  const { profile } = await setup(t);
  const token = 'opaque+value/with?special=&%';
  for (const mode of ['ok', 'version', 'format', 'protocol', 'schema', 'cycle', 'error', 'truncated']) {
    let count = 0;
    const client = new SharingClient(profile, {
      async fetch(url, init) {
        const params = new URL(url).searchParams;
        assert.equal(params.get('startingVersion'), '0');
        assert.equal(params.get('includeHistoricalMetadata'), 'true');
        assert.equal(params.get('pageToken'), count ? token : null);
        assert.equal(init.method, undefined);
        assert.ok(++count <= 2);
        const change = count === 2 ? mode : '';
        const headers = {
          'Delta-Table-Version': change === 'version' ? '1' : '0',
          'Delta-Sharing-Capabilities':
            'includeendstreamaction=true;responseformat=' + (change === 'format' ? 'delta' : 'parquet'),
        };
        const actions = [
          { protocol: { minReaderVersion: change === 'protocol' ? 2 : 1 } },
          { metaData: { id: 'id', schemaString: change === 'schema' ? 'changed' : 'schema' } },
        ];
        if (change !== 'truncated')
          actions.push({
            endStreamAction:
              change === 'error'
                ? { errorMessage: 'read failed', httpStatusErrorCode: 503 }
                : { nextPageToken: !change || change === 'cycle' ? token : '' },
          });
        return new Response(actions.map((value) => JSON.stringify(value)).join('\n'), { headers });
      },
    });
    const rows = collect(client, { startingVersion: 0 });
    if (mode === 'ok') assert.deepEqual(await rows, []);
    else await assert.rejects(rows, { errorCode: mode === 'error' ? 'STREAM_ERROR' : 'INVALID_RESPONSE' });
    assert.equal(count, 2);
  }
});
