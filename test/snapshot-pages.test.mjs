import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SharingClient } from 'opensharing-typescript/client';
import { setup, orders, initial, added } from './fixture.mjs';

async function page(client, query, options) {
  const result = await client.queryTable(orders, query, options);
  const actions = await Array.fromAsync(result.actions);
  const files = actions.filter((row) => row.file).map((row) => row.file);
  const end = actions.at(-1).endStreamAction;
  assert.ok(end);
  return { version: result.version, metadata: actions[1].metaData, files, end };
}

function trace(profile) {
  const queries = [];
  const client = new SharingClient(profile, {
    fetch(url, init) {
      if (init.method === 'POST') queries.push(JSON.parse(init.body));
      return fetch(url, init);
    },
  });
  return { queries, client };
}

test('one snapshot spans multiple requests, even after a checkpoint and an append', async (t) => {
  const { client, delta, provider, deltaPath } = await setup(t);
  provider.removeTable(orders);
  await provider.addTable({ ...orders, format: 'delta', location: deltaPath });
  const first = await page(client, { maxFiles: 1, includeRefreshToken: true });
  assert.equal(first.metadata.numFiles, 2);
  assert.equal(first.files.length, 1);
  assert.ok(first.end.nextPageToken);
  assert.ok(first.end.refreshToken);
  await delta.checkpoint();
  await delta.append([added]);
  const second = await page(client, { pageToken: first.end.nextPageToken });
  assert.equal(second.version, first.version);
  assert.equal(second.metadata.numFiles, 2);
  assert.equal(second.files.length, 1);
  assert.equal(second.end.nextPageToken, undefined);
  assert.notEqual(first.files[0].id, second.files[0].id);
  const refreshed = await page(client, { refreshToken: first.end.refreshToken, maxFiles: 2 });
  assert.deepEqual(
    refreshed.files.map((file) => file.id),
    [first.files[0].id, second.files[0].id],
  );
  assert.equal(await client.getTableVersion(orders), 1);
  await assert.rejects(client.queryTable(orders, { version: 0 }), { status: 403 });
});

test('scans request pages lazily and keep the original snapshot through concurrent writes', async (t) => {
  const { profile, delta } = await setup(t);
  const { queries, client } = trace(profile);
  const rows = client.scan(orders, { maxFiles: 1 });
  assert.equal(queries.length, 0);
  const first = await rows.next();
  assert.equal(queries.length, 1);
  await delta.checkpoint();
  await delta.append([added]);
  const all = [first.value, ...(await Array.fromAsync(rows))];
  assert.deepEqual(
    all.sort((a, b) => Number(a.id - b.id)),
    initial,
  );
  assert.equal(queries.length, 2);
  assert.ok(queries[1].pageToken);
  assert.equal((await client.read(orders, { maxFiles: 1 })).length, 3);
  assert.equal((await client.read(orders, { version: 0, maxFiles: 1 })).length, 2);
});

test('filters and projections apply to each page while the row limit applies once', async (t) => {
  const { profile, delta, client: reference } = await setup(t);
  await delta.append([added]);
  // The physical file names are random. Select the row on the last page.
  const ordered = await reference.read(orders, { maxFiles: 1 });
  const last = ordered.at(-1);
  const { client, queries } = trace(profile);
  const rows = await client.read(orders, {
    maxFiles: 1,
    columns: ['id'],
    where: 'units = ' + last.units,
    limit: 1,
  });
  assert.deepEqual(rows, [{ id: last.id }]);
  assert.equal(queries.length, 3);
  assert.ok(queries.every((query) => query.limitHint === undefined));
  queries.length = 0;
  assert.equal((await client.read(orders, { maxFiles: 1, limit: 2 })).length, 2);
  assert.equal(queries.length, 2);
  assert.ok(queries.every((query) => query.limitHint === 2));
  queries.length = 0;
  for await (const row of client.scan(orders, { maxFiles: 1 })) {
    assert.deepEqual(row, ordered[0]);
    break;
  }
  assert.equal(queries.length, 1);
  assert.deepEqual(await client.read(orders, { maxFiles: 1, limit: 0 }), []);
  queries.length = 0;
  assert.equal((await client.read(orders, { limit: 2 ** 31 })).length, 3);
  assert.equal(queries[0].limitHint, undefined);
});

test('a provider can reorder JSON keys and refresh descriptive metadata between pages', async (t) => {
  const { profile } = await setup(t);
  const reverse = (object) => Object.fromEntries(Object.entries(object).reverse());
  const reader = new SharingClient(profile, {
    async fetch(url, init) {
      const response = await fetch(url, init);
      if (init.method !== 'POST' || !JSON.parse(init.body).pageToken) return response;
      const actions = (await response.text())
        .trim()
        .split('\n')
        .map((line) => JSON.parse(line));
      const protocol = actions[0].protocol;
      protocol.deltaProtocol = reverse(protocol.deltaProtocol);
      const metadata = actions[1].metaData;
      const raw = metadata.deltaMetadata;
      raw.schemaString = JSON.stringify(reverse(JSON.parse(raw.schemaString)), null, 2);
      metadata.deltaMetadata = reverse({ ...raw, description: 'New display text' });
      delete metadata.numFiles;
      return new Response(actions.map((action) => JSON.stringify(action)).join('\n'), {
        headers: response.headers,
      });
    },
  });
  const rows = await reader.read(orders, { maxFiles: 1 });
  assert.deepEqual(
    rows.sort((a, b) => Number(a.id - b.id)),
    initial,
  );
});

test('paging preserves partition hints, table versions and the total limit hint', async (t) => {
  const { client, delta } = await setup(t);
  await delta.append([added, { ...added, id: 4n, region: 'US' }]);
  const jsonPredicateHints = JSON.stringify({
    op: 'equal',
    children: [
      { op: 'column', name: 'region', valueType: 'string' },
      { op: 'literal', value: 'US', valueType: 'string' },
    ],
  });
  const query = { maxFiles: 1, version: 1, jsonPredicateHints };
  const first = await page(client, query);
  const second = await page(client, { ...query, pageToken: first.end.nextPageToken });
  assert.deepEqual(
    [...first.files, ...second.files].map((file) => file.partitionValues.region),
    ['US', 'US'],
  );
  assert.equal(second.end.nextPageToken, undefined);
  assert.equal((await page(client, { ...query, limitHint: 1 })).end.nextPageToken, undefined);
  await assert.rejects(client.queryTable(orders, { version: 1, pageToken: first.end.nextPageToken }), {
    status: 400,
  });
});

test('continuations require the original grant, table, query and active lifetime', async (t) => {
  let now = Date.now();
  const { client, provider, deltaPath } = await setup(t, { now: () => now });
  const cursor = async () => (await page(client, { maxFiles: 1 })).end.nextPageToken;
  const pageToken = await cursor();
  for (const query of [
    { maxFiles: 0 },
    { maxFiles: 1.1 },
    { maxFiles: 2 ** 31 },
    { maxFiles: '1' },
    { pageToken: 'invalid' },
    { pageToken: 42 },
    { pageToken, limitHint: 2 },
    { pageToken, version: 0 },
    { maxFiles: 1, startingVersion: 0 },
  ])
    await assert.rejects(client.queryTable(orders, query), { status: 400 });
  await assert.rejects(client.read(orders, { maxFiles: -1 }), { status: 400 });
  const other = { ...orders, name: 'copy' };
  await provider.addTable({ ...other, format: 'delta', location: deltaPath });
  await assert.rejects(client.queryTable(other, { pageToken }), { status: 400 });
  provider.revoke('store', 'retailer');
  provider.grant('store', 'retailer');
  await assert.rejects(client.queryTable(orders, { pageToken }), { status: 400 });
  const expiring = await cursor();
  now += 86_400_000;
  await assert.rejects(client.queryTable(orders, { pageToken: expiring }), { status: 400 });
});

test('automatic continuation validates snapshot identity and stops on invalid or repeated tokens', async (t) => {
  const { profile, client } = await setup(t);
  const first = await client.queryTable(orders, { maxFiles: 1 }, { responseFormat: 'delta' });
  const actions = await Array.fromAsync(first.actions);
  const token = actions.at(-1).endStreamAction.nextPageToken;
  const headers = {
    'Delta-Table-Version': '0',
    'Delta-Sharing-Capabilities': 'responseformat=delta;includeendstreamaction=true',
  };
  for (const patch of [
    () => {},
    (actions) => {
      actions.at(-1).endStreamAction.nextPageToken = 3;
    },
    (actions) => {
      actions[1].metaData.deltaMetadata.id = 'replacement';
    },
    (actions) => {
      actions[1].metaData.deltaMetadata.partitionColumns = ['units'];
    },
    (_, headers) => {
      headers['Delta-Table-Version'] = '1';
    },
    (actions) => {
      actions.pop();
    },
  ]) {
    let requests = 0;
    const reader = new SharingClient(profile, {
      async fetch(url, init) {
        if (init.method !== 'POST') return fetch(url, init);
        const copy = structuredClone(actions);
        const responseHeaders = { ...headers };
        if (++requests > 1) {
          assert.equal(requests, 2);
          assert.equal(JSON.parse(init.body).pageToken, token);
          patch(copy, responseHeaders);
        }
        return new Response(copy.map((line) => JSON.stringify(line)).join('\n'), {
          headers: responseHeaders,
        });
      },
    });
    await assert.rejects(reader.read(orders), { errorCode: 'INVALID_RESPONSE' });
    assert.equal(requests, 2);
  }
});

test('aborting a scan between pages avoids further requests', async (t) => {
  const { profile } = await setup(t);
  const { client, queries } = trace(profile);
  const abort = new AbortController();
  const rows = client.scan(orders, { maxFiles: 1, signal: abort.signal });
  assert.equal((await rows.next()).done, false);
  const reason = new Error('done reading');
  abort.abort(reason);
  await assert.rejects(rows.next(), (error) => error === reason);
  assert.equal(queries.length, 1);
});
