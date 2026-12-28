import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SharingClient } from 'opensharing-typescript/client';
import { setup, orders, stock } from './fixture.mjs';

const base = '/iceberg/v1/shares/store/namespaces';

test('a repeated discovery token stops the iterator before it delivers the page again', async () => {
  const profile = { shareCredentialsVersion: 1, endpoint: 'https://example.org', bearerToken: 'example' };
  const client = new SharingClient(profile, {
    fetch: async () => Response.json({ items: [{ name: 'store' }], nextPageToken: 'again' }),
  });
  const shares = client.shares(1);
  assert.deepEqual((await shares.next()).value, { name: 'store' });
  await assert.rejects(shares.next(), { errorCode: 'INVALID_RESPONSE' });
});

test('a table scan resumes after a removed table and includes later schemas with the same name', async (t) => {
  const { provider, client, deltaPath } = await setup(t);
  const first = await client.listAllTables('store', { maxResults: 1 });
  assert.equal(first.items[0].name, 'orders');
  provider.removeTable(orders);
  await provider.addTable({ ...orders, schema: 'west', format: 'delta', location: deltaPath });
  const rest = await client.listAllTables('store', { pageToken: first.nextPageToken });
  assert.deepEqual(
    rest.items.map((row) => [row.schema, row.name]),
    [
      ['sales', 'stock'],
      ['west', 'orders'],
    ],
  );
  assert.equal(rest.nextPageToken, undefined);
});

test('an insertion before the cursor keeps the next table unique and a zero-sized page keeps its position', async (t) => {
  const { provider, client, deltaPath } = await setup(t);
  const list = (options) => client.listTables('store', 'sales', options);
  const first = await list({ maxResults: 1 });
  await provider.addTable({ ...orders, name: 'archive', format: 'delta', location: deltaPath });
  const empty = await list({ maxResults: 0, pageToken: first.nextPageToken });
  assert.deepEqual(empty.items, []);
  assert.ok(empty.nextPageToken);
  const last = await list({ pageToken: empty.nextPageToken });
  assert.deepEqual(
    last.items.map((row) => row.name),
    ['stock'],
  );
  assert.equal(last.nextPageToken, undefined);
});

test('share and schema iterators keep their place through changes to earlier names', async (t) => {
  const { provider, client, deltaPath } = await setup(t);
  provider.createShare('west');
  provider.grant('west', 'retailer');
  const shares = client.shares(1);
  assert.equal((await shares.next()).value.name, 'store');
  provider.createShare('east');
  provider.grant('east', 'retailer');
  assert.deepEqual(
    (await Array.fromAsync(shares)).map((s) => s.name),
    ['west'],
  );

  await provider.addTable({ ...orders, schema: 'west', format: 'delta', location: deltaPath });
  const schemas = client.schemas('store', 1);
  assert.equal((await schemas.next()).value.name, 'sales');
  provider.removeTable(orders);
  provider.removeTable(stock);
  assert.deepEqual(await Array.fromAsync(schemas), [{ share: 'store', name: 'west' }]);
});

test('a replacement grant starts a fresh discovery scan', async (t) => {
  const { provider, client } = await setup(t);
  const { nextPageToken } = await client.listAllTables('store', { maxResults: 1 });
  assert.ok(nextPageToken);
  provider.revoke('store', 'retailer');
  provider.grant('store', 'retailer');
  await assert.rejects(client.listAllTables('store', { pageToken: nextPageToken }), { status: 400 });
  assert.deepEqual(await Array.fromAsync(client.tables('store', undefined, 1)), provider.listTables('store'));
});

test('the provider caps each page and a full final page ends the scan', async (t) => {
  const { provider, client } = await setup(t);
  for (let i = 0; i < 1000; i++) {
    const name = 'share-' + String(i).padStart(4, '0');
    provider.createShare(name);
    provider.grant(name, 'retailer');
  }
  const first = await client.listShares({ maxResults: 2000 });
  assert.equal(first.items.length, 1000);
  assert.equal(first.items.at(-1).name, 'share-0999');
  assert.ok(first.nextPageToken);
  provider.revoke('share-0000', 'retailer');
  const last = await client.listShares({ pageToken: first.nextPageToken, maxResults: 1 });
  assert.deepEqual(last, { items: [await client.getShare('store')] });
});

test('Iceberg lists resume by namespace and by table while showing just Iceberg identifiers', async (t) => {
  const { provider, icePath, request } = await setup(t);
  const list = async (path, token = '') => {
    const response = await request(path + '?pageSize=1&pageToken=' + encodeURIComponent(token));
    assert.equal(response.status, 200);
    return response.json();
  };
  for (const [schema, name] of [
    ['sales', 'items'],
    ['west', 'items'],
  ])
    await provider.addTable({ ...stock, schema, name, format: 'iceberg', location: icePath });
  const first = await list(base);
  const path = base + '/sales/tables';
  const items = await list(path);
  assert.deepEqual(items.identifiers, [{ namespace: ['sales'], name: 'items' }]);
  provider.removeTable({ ...stock, name: 'items' });
  const rest = await list(path, items['next-page-token']);
  assert.deepEqual(rest, { identifiers: [{ namespace: ['sales'], name: 'stock' }] });
  provider.removeTable(stock);
  assert.deepEqual(await list(path), { identifiers: [] });
  provider.removeTable(orders);
  assert.deepEqual(await list(base, first['next-page-token']), { namespaces: [['west']] });
});

test('discovery uses SQLite name order for supplementary characters and composite keys', async (t) => {
  const { provider, client, deltaPath } = await setup(t);
  for (const [schema, name] of [
    ['sales', '\ue000'],
    ['sales', '🍐'],
    ['sales2', 'orders'],
    ['sales2', 'stock'],
  ])
    await provider.addTable({ ...orders, schema, name, format: 'delta', location: deltaPath });
  const all = await Array.fromAsync(client.tables('store', undefined, 1));
  assert.deepEqual(all, provider.listTables('store'));
  assert.deepEqual(
    all.map((row) => row.name),
    ['orders', 'stock', '\ue000', '🍐', 'orders', 'stock'],
  );
});
