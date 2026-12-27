import assert from 'node:assert/strict';
import { test } from 'node:test';
import { join } from 'node:path';
import { mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { pathToFileURL } from 'node:url';
import { SharingProvider, SharingClient, createProfile, parseProfile } from 'opensharing-typescript';
import { setup, orders, stock } from './fixture.mjs';

async function fileUrl(client) {
  const { actions } = await client.queryTable(orders);
  return (await Array.fromAsync(actions)).find((action) => action.file).file.url;
}

test('one grant exposes a share, its schemas and tables with case-insensitive names', async (t) => {
  const { provider, client, server, request, deltaPath } = await setup(t);
  provider.createShare('private');
  provider.createShare('teAm.A#1', { properties: { tier: 'silver' } });
  provider.grant('team.a#1', 'retailer');
  provider.grant('TEAM.a#1', 'RETAILER');
  assert.equal(provider.listGrants().length, 2);
  assert.deepEqual(
    (await Array.fromAsync(client.shares(1))).map((s) => s.name),
    ['store', 'team.a#1'],
  );
  assert.deepEqual((await client.getShare('TEAM.A#1')).properties, { tier: 'silver' });
  assert.deepEqual(await Array.fromAsync(client.schemas('STORE')), [{ share: 'store', name: 'sales' }]);
  assert.deepEqual(
    (await Array.fromAsync(client.tables('Store', 'SALES', 1))).map((row) => row.name),
    ['orders', 'stock'],
  );
  assert.deepEqual((await client.listAllTables('store')).items, provider.listTables('store'));
  const item = await client.getTable({ ...orders, name: 'ORDERS' });
  assert.deepEqual(item.format, ['delta']);
  assert.deepEqual(item.accessModes, ['url']);
  assert.equal(item.location, undefined);
  assert.equal(item.shareId, (await client.getShare('store')).id);
  assert.deepEqual((await client.getTable(stock)).accessModes, ['dir']);
  const outsider = new SharingClient(createProfile(server.endpoint, provider.createRecipient('other')));
  assert.deepEqual((await outsider.listShares()).items, []);
  for (const op of [
    () => outsider.getTable(orders),
    () => outsider.queryTable(orders),
    () => client.getShare('private'),
    () => client.getShare('unknown'),
  ]) {
    await assert.rejects(op, { status: 404 });
  }
  assert.equal((await request('/shares', { headers: { Authorization: '' } })).status, 401);
  assert.equal(
    (await request('/shares/store/schemas/sales/tables/orders', { method: 'DELETE' })).status,
    404,
  );
  assert.throws(() => provider.createShare('store'), { status: 409 });
  await assert.rejects(provider.addTable({ ...orders, format: 'delta', location: deltaPath }), {
    status: 409,
  });
});

test('page tokens are scoped to recipient and list, with an explicit zero-size first page', async (t) => {
  const { provider, server, client, request } = await setup(t);
  const { items, nextPageToken } = await client.listAllTables('store', { maxResults: 0 });
  assert.deepEqual(items, []);
  assert.ok(nextPageToken);
  const first = await client.listAllTables('store', { pageToken: nextPageToken, maxResults: 1 });
  assert.equal(first.items[0].name, 'orders');
  const second = await client.listAllTables('store', { pageToken: first.nextPageToken, maxResults: 1 });
  assert.equal(second.items[0].name, 'stock');
  assert.equal(second.nextPageToken, undefined);
  const other = new SharingClient(createProfile(server.endpoint, provider.createRecipient('buyer')));
  provider.grant('store', 'buyer');
  await assert.rejects(other.listAllTables('store', { pageToken: nextPageToken }), { status: 400 });
  await assert.rejects(client.listShares({ pageToken: nextPageToken }), { status: 400 });
  for (const query of ['pageToken=invalid', 'maxResults=-1', 'maxResults=1.2', 'maxResults=2147483648'])
    assert.equal((await request('/shares?' + query)).status, 400);
});

test('an old file URL stays invalid after revoke and regrant, rotation, table removal and recipient deletion', async (t) => {
  const { provider, client, server, deltaPath } = await setup(t);
  const url = await fileUrl(client);
  assert.equal((await fetch(url, { method: 'HEAD' })).status, 200);
  assert.equal(provider.revoke('Store', 'retailer'), true);
  assert.equal((await fetch(url)).status, 401);
  provider.grant('store', 'retailer');
  assert.equal((await fetch(url)).status, 401);
  const rotated = await fileUrl(client);
  const next = new SharingClient(createProfile(server.endpoint, provider.rotateRecipient('retailer')));
  await assert.rejects(client.listShares(), { status: 401 });
  assert.equal((await fetch(rotated)).status, 401);
  const removed = await fileUrl(next);
  provider.removeTable(orders);
  await provider.addTable({ ...orders, location: deltaPath, format: 'delta' });
  assert.equal((await fetch(removed)).status, 401);
  const dropped = await fileUrl(next);
  provider.dropRecipient('retailer');
  assert.equal((await fetch(dropped)).status, 401);
  assert.deepEqual(provider.listGrants(), []);
  await assert.rejects(next.listShares(), { status: 401 });
  provider.dropShare('store');
  assert.deepEqual(provider.listShares(), []);
});

test('local Delta URLs carry both the signed object and a read permission for Kernel', async (t) => {
  const { client } = await setup(t);
  const url = new URL(await fileUrl(client));
  assert.equal(url.searchParams.get('sp'), 'r');
  assert.ok(url.searchParams.get('sig'));
  for (const key of ['sp', 'sig']) {
    const incomplete = new URL(url);
    incomplete.searchParams.delete(key);
    assert.equal((await fetch(incomplete)).status, 401);
  }
});

test('byte ranges, expiry, and CORS policy apply to local reads', async (t) => {
  let now = Date.now();
  // The client checks profile expiry against Date.now(), the provider uses its injected clock.
  t.mock.method(Date, 'now', () => now);
  const origin = 'https://reports.example';
  const { provider, client, request, server } = await setup(t, {
    now: () => now,
    fileTtlMs: 50,
    allowedOrigins: [origin],
  });
  const url = await fileUrl(client);
  for (const range of ['bytes=0-3', 'bytes=-4']) {
    const res = await fetch(url, { headers: { Range: range, Origin: origin } });
    assert.equal(res.status, 206);
    assert.equal(await res.text(), 'PAR1');
    assert.equal(res.headers.get('access-control-allow-origin'), origin);
    assert.equal(res.headers.get('content-length'), '4');
  }
  const head = await fetch(url, { method: 'HEAD' });
  assert.equal((await head.text()).length, 0);
  assert.ok(Number(head.headers.get('content-length')) > 4);
  for (const range of ['bytes=5-1', 'bytes=50000-', 'bytes=0-1,2-3', 'bytes=-0', 'bytes=-']) {
    const response = await fetch(url, { headers: { Range: range } });
    assert.equal(response.status, 416);
    assert.match(response.headers.get('content-range'), /^bytes \*\/\d+$/);
  }
  assert.equal((await request('/shares', { method: 'OPTIONS', headers: { Origin: origin } })).status, 204);
  assert.equal(
    (await request('/shares', { headers: { Origin: 'https://news.example' } })).headers.get(
      'access-control-allow-origin',
    ),
    null,
  );
  now += 51;
  assert.equal((await fetch(url)).status, 401);
  const token = provider.createRecipient('temporary', new Date(now + 25));
  provider.grant('store', 'temporary');
  const short = new SharingClient(createProfile(server.endpoint, token));
  const file = await fileUrl(short);
  now += 25;
  assert.equal((await fetch(file)).status, 401);
  await assert.rejects(short.listShares(), { status: 401 });
});

test('SQLite survives a provider restart and stores only the recipient token digest', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'sharing-db-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const database = join(root, 'catalog.sqlite');
  const first = new SharingProvider({ database });
  const share = first.createShare('daily');
  const token = first.createRecipient('reader');
  first.grant('daily', 'reader');
  first.close();
  assert.equal((await readFile(database)).includes(token.bearerToken), false);
  const second = new SharingProvider({ database });
  const server = await second.listen();
  t.after(async () => {
    await server.close();
    second.close();
  });
  const client = new SharingClient(createProfile(server.endpoint, token));
  assert.deepEqual(await client.getShare('daily'), share);
  const another = new SharingProvider({ database });
  another.revoke('daily', 'reader');
  another.close();
  assert.deepEqual((await client.listShares()).items, []);
});

test('Iceberg credentials are bound to one directory, including through symlinks', async (t) => {
  const { request, root, icePath, provider } = await setup(t);
  const info = await (
    await request('/iceberg/v1/shares/store/namespaces/sales/tables/stock/credentials')
  ).json();
  const { config } = info['storage-credentials'][0];
  const file = join(root, 'other.txt');
  const link = join(icePath, 'link');
  await writeFile(file, 'unshared');
  await symlink(file, link);
  const get = (path) =>
    fetch(config['opensharing.endpoint'] + '?location=' + encodeURIComponent(path), {
      headers: { Authorization: 'Bearer ' + config['opensharing.token'] },
    });
  for (const path of [
    pathToFileURL(file).href,
    pathToFileURL(link).href,
    pathToFileURL(icePath).href + '/../other.txt',
  ]) {
    assert.equal((await get(path)).status, 404);
  }
  const path = pathToFileURL(join(icePath, 'metadata', 'v2.metadata.json')).href;
  assert.equal((await get(path)).status, 200);
  provider.revoke('store', 'retailer');
  assert.equal((await get(path)).status, 401);
});

test('version 1 profiles accept a Delta-only endpoint and validate the Iceberg endpoint', async () => {
  const profile = {
    shareCredentialsVersion: 1,
    endpoint: 'https://data.example/shared',
    bearerToken: 'example',
  };
  assert.deepEqual(parseProfile(JSON.stringify(profile)), profile);
  for (const patch of [
    { shareCredentialsVersion: 2 },
    { endpoint: 'file:///tmp' },
    { bearerToken: '' },
    { icebergEndpoint: 'https://other.example/iceberg' },
    { expirationTime: 'bad' },
  ]) {
    assert.throws(() => parseProfile({ ...profile, ...patch }), { status: 400 });
  }
  const client = new SharingClient(
    { ...profile, expirationTime: '2000-01-01T00:00:00Z' },
    { fetch: () => assert.fail('expired profile') },
  );
  await assert.rejects(client.listShares(), { errorCode: 'PROFILE_EXPIRED' });
  const p = new SharingProvider();
  try {
    for (const name of ['', 'a b', 'abc/def', 'a\x00b', 'a\x7fb', 'a'.repeat(256)])
      assert.throws(() => p.createShare(name), { status: 400 });
    assert.throws(() => p.createRecipient('x', new Date(0)), { status: 400 });
    await assert.rejects(p.addTable({ ...orders, name: 'a.b', location: 'data', format: 'delta' }), {
      status: 400,
    });
  } finally {
    p.close();
  }
});

test('rotation preserves an existing expiration unless the provider supplies another date', () => {
  const provider = new SharingProvider();
  try {
    const end = new Date(Date.now() + 60_000);
    provider.createRecipient('temporary', end);
    assert.equal(provider.rotateRecipient('temporary').expirationTime, end.toISOString());
    const later = new Date(Date.now() + 120_000);
    assert.equal(provider.rotateRecipient('temporary', later).expirationTime, later.toISOString());
  } finally {
    provider.close();
  }
});

test('a grant revoked during remote signing excludes the newly signed URL', async (t) => {
  const { FileStorage } = await import('delta-typescript');
  let storage;
  const remote = {
    delta: {
      storage: () => storage,
      async sign() {
        provider.revoke('store', 'retailer');
        return 'https://storage.example/signed-object';
      },
    },
  };
  const { client, deltaPath, provider } = await setup(t, { remote });
  storage = new FileStorage(deltaPath);
  const table = { ...orders, name: 'remote' };
  await provider.addTable({ ...table, format: 'delta', location: 's3://warehouse/sales' });
  const result = await client.queryTable(table, {}, { includeEndStreamAction: true });
  const received = [];
  await assert.rejects(
    async () => {
      for await (const row of result.actions) received.push(row);
    },
    { errorCode: 'STREAM_ERROR' },
  );
  assert.equal(
    received.some((row) => row.file),
    false,
  );
});
