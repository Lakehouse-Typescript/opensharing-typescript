import assert from 'node:assert/strict';
import { test } from 'node:test';
import { parseIcebergJson, createMetadata, defineSchema, required } from 'iceberg-typescript/metadata';
import { RestCatalog } from 'iceberg-typescript/rest';
import { connectIceberg } from 'opensharing-typescript/iceberg';
import { setup, id, stock } from './fixture.mjs';

const base = '/iceberg/v1/shares/store/namespaces';
const path = base + '/sales/tables/stock';
const delegate = { 'X-Iceberg-Access-Delegation': 'remote-signing, Vended-Credentials' };

test('one warehouse per share, flat namespaces and only Iceberg tables in the catalog', async (t) => {
  const { provider, profile, request, icePath } = await setup(t);
  provider.createShare('sales#1');
  provider.grant('sales#1', 'retailer');
  await provider.addTable({ ...stock, share: 'sales#1', format: 'iceberg', location: icePath });
  const reserved = await connectIceberg(profile, 'SALES#1');
  assert.deepEqual(await reserved.listNamespaces(), [['sales']]);
  const config = await (await request('/iceberg/v1/config?warehouse=STORE')).json();
  assert.equal(config.overrides.prefix, 'shares/store');
  assert.equal(config.endpoints.length, 6);
  const catalog = await RestCatalog.connect(profile.icebergEndpoint, {
    warehouse: 'store',
    token: profile.bearerToken,
  });
  assert.deepEqual(await catalog.listNamespaces(), [['sales']]);
  assert.deepEqual(await catalog.listNamespaces(['sales']), []);
  assert.deepEqual(await catalog.loadNamespace(['sales']), {});
  assert.deepEqual(await catalog.listTables(['sales']), [id]);
  const result = await catalog.loadTableMetadata(id);
  assert.ok(result.metadataLocation.endsWith('.metadata.json'));
  assert.equal(result.metadata['format-version'], 2);
  assert.deepEqual(
    (await catalog.loadTableCredentials(id)).map((item) => item.prefix),
    [result.metadata.location],
  );
  assert.equal(
    (await request(path + '/metrics', { method: 'POST', body: '{"report-type":"scan-report"}' })).status,
    204,
  );
  assert.equal((await request(path, { method: 'POST', body: '{}' })).status, 405);
  assert.equal((await request(path, { method: 'DELETE' })).status, 405);
  await assert.rejects(connectIceberg({ ...profile, icebergEndpoint: undefined }, 'store'), { status: 400 });
});

test('scan, time travel, incremental appends and logical changes preserve 64-bit snapshot IDs', async (t) => {
  const { profile, iceberg, request } = await setup(t);
  const catalog = await connectIceberg(profile, 'store');
  const current = await iceberg.append([{ id: 9007199254740993n, units: 9 }]);
  const fromSnapshotExclusive = iceberg.currentSnapshot()['snapshot-id'];
  const snapshotId = current.currentSnapshot()['snapshot-id'];
  const result = await catalog.loadTableMetadata(id);
  assert.equal(result.metadata['current-snapshot-id'], snapshotId);
  const old = [{ id: 1n, units: 10 }];
  const extra = [{ id: 9007199254740993n, units: 9 }];
  assert.deepEqual(await Array.fromAsync(catalog.scan(id, { snapshotId: fromSnapshotExclusive })), old);
  assert.deepEqual(await Array.fromAsync(catalog.scanAppends(id, { fromSnapshotExclusive })), extra);
  assert.deepEqual(
    (await Array.fromAsync(catalog.scanChanges(id, { fromSnapshotExclusive }))).map((c) => [
      c.type,
      c.row,
      c.snapshotId,
    ]),
    [['INSERT', extra[0], snapshotId]],
  );
  assert.equal(await catalog.countRows(id), 2n);
  const full = parseIcebergJson(await (await request(path)).text());
  const refs = parseIcebergJson(
    await (await request(path + '?snapshots=refs', { headers: delegate })).text(),
  );
  assert.equal(full.metadata.snapshots.length, 2);
  assert.equal(Object.hasOwn(full, 'storage-credentials'), false);
  assert.deepEqual(
    refs.metadata.snapshots.map((row) => BigInt(row['snapshot-id'])),
    [snapshotId],
  );
  assert.equal(refs.metadata['snapshot-log'].length, 2);
  assert.ok(refs['storage-credentials'][0].config['opensharing.token']);
});

test('REST pagination starts with an empty pageToken and matches the Iceberg client', async (t) => {
  const { provider, profile, request, icePath } = await setup(t);
  for (const [schema, name] of [
    ['sales', 'items'],
    ['warehouse', 'pallets'],
  ]) {
    await provider.addTable({ ...stock, schema, name, format: 'iceberg', location: icePath });
  }
  const catalog = await connectIceberg(profile, 'store');
  assert.deepEqual(await catalog.listNamespaces([], { pageSize: 1 }), [['sales'], ['warehouse']]);
  assert.deepEqual(
    (await catalog.listTables(['sales'], { pageSize: 1 })).map((row) => row.name),
    ['items', 'stock'],
  );
  const all = await (await request(base + '?pageSize=1')).json();
  assert.equal(all.namespaces.length, 2);
  const first = await (await request(base + '?pageSize=1&pageToken=')).json();
  assert.deepEqual(first.namespaces, [['sales']]);
  assert.ok(first['next-page-token']);
});

test('Iceberg errors use the REST envelope and hide ungranted shares', async (t) => {
  const { request, provider } = await setup(t);
  provider.createShare('internal');
  for (const [route, status, type] of [
    ['/iceberg/v1/config', 400, 'BadRequestException'],
    ['/iceberg/v1/config?warehouse=internal', 403, 'ForbiddenException'],
    ['/iceberg/v1/config?warehouse=missing', 403, 'ForbiddenException'],
    [base + '?pageSize=0', 400, 'BadRequestException'],
    [base + '/other', 404, 'NoSuchNamespaceException'],
    [base + '/sales/tables/orders', 404, 'NoSuchTableException'],
    [path + '?snapshots=wrong', 400, 'BadRequestException'],
  ]) {
    const response = await request(route);
    const { error } = await response.json();
    assert.equal(response.status, status);
    assert.equal(error.code, status);
    assert.equal(error.type, type);
  }
  const denied = await request(path, { headers: { Authorization: '' } });
  assert.equal((await denied.json()).error.code, 401);
});

test('the provider renews expired directory access while scanning, then honors revocation', async (t) => {
  let now = Date.now();
  const { profile, provider } = await setup(t, { fileTtlMs: 60_000, now: () => now });
  let advance = true,
    refreshes = 0;
  const catalog = await connectIceberg(profile, 'store', {
    fetch: async (url, init) => {
      const path = new URL(url).pathname;
      if (advance && path.endsWith('/files')) {
        advance = false;
        now += 60_001;
      }
      if (path.endsWith('/credentials')) refreshes++;
      return fetch(url, init);
    },
  });
  assert.deepEqual(await Array.fromAsync(catalog.scan(id)), [{ id: 1n, units: 10 }]);
  assert.ok(refreshes >= 1);
  provider.revoke('store', 'retailer');
  await assert.rejects(catalog.loadTableCredentials(id), { status: 404 });
});

test('remote metadata and credential vending are independent operations scoped to one location', async (t) => {
  const location = 's3://example/stock';
  let loads = 0,
    issued = 0,
    scope = location;
  const metadata = createMetadata(location, defineSchema([required('id', 'int')]), { formatVersion: 2 });
  const remote = {
    iceberg: {
      async load() {
        loads++;
        return { metadataLocation: location + '/metadata/v1.metadata.json', metadata };
      },
      async credentials(input) {
        issued++;
        assert.equal(input.recipient, 'retailer');
        assert.equal(input.location, location);
        return [{ prefix: scope, config: { 's3.region': 'eu-central-1' } }];
      },
    },
  };
  const { provider, profile, request } = await setup(t, { remote });
  await provider.addTable({ ...stock, name: 'external', format: 'iceberg', location });
  const catalog = await connectIceberg(profile, 'store', { storage: 'cloud' });
  const external = { ...id, name: 'external' };
  assert.equal((await catalog.loadTableCredentials(external))[0].prefix, location);
  assert.equal(loads, 1);
  const result = await catalog.loadTableMetadata(external);
  assert.equal(result.metadata.location, location);
  assert.equal(loads, 2);
  assert.equal(issued, 2);
  scope = 's3://example';
  assert.equal((await request(base + '/sales/tables/external/credentials')).status, 400);
});

test('local Iceberg paths preserve spaces, non-ASCII characters and literal percent escapes', async (t) => {
  const { provider, profile, root } = await setup(t);
  const { LocalTable } = await import('iceberg-typescript/table');
  const location = root + '/café %20';
  const table = await LocalTable.create(location, defineSchema([required('id', 'int')]), {
    formatVersion: 2,
  });
  await table.append([{ id: 33 }]);
  await provider.addTable({ ...stock, name: 'special', format: 'iceberg', location });
  const catalog = await connectIceberg(profile, 'store');
  assert.deepEqual(await Array.fromAsync(catalog.scan({ ...id, name: 'special' })), [{ id: 33 }]);
});
