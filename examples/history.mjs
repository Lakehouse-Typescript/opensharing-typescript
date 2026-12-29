import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript/metadata';
import { LocalTable } from 'iceberg-typescript/table';
import { SharingProvider, SharingClient, createProfile, connectIceberg } from 'opensharing-typescript';

const root = await mkdtemp(join(tmpdir(), 'shared-history-'));
const provider = new SharingProvider();
const server = await provider.listen();
try {
  const old = { id: 1n, units: 5 };
  const added = { id: 9007199254740993n, qty: 12 };
  const deltaPath = join(root, 'orders');
  const icePath = join(root, 'stock');
  let delta = await createTable(deltaPath, s.struct({ id: s.long(), units: s.integer() }), {
    rows: [old],
    changeDataFeed: true,
    columnMapping: 'name',
  });
  const schema = defineSchema([required('id', 'long'), required('units', 'int')]);
  let iceberg = await (await LocalTable.create(icePath, schema, { formatVersion: 2 })).append([old]);

  provider.createShare('store');
  const orders = { share: 'store', schema: 'sales', name: 'orders' };
  const stock = { namespace: ['sales'], name: 'stock' };
  await provider.addTable({ ...orders, format: 'delta', location: deltaPath, history: true });
  await provider.addTable({ ...orders, name: 'stock', format: 'iceberg', location: icePath });
  const profile = createProfile(server.endpoint, provider.createRecipient('retailer'));
  provider.grant('store', 'retailer');
  const client = new SharingClient(profile);
  const catalog = await connectIceberg(profile, 'store');
  const version = await client.getTableVersion(orders);
  const pinned = await catalog.openTable(stock);
  const snapshotId = pinned.currentSnapshot()['snapshot-id'];

  // Rename the same field in each format, then append using the new name.
  delta = await delta.renameColumn('units', 'qty');
  await delta.append([added]);
  iceberg = await iceberg.updateSchema({
    ...iceberg.schema,
    fields: iceberg.schema.fields.map((field) =>
      field.name === 'units' ? { ...field, name: 'qty' } : field,
    ),
  });
  await iceberg.append([added]);

  assert.deepEqual(await client.read(orders, { version }), [old]);
  assert.deepEqual(await Array.fromAsync(pinned.scan()), [old]);
  const current = await catalog.openTable(stock);
  const end = await client.getTableVersion(orders);
  const changes = await Array.fromAsync(
    client.changes(orders, {
      startingVersion: version + 1,
      endingVersion: end,
      maxFiles: 1,
    }),
  );
  const appends = await Array.fromAsync(current.scanAppends({ fromSnapshotExclusive: snapshotId }));
  assert.deepEqual(
    changes.map(({ id, qty }) => ({ id, qty })),
    [added],
  );
  assert.deepEqual(appends, [added]);
  const byId = (rows) => rows.sort((a, b) => (a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
  const expected = [{ id: old.id, qty: old.units }, added];
  assert.deepEqual(byId(await client.read(orders, { version: end, maxFiles: 1 })), expected);
  assert.deepEqual(byId(await Array.fromAsync(current.scan())), expected);
  console.table(expected);
} finally {
  await server.close();
  provider.close();
  await rm(root, { recursive: true, force: true });
}
