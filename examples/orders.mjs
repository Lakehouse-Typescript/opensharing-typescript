// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript/metadata';
import { LocalTable } from 'iceberg-typescript/table';
import { SharingProvider, createProfile } from 'opensharing-typescript';
import { SharingClient } from 'opensharing-typescript/client';
import { connectIceberg } from 'opensharing-typescript/iceberg';

const directory = await mkdtemp(join(tmpdir(), 'opensharing-'));
const provider = new SharingProvider();
const server = await provider.listen();
const orders = { share: 'store', schema: 'sales', name: 'orders' };
const inventory = { namespace: ['sales'], name: 'inventory' };

try {
  const source = await createTable(
    join(directory, 'orders'),
    s.struct({ id: s.long(), units: s.integer() }),
    {
      rows: [{ id: 1n, units: 4 }],
      changeDataFeed: true,
    },
  );
  const stock = await LocalTable.create(
    join(directory, 'inventory'),
    defineSchema([required('sku', 'string'), required('units', 'int')]),
    { formatVersion: 2 },
  );
  const initial = await stock.append([{ sku: 'coffee', units: 32 }]);

  provider.createShare('store');
  await provider.addTable({ ...orders, format: 'delta', location: join(directory, 'orders'), history: true });
  await provider.addTable({
    ...orders,
    name: 'inventory',
    format: 'iceberg',
    location: join(directory, 'inventory'),
  });
  const recipient = provider.createRecipient('retailer');
  provider.grant('store', 'retailer');

  const profile = createProfile(server.endpoint, recipient);
  const client = new SharingClient(profile);
  const catalog = await connectIceberg(profile, 'store');
  for await (const table of client.tables('store')) console.log(table.name, table.format);
  console.log('Orders', await client.read(orders));
  console.log('Inventory', await Array.fromAsync(catalog.scan(inventory)));

  await source.append([{ id: 2n, units: 3 }]);
  await initial.append([{ sku: 'tea', units: 18 }]);
  const changes = await Array.fromAsync(client.changes(orders, { startingVersion: 1 }));
  const additions = await Array.fromAsync(
    catalog.scanAppends(inventory, {
      fromSnapshotExclusive: initial.currentSnapshot()['snapshot-id'],
    }),
  );
  assert.equal(changes[0].id, 2n);
  assert.deepEqual(additions, [{ sku: 'tea', units: 18 }]);
  console.log('New orders', changes);
  console.log('New stock', additions);

  provider.revoke('store', 'retailer');
  assert.deepEqual((await client.listShares()).items, []);
  console.log('Access revoked');
} finally {
  await server.close();
  provider.close();
  await rm(directory, { recursive: true, force: true });
}
