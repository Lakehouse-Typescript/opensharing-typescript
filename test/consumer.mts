import assert from 'node:assert/strict';
import type { RestCatalog, TableIdentifier } from 'iceberg-typescript/rest';
import { SharingProvider, createProfile, type TableRegistration } from 'opensharing-typescript';
import {
  SharingClient,
  type Profile,
  type SharedTable,
  type Action,
  type ChangeRow,
  type ChangeReadOptions,
} from 'opensharing-typescript/client';
import { connectIceberg } from 'opensharing-typescript/iceberg';

const table: TableRegistration = {
  share: 'demo',
  schema: 'public',
  name: 'sales',
  format: 'delta',
  location: 'orders',
};
const local = new Map<string, { catalog: RestCatalog; table: TableIdentifier }>();
const provider = new SharingProvider({
  async loadLocalIceberg(location) {
    const source = local.get(location);
    return source?.catalog.loadTable(source.table);
  },
});
const server = await provider.listen();

async function collect<T>(values: AsyncIterable<T>): Promise<T[]> {
  const rows: T[] = [];
  for await (const item of values) rows.push(item);
  return rows;
}

async function read(profile: Profile) {
  const client = new SharingClient(profile);
  const shared: SharedTable = await client.getTable(table);
  if (shared.format?.includes('delta')) {
    const snapshot = await client.queryTable(table, { version: 0, maxFiles: 100 });
    const actions: Action[] = await collect(snapshot.actions);
    const end = actions.at(-1);
    if (end && 'endStreamAction' in end && end.endStreamAction.nextPageToken)
      await collect(
        (await client.queryTable(table, { version: 0, pageToken: end.endStreamAction.nextPageToken }))
          .actions,
      );
    await collect(client.scan(table, { maxFiles: 50, limit: 10 }));
    const options: ChangeReadOptions = { startingVersion: 1, maxFiles: 10, columns: ['id'] as const };
    const changes: ChangeRow[] = await collect(client.changes(table, options));
    return { actions, changes };
  }
  const catalog = await connectIceberg(profile, shared.share);
  const id = { namespace: [shared.schema], name: shared.name };
  const pinned = await catalog.openTable(id);
  const snapshotId = pinned.currentSnapshot()?.['snapshot-id'];
  return {
    rows: await collect(pinned.scan()),
    changes: snapshotId === undefined ? [] : await collect(pinned.scanChanges({ toSnapshot: snapshotId })),
  };
}
try {
  provider.createShare('demo');
  const profile: Profile = createProfile(server.endpoint, provider.createRecipient('reader'));
  provider.grant('demo', 'reader');
  const client = new SharingClient(profile);
  assert.equal((await client.listShares()).items[0]?.name, 'demo');
  await assert.rejects(read(profile), { status: 404 });
} finally {
  await server.close();
  provider.close();
}
