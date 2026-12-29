import assert from 'node:assert/strict';
import { rename, utimes } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { createTable } from 'delta-typescript';
import { SharingClient } from 'opensharing-typescript/client';
import { connectIceberg } from 'opensharing-typescript/iceberg';
import { added, id, initial, orders, schema, setup } from './fixture.mjs';

test('an explicit Delta end is complete before any row can advance a checkpoint', async (t) => {
  const { delta, profile } = await setup(t);
  const opened = [];
  const client = new SharingClient(profile, {
    fetch(url, init) {
      if (new URL(url).pathname.includes('/files/')) opened.push(url);
      return fetch(url, init);
    },
  });
  const bounds = { startingVersion: 0, endingVersion: 1 };
  await assert.rejects(Array.fromAsync(delta.changes(0, 1)));
  for (const query of [bounds, { ...bounds, maxFiles: 1 }]) {
    await assert.rejects(client.changes(orders, query).next(), {
      status: 400,
      errorCode: 'INVALID_PARAMETER_VALUE',
    });
  }
  assert.equal(opened.length, 0);

  const first = await delta.append([added]);
  const changes = await Array.fromAsync(client.changes(orders, { ...bounds, maxFiles: 1 }));
  assert.deepEqual(changes, await Array.fromAsync(first.changes(0, 1)));
  const evolved = await first.addColumns([{ name: 'note', type: 'string', nullable: true, metadata: {} }]);
  const since = { startingVersion: 2, endingVersion: 2, maxFiles: 1 };
  assert.deepEqual(await Array.fromAsync(client.changes(orders, since)), []);
  await evolved.append([{ ...added, id: 4n, note: 'after' }]);
  const next = await Array.fromAsync(client.changes(orders, { startingVersion: 3, endingVersion: 3 }));
  assert.deepEqual(
    next.map(({ id, note }) => [id, note]),
    [[4n, 'after']],
  );
});

test('interleaved paged change feeds keep separate bounds and schemas', async (t) => {
  const { client, delta } = await setup(t);
  const next = await delta.append([added]);
  const evolved = await next.addColumns([{ name: 'note', type: 'string', nullable: true, metadata: {} }]);
  const head = await evolved.append([
    { ...added, id: 4n, note: 'one' },
    { ...added, id: 5n, region: 'US', note: 'two' },
  ]);
  const all = client.changes(orders, { startingVersion: 0, maxFiles: 1 });
  const tail = client.changes(orders, { startingVersion: 3, endingVersion: 3, maxFiles: 1 });
  const before = [(await all.next()).value];
  const after = [(await tail.next()).value];
  await head.append([{ ...added, id: 6n, note: 'later' }]);
  before.push((await all.next()).value);
  after.push(...(await Array.fromAsync(tail)));
  before.push(...(await Array.fromAsync(all)));
  assert.deepEqual(before, await Array.fromAsync(head.changes(0, 3)));
  assert.deepEqual(after, await Array.fromAsync(head.changes(3, 3)));
});

test('a change page verifies the source even with the prior range in memory', async (t) => {
  const { client, deltaPath } = await setup(t);
  const iter = client.changes(orders, { startingVersion: 0, maxFiles: 1 });
  assert.equal((await iter.next()).done, false);
  await rename(deltaPath, deltaPath + '-old');
  await createTable(deltaPath, schema, { changeDataFeed: true, rows: initial });
  await assert.rejects(iter.next(), { status: 409, errorCode: 'SOURCE_CHANGED' });
});

test('an opened Iceberg table pins schema and history through a metadata-only rename', async (t) => {
  const { profile, iceberg } = await setup(t);
  let loads = 0;
  const catalog = await connectIceberg(profile, 'store', {
    fetch(url, init) {
      if (new URL(url).pathname.endsWith('/tables/stock')) loads++;
      return fetch(url, init);
    },
  });
  const pinned = await catalog.openTable(id);
  const snapshotId = pinned.currentSnapshot()['snapshot-id'];
  const renamed = await iceberg.updateSchema({
    ...iceberg.schema,
    fields: iceberg.schema.fields.map((field) =>
      field.name === 'units' ? { ...field, name: 'qty' } : field,
    ),
  });
  const current = await catalog.openTable(id);
  assert.equal(current.uuid(), pinned.uuid());
  assert.equal(current.currentSnapshot()['snapshot-id'], snapshotId);
  assert.notEqual(current.schema['schema-id'], pinned.schema['schema-id']);
  const added = { id: 9007199254740993n, qty: 12 };
  const head = await renamed.append([added]);
  assert.deepEqual(await Array.fromAsync(pinned.scan()), [{ id: 1n, units: 10 }]);
  assert.deepEqual(await Array.fromAsync(current.scan()), [{ id: 1n, qty: 10 }]);
  assert.deepEqual(await Array.fromAsync(current.scan({ snapshotId })), [{ id: 1n, units: 10 }]);
  assert.equal(await current.countRows(), 1n);
  assert.equal(loads, 2);

  const reopened = await catalog.openTable(id);
  const range = { fromSnapshotExclusive: snapshotId };
  assert.deepEqual(await Array.fromAsync(reopened.scanAppends(range)), [added]);
  assert.deepEqual(
    await Array.fromAsync(reopened.scanChanges(range)),
    await Array.fromAsync(head.scanChanges(range)),
  );
  assert.equal(await reopened.countRows(), 2n);
  assert.equal(loads, 3);
});

test('historical file pages keep the original commit time after the log is copied', async (t) => {
  const { client, deltaPath, delta } = await setup(t);
  async function page(pageToken) {
    const result = await client.queryTable(orders, { version: 0, maxFiles: 1, pageToken });
    const actions = await Array.fromAsync(result.actions);
    return { file: actions[2].file, next: actions.at(-1).endStreamAction.nextPageToken };
  }
  const first = await page();
  assert.ok(first.next);
  assert.equal(typeof first.file.timestamp, 'number');
  await delta.append([added]);
  const log = join(deltaPath, '_delta_log', '00000000000000000000.json');
  const copiedAt = new Date(first.file.timestamp + 60_000);
  await utimes(log, copiedAt, copiedAt);
  const second = await page(first.next);
  assert.equal(second.next, undefined);
  assert.notEqual(second.file.id, first.file.id);
  assert.equal(second.file.version, first.file.version);
  assert.equal(second.file.timestamp, first.file.timestamp);
});
