import assert from 'node:assert/strict';
import { test } from 'node:test';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { SharingClient } from 'opensharing-typescript/client';
import { added, orders, setup } from './fixture.mjs';

const meta = ({ _change_type, _commit_timestamp, _commit_version }) => ({
  _change_type,
  _commit_timestamp,
  _commit_version,
});

test('change projections cover inserts, updates, deletes and schema changes across file pages', async (t) => {
  const { delta, client, profile } = await setup(t);
  const appended = await delta.append([{ ...added, id: 9007199254740993n }]);
  const evolved = await appended.addColumns([{ name: 'note', type: 'string', nullable: true, metadata: {} }]);
  const updated = await evolved.update({ where: 'id = 1', values: { units: 45, note: 'outlet' } });
  await updated.delete({ where: 'id = 2' });
  const bounds = { startingVersion: 0, maxFiles: 1 };
  const full = await Array.fromAsync(client.changes(orders, bounds));
  assert.deepEqual(
    new Set(full.map((row) => row._change_type)),
    new Set(['insert', 'update_preimage', 'update_postimage', 'delete']),
  );
  let pages = 0;
  const recipient = new SharingClient(profile, {
    fetch(url, init) {
      if (new URL(url).pathname.endsWith('/changes')) {
        ++pages;
        assert.equal(new URL(url).searchParams.has('columns'), false);
      }
      return fetch(url, init);
    },
  });
  const columns = ['id', 'region'];
  const pending = recipient.changes(orders, { ...bounds, columns });
  columns[0] = 'note';
  const keys = await Array.fromAsync(pending);
  assert.ok(pages > 1);
  assert.deepEqual(
    keys,
    full.map((row) => ({ id: row.id, region: row.region, ...meta(row) })),
  );
  assert.ok(keys.some((row) => row.id === 9007199254740993n));
  assert.notEqual(keys[0]._commit_timestamp, keys[1]._commit_timestamp);
  assert.deepEqual(await Array.fromAsync(client.changes(orders, { ...bounds, columns: [] })), full.map(meta));
  const names = ['_commit_timestamp', '_commit_version', '_change_type'];
  assert.deepEqual(
    await Array.fromAsync(client.changes(orders, { ...bounds, columns: names })),
    full.map(meta),
  );
});

test('a projected remove action reads its data fields and infers the delete type', async (t) => {
  const { profile } = await setup(t);
  const client = new SharingClient(profile, {
    async fetch(url, init) {
      const response = await fetch(url, init);
      if (!new URL(url).pathname.endsWith('/changes')) {
        return response;
      }
      const lines = (await response.text())
        .trim()
        .split('\n')
        .map((line) => JSON.parse(line));
      for (const { file } of lines) {
        if (file) {
          file.deltaSingleAction = { remove: file.deltaSingleAction.add };
        }
      }
      return new Response(lines.map((value) => JSON.stringify(value)).join('\n'), {
        headers: response.headers,
      });
    },
  });
  const changes = await Array.fromAsync(client.changes(orders, { startingVersion: 0, columns: ['id'] }));
  assert.deepEqual(changes.map((x) => x.id).sort(), [1n, 2n]);
  for (const row of changes) {
    assert.deepEqual(row, { id: row.id, ...meta(row), _change_type: 'delete' });
  }
});

test('invalid projections fail before requesting a data object', async (t) => {
  const { profile } = await setup(t);
  let requests = 0;
  const client = new SharingClient(profile, {
    fetch(url, init) {
      ++requests;
      assert.match(new URL(url).pathname, /\/changes$/);
      return fetch(url, init);
    },
  });
  for (const columns of ['id', null, Array(1), ['id', 5], ['units', 'units']]) {
    assert.throws(() => client.changes(orders, { startingVersion: 0, columns }), { status: 400 });
  }
  assert.equal(requests, 0);
  await assert.rejects(
    Array.fromAsync(client.changes(orders, { startingVersion: 0, columns: ['missing'] })),
    /Unknown Delta column/,
  );
  assert.equal(requests, 1);
});

test('projected row images follow mapped data columns and the named CDC type', async (t) => {
  const { root, client, provider } = await setup(t);
  const location = join(root, 'mapped');
  const table = { ...orders, name: 'mapped' };
  const id = 9223372036854775807n;
  const first = await createTable(location, s.struct({ sku: s.long(), qty: s.integer() }), {
    columnMapping: 'id',
    changeDataFeed: true,
    rows: [{ sku: id, qty: 1 }],
  });
  await first.update({ where: 'qty = 1', values: { qty: 2 } });
  await provider.addTable({ ...table, format: 'delta', location, history: true });
  const images = await Array.fromAsync(client.changes(table, { startingVersion: 1, columns: ['sku'] }));
  assert.deepEqual(images.map((row) => row._change_type).sort(), ['update_postimage', 'update_preimage']);
  for (const row of images) {
    assert.deepEqual(row, { sku: id, ...meta(row) });
  }
});
