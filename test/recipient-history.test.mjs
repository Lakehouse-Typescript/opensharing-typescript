import assert from 'node:assert/strict';
import test from 'node:test';
import { SharingClient } from 'opensharing-typescript/client';
import { added, initial, orders, setup } from './fixture.mjs';

const invalid = { status: 502, errorCode: 'INVALID_RESPONSE' };
const collect = (client, bounds) => Array.fromAsync(client.changes(orders, bounds));

function recipient(profile, rewrite) {
  const reads = { pages: 0, files: 0 };
  const client = new SharingClient(profile, {
    async fetch(url, init) {
      if (!/\/(changes|query)$/.test(new URL(url).pathname)) {
        reads.files++;
        return fetch(url, init);
      }
      const response = await fetch(url, init);
      assert.equal(response.status, 200);
      const headers = new Headers(response.headers);
      const actions = (await response.text())
        .trim()
        .split('\n')
        .map((line) => JSON.parse(line));
      rewrite(actions, headers, ++reads.pages);
      return new Response(actions.map((a) => JSON.stringify(a)).join('\n'), { headers });
    },
  });
  return { client, reads };
}

test('snapshot and change readers verify requested versions before opening files', async (t) => {
  const { profile, delta } = await setup(t);
  await delta.append([added]);
  const { client, reads } = recipient(profile, (_, headers) => headers.set('Delta-Table-Version', '1'));
  await assert.rejects(client.read(orders, { version: 0 }), invalid);
  await assert.rejects(collect(client, { startingVersion: 0 }), invalid);
  assert.equal(reads.files, 0);
  for (const rewrite of [
    (actions) => {
      actions[1].metaData.version = 1;
    },
    (actions) => {
      actions[2].file.version = 1;
    },
    (actions) => {
      const single = actions[2].file.deltaSingleAction;
      single.remove = single.add;
    },
    (actions) => {
      actions[2].file.deltaSingleAction = null;
    },
  ]) {
    const reader = recipient(profile, rewrite);
    await assert.rejects(reader.client.read(orders, { version: 0 }), invalid);
    assert.equal(reader.reads.files, 0);
  }
});

test('invalid bounds and limits fail on iteration before making a request', async (t) => {
  const { profile } = await setup(t);
  const { client, reads } = recipient(profile, () => {});
  const iterators = [
    client.scan(orders, { version: Number.NaN }),
    client.scan(orders, { maxFiles: -1 }),
    client.changes(orders, { startingVersion: 0, maxFiles: 0 }),
    client.changes(orders, { startingVersion: -1 }),
    client.changes(orders, { startingVersion: 2, endingVersion: 1 }),
    client.changes(orders, { startingVersion: 0, endingVersion: Number.MAX_SAFE_INTEGER + 1 }),
    client.changes(orders, { startingTimestamp: 'invalid' }),
  ];
  for (const iterator of iterators) await assert.rejects(iterator.next(), { status: 400 });
  assert.equal(reads.pages, 0);
});

test('each change page checks its entire commit range and timestamps before file reads', async (t) => {
  const { profile, delta } = await setup(t);
  const next = await delta.append([added]);
  const latest = await next.append([{ ...added, id: 4n }]);
  const [last, first] = await latest.history();
  for (const change of [
    { version: 0 },
    { version: 3 },
    { version: -1 },
    { version: 1.25 },
    { version: 2 ** 54 },
    { version: '2' },
    { version: null },
    { version: undefined },
    { timestamp: 'bad' },
    { timestamp: null },
    { timestamp: undefined },
    { timestamp: 1.5 },
    { timestamp: 8640000000000001 },
  ]) {
    const { client, reads } = recipient(profile, (actions) => Object.assign(actions.at(-2).file, change));
    await assert.rejects(collect(client, { startingVersion: 1, endingVersion: 2 }), invalid);
    assert.equal(reads.files, 0);
  }
  for (const timestamp of [1, 8640000000000000]) {
    const { client, reads } = recipient(profile, (actions) => {
      actions.at(-2).file.timestamp = timestamp;
    });
    await assert.rejects(
      collect(client, {
        startingTimestamp: new Date(Number(first.timestamp)).toISOString(),
        endingTimestamp: new Date(Number(last.timestamp)).toISOString(),
      }),
      invalid,
    );
    assert.equal(reads.files, 0);
  }
});

test('unordered files and historical schema actions use the schema at each commit', async (t) => {
  const { profile, delta, client: reference } = await setup(t);
  const next = await delta.append([added]);
  const evolved = await next.addColumns([{ name: 'note', type: 'string', nullable: true, metadata: {} }]);
  await evolved.append([{ ...added, id: 4n, note: 'after' }]);
  const bounds = { startingVersion: 1, endingVersion: 3 };
  const expected = await collect(reference, bounds);
  const { client } = recipient(profile, (actions) => {
    const history = actions.splice(2, actions.length - 3);
    actions.splice(2, 0, ...history.reverse());
  });
  assert.deepEqual(await collect(client, bounds), expected);
});

test('a continuation may finish a commit but cannot rewind a delivered page', async (t) => {
  const { profile, delta } = await setup(t);
  const next = await delta.append([added]);
  await next.append([{ ...added, id: 4n }]);
  const { client, reads } = recipient(profile, (actions, _, page) => {
    if (page === 4) actions[2].file.version = 0;
  });
  const rows = client.changes(orders, { startingVersion: 0, maxFiles: 1 });
  for (const version of [0n, 0n, 1n]) assert.equal((await rows.next()).value._commit_version, version);
  const files = reads.files;
  await assert.rejects(rows.next(), invalid);
  assert.equal(reads.files, files);
});

test('lazy readers keep the table, projection, predicates and bounds selected at creation', async (t) => {
  const { profile, delta } = await setup(t);
  await delta.append([added]);
  const { client, reads } = recipient(profile, () => {});
  const table = { ...orders };
  const columns = ['id'];
  const values = [1n, 2n];
  const where = { op: 'in', column: 'id', values };
  const bounds = { startingVersion: 0, endingVersion: 0, maxFiles: 1 };
  const scan = client.scan(table, { columns, where, maxFiles: 1 });
  const changes = client.changes(table, bounds);
  assert.equal(reads.pages, 0);
  bounds.endingVersion = 1;
  columns[0] = 'units';
  values.splice(0, 2, 3n);
  table.name = 'other';
  assert.deepEqual(
    (await Array.fromAsync(scan)).map((r) => r.id).sort(),
    initial.map((r) => r.id),
  );
  assert.deepEqual(
    (await Array.fromAsync(changes)).map((r) => r.id).sort(),
    initial.map((r) => r.id),
  );
});

test('resolved versions bound unpinned snapshots and timestamp reads with optional metadata', async (t) => {
  const { profile, delta } = await setup(t);
  const latest = await delta.append([added]);
  const startingTimestamp = new Date(Number((await latest.history())[0].timestamp)).toISOString();
  const { client, reads } = recipient(profile, (actions) => {
    delete actions[1].metaData.version;
    actions[2].file.version = 0;
  });
  await assert.rejects(client.read(orders), invalid);
  await assert.rejects(collect(client, { startingTimestamp }), invalid);
  assert.equal(reads.files, 0);
  const drift = recipient(profile, (actions) => {
    actions[0].protocol.version = 10;
  });
  await assert.rejects(drift.client.read(orders), invalid);
  const empty = recipient(profile, (actions, headers) => {
    headers.set('Delta-Table-Version', '5');
    delete actions[0].protocol.version;
    delete actions[1].metaData.version;
    actions.splice(2, actions.length - 3);
  });
  await assert.rejects(collect(empty.client, { startingTimestamp, endingVersion: 1 }), invalid);
});

test('a new page keeps the same schema through the rest of a commit', async (t) => {
  const { profile } = await setup(t);
  for (const index of [0, 1]) {
    const { client, reads } = recipient(profile, (actions, _, page) => {
      if (page === 2) actions.splice(2, 0, actions[index]);
    });
    const feed = client.changes(orders, { startingVersion: 0, maxFiles: 1 });
    assert.equal((await feed.next()).value._commit_version, 0n);
    const files = reads.files;
    await assert.rejects(feed.next(), invalid);
    assert.equal(reads.files, files);
  }
});

test('historical schemas belong to the same Delta table', async (t) => {
  const { profile, delta } = await setup(t);
  const evolved = await delta.addColumns([{ name: 'note', type: 'string', nullable: true, metadata: {} }]);
  await evolved.append([{ ...added, note: 'new' }]);
  const { client, reads } = recipient(profile, (actions) => {
    const history = actions.slice(2).find((a) => a.metaData);
    history.metaData.deltaMetadata.id = 'other';
  });
  await assert.rejects(collect(client, { startingVersion: 0 }), invalid);
  assert.equal(reads.files, 0);
});
