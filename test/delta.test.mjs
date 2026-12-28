import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readFile, rename, stat, utimes, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createTable, FileStorage, s } from 'delta-typescript';
import { SharingClient } from 'opensharing-typescript/client';
import { setup, orders, initial, added, schema } from './fixture.mjs';

const lines = async (response) => Array.fromAsync((await response).actions);
const sorted = (rows) => rows.sort((a, b) => Number(a.id - b.id));

test('time travel pins versions and timestamps, including partition reconstruction', async (t) => {
  const { delta, client } = await setup(t);
  const latest = await delta.append([added]);
  const [end, start] = await latest.history();
  const timestamp = new Date(Number(start.timestamp)).toISOString();
  assert.equal(await client.getTableVersion(orders), 1);
  assert.equal(await client.getTableVersion(orders, timestamp), 0);
  assert.equal(await client.getTableVersion(orders, new Date(Number(end.timestamp)).toISOString()), 1);
  assert.deepEqual(sorted(await client.read(orders)), [...initial, added]);
  assert.deepEqual(sorted(await client.read(orders, { version: 0 })), initial);
  assert.deepEqual(sorted(await client.read(orders, { timestamp })), initial);
  assert.deepEqual(await client.read(orders, { where: 'units = 20', columns: ['region'] }), [
    { region: 'US' },
  ]);
  assert.equal((await client.read(orders, { limit: 1 })).length, 1);
  const response = await client.getTableMetadata(orders, { version: 0 });
  assert.equal(response.version, 0);
  const [protocol, metadata] = await lines(response);
  assert.deepEqual(protocol, { protocol: { minReaderVersion: 1 } });
  assert.equal(metadata.metaData.numFiles, 2);
  assert.deepEqual(metadata.metaData.configuration, { enableChangeDataFeed: 'true' });
  assert.equal(metadata.metaData.location, undefined);
  assert.deepEqual(metadata.metaData.partitionColumns, ['region']);
});

test('commits with no commitInfo use monotonic log file times for time travel and CDF', async (t) => {
  const { delta, deltaPath, client } = await setup(t);
  await delta.append([added]);
  const log = join(deltaPath, '_delta_log');
  const first = join(log, '00000000000000000000.json');
  const second = join(log, '00000000000000000001.json');
  const time = new Date(Math.trunc((await stat(first)).mtimeMs / 1000) * 1000);
  for (const path of [first, second]) {
    const actions = (await readFile(path, 'utf8'))
      .split('\n')
      .filter((line) => line.trim() && !JSON.parse(line).commitInfo);
    await writeFile(path, actions.join('\n') + '\n');
    await utimes(path, time, time);
  }
  assert.deepEqual(sorted(await client.read(orders, { timestamp: time.toISOString() })), initial);
  const changes = await Array.fromAsync(client.changes(orders, { startingVersion: 1 }));
  assert.equal(changes.length, 1);
  assert.equal(changes[0].id, added.id);
  assert.equal(changes[0]._commit_timestamp.getTime(), time.getTime() + 1);
});

test('snapshot actions carry deterministic IDs, byte locations, explicit end markers and refresh tokens', async (t) => {
  const { client, delta, request } = await setup(t);
  const options = { fileIdHash: 'delta', includeEndStreamAction: true };
  const [, , first, second, end] = await lines(
    client.queryTable(orders, { includeRefreshToken: true }, options),
  );
  assert.match(first.file.id, /^[0-9a-f]{64}$/);
  assert.notEqual(first.file.id, second.file.id);
  assert.equal(first.file.expirationTimestamp, end.endStreamAction.minUrlExpirationTimestamp);
  assert.equal((await client.download(first.file)).length, first.file.size);
  await delta.append([added]);
  const refreshed = await client.queryTable(
    orders,
    { refreshToken: end.endStreamAction.refreshToken },
    options,
  );
  assert.equal(refreshed.version, 0);
  assert.equal((await lines(refreshed))[2].file.id, first.file.id);
  const actions = await lines(
    client.queryTable(orders, {}, { responseFormat: 'delta', fileIdHash: 'parquet' }),
  );
  assert.ok(actions[0].protocol.deltaProtocol);
  assert.equal(actions[1].metaData.deltaMetadata.id, delta.metadata.id);
  assert.match(actions[2].file.id, /^[0-9a-f]{32}$/);
  assert.match(actions[2].file.deltaSingleAction.add.path, /^http:/);
  assert.equal(
    (
      await request('/shares/store/schemas/sales/tables/orders/query', {
        method: 'POST',
        headers: { fileidhash: 'unknown' },
      })
    ).status,
    400,
  );
});

test('incremental queries expose file changes and CDF chooses row images once per commit', async (t) => {
  const { client, delta } = await setup(t);
  const updated = await delta.update({ where: 'id = 1', values: { units: 42 } });
  const replaced = await updated.overwrite([added]);
  const stream = await client.queryTable(orders, { startingVersion: 1, endingVersion: 1 });
  assert.equal(stream.version, 1);
  const files = (await lines(stream)).slice(2);
  assert.ok(files.some((a) => a.add));
  assert.ok(files.some((a) => a.remove));
  assert.ok(files.every((a) => !a.cdf && (a.remove ?? a.add).version === 1));
  const cdf = await lines(client.queryChanges(orders, { startingVersion: 1, endingVersion: 1 }));
  assert.ok(cdf.slice(2).every((a) => a.cdf?.version === 1));
  const changes = await Array.fromAsync(client.changes(orders, { startingVersion: 1 }));
  const expected = await Array.fromAsync(replaced.changes(1));
  const normalize = (rows) =>
    rows.map((row) => [row._commit_version, row._change_type, row.id, row.region, row.units]).sort();
  assert.deepEqual(normalize(changes), normalize(expected));
  assert.ok(changes.every((c) => c._commit_timestamp instanceof Date));
  const [last, previous] = await replaced.history();
  const bounded = await Array.fromAsync(
    client.changes(orders, {
      startingTimestamp: new Date(Number(previous.timestamp)).toISOString(),
      endingTimestamp: new Date(Number(last.timestamp)).toISOString(),
    }),
  );
  assert.deepEqual(normalize(bounded), normalize(expected));
});

test('JSON partition hints safely prune files and fall back on unknown predicates', async (t) => {
  const { client } = await setup(t);
  const predicate = {
    op: 'equal',
    children: [
      { op: 'column', name: 'region', valueType: 'string' },
      { op: 'literal', value: 'EU', valueType: 'string' },
    ],
  };
  const files = async (query) =>
    (await lines(client.queryTable(orders, query))).flatMap((row) => (row.file ? [row.file] : []));
  assert.deepEqual(
    (await files({ jsonPredicateHints: JSON.stringify(predicate) })).map((f) => f.partitionValues.region),
    ['EU'],
  );
  assert.equal((await files({ jsonPredicateHints: '{' })).length, 2);
  assert.equal((await files({ jsonPredicateHints: '{"op":"not","children":[{}]}' })).length, 2);
  assert.equal((await files({ limitHint: 1 })).length, 1);
  assert.equal((await files({ limitHint: 0 })).length, 0);
});

test('empty Delta partition values are null for hints, limits and paging', async (t) => {
  const { root, client, provider } = await setup(t);
  const location = join(root, 'nullable');
  const ref = { ...orders, name: 'nullable' };
  const rows = [
    { id: 1n, region: null },
    { id: 2n, region: 'EU' },
    { id: 3n, region: 'US' },
  ];
  const original = await createTable(location, s.struct({ id: s.long(), region: s.string().nullable() }), {
    rows,
    partitionBy: ['region'],
  });
  // Delta writers may encode a null partition as an empty string in the log.
  const log = join(location, '_delta_log', '00000000000000000000.json');
  const actions = (await readFile(log, 'utf8')).trim().split('\n').map(JSON.parse);
  const missing = actions.find((action) => action.add?.partitionValues.region === null);
  missing.add.partitionValues.region = '';
  await writeFile(log, actions.map((action) => JSON.stringify(action)).join('\n') + '\n');
  await provider.addTable({ ...ref, location, format: 'delta' });
  assert.deepEqual(sorted(await client.read(ref)), rows);

  const column = { op: 'column', name: 'region', valueType: 'string' };
  const isNull = (child) => ({ op: 'isNull', children: [child] });
  const present = { op: 'not', children: [isNull(column)] };
  const regions = async (predicate, query = {}) => {
    const response = await lines(
      client.queryTable(ref, { jsonPredicateHints: JSON.stringify(predicate), ...query }),
    );
    return response.flatMap((action) => (action.file ? [action.file.partitionValues.region] : []));
  };
  assert.deepEqual(await regions(isNull(column)), ['']);
  assert.deepEqual(await regions(present, { limitHint: 1 }), ['EU']);
  assert.deepEqual(await regions(isNull(column), { maxFiles: 1, limitHint: 1 }), ['']);
  assert.deepEqual((await regions(present)).sort(), ['EU', 'US']);
  assert.deepEqual(await regions(isNull({ op: 'literal', value: '', valueType: 'string' })), []);

  // A later writer may store an explicit null in the same table.
  const extra = { id: 4n, region: null };
  await original.append([extra]);
  const query = { jsonPredicateHints: JSON.stringify(isNull(column)), maxFiles: 1 };
  const first = await lines(client.queryTable(ref, query));
  const pageToken = first.at(-1).endStreamAction.nextPageToken;
  assert.ok(pageToken);
  const last = await lines(client.queryTable(ref, { ...query, pageToken }));
  assert.equal(last.at(-1).endStreamAction.nextPageToken, undefined);
  assert.deepEqual([first, last].map((page) => page[2].file.partitionValues.region).sort(), ['', null]);
  assert.deepEqual(sorted(await client.read(ref, { where: 'region IS NULL', maxFiles: 1 })), [
    rows[0],
    extra,
  ]);
});

test('invalid ranges and selectors fail with protocol errors, current-only grants exclude history', async (t) => {
  const { client, provider, deltaPath, request } = await setup(t);
  for (const query of [
    { version: 3 },
    { timestamp: 'yesterday' },
    { version: -1 },
    { version: 0, timestamp: '2020-01-01T00:00:00Z' },
    { endingVersion: 1 },
    { startingVersion: 1, endingVersion: 0 },
    { startingVersion: 0, includeRefreshToken: true },
    { limitHint: -2 },
    { refreshToken: 'a' },
  ]) {
    await assert.rejects(client.queryTable(orders, query), { status: 400 });
  }
  await assert.rejects(client.queryChanges(orders, {}), { status: 400 });
  await assert.rejects(
    client.queryChanges(orders, { startingVersion: 0, startingTimestamp: new Date().toISOString() }),
    { status: 400 },
  );
  const route = '/shares/store/schemas/sales/tables/orders/query';
  for (const body of ['bad', '42', '[]', 'null'])
    assert.equal((await request(route, { method: 'POST', body })).status, 400);
  provider.removeTable(orders);
  await provider.addTable({ ...orders, location: deltaPath, format: 'delta' });
  assert.equal((await client.read(orders)).length, 2);
  await assert.rejects(client.queryTable(orders, { version: 0 }), { status: 403 });
  await assert.rejects(client.queryChanges(orders, { startingVersion: 0 }), { status: 403 });
});

test('the recipient applies column mapping and deletion vectors to a checkpointed snapshot', async (t) => {
  const { client, provider, root } = await setup(t);
  const location = join(root, 'advanced');
  const ref = { ...orders, name: 'advanced' };
  const original = await createTable(location, s.struct({ id: s.long(), label: s.string() }), {
    columnMapping: 'name',
    deletionVectors: true,
    changeDataFeed: true,
    rows: Array.from({ length: 3000 }, (_, id) => ({ id: BigInt(id), label: 'item ' + id })),
  });
  const next = await original.delete({ where: 'id % 2 = 0' });
  await next.checkpoint();
  await provider.addTable({ ...ref, format: 'delta', location, history: true });
  const rows = await client.read(ref);
  assert.deepEqual(rows, await next.read());
  assert.equal(rows.length, 1500);
  await assert.rejects(client.queryTable(ref), { status: 400 });
  await assert.rejects(client.getTableMetadata(ref), { status: 400 });
  const metadata = await lines(client.getTableMetadata(ref, {}, { responseFormat: 'delta' }));
  assert.ok(metadata[0].protocol.deltaProtocol.readerFeatures.includes('deletionVectors'));
  await assert.rejects(client.queryTable(ref, {}, { responseFormat: 'delta' }), { status: 400 });
});

test('remote signing receives decoded keys, a recipient, and a bounded expiration', async (t) => {
  const requests = [];
  let storage;
  const remote = {
    delta: {
      storage() {
        return storage;
      },
      async sign(input) {
        requests.push(input);
        return 'https://objects.example/' + input.key;
      },
    },
  };
  const { client, provider, deltaPath } = await setup(t, { remote });
  storage = new FileStorage(deltaPath);
  const ref = { ...orders, name: 'remote' };
  await provider.addTable({ ...ref, format: 'delta', location: 's3://warehouse/orders' });
  const list = await lines(client.queryTable(ref));
  assert.equal(requests.length, 2);
  assert.equal(requests[0].recipient, 'retailer');
  assert.equal(requests[0].expiresAt, list[2].file.expirationTimestamp);
  assert.equal(requests[0].location, 's3://warehouse/orders');
  assert.equal(list[2].file.url, 'https://objects.example/' + requests[0].key);
});

test('replacing a table at the same path does not publish its contents', async (t) => {
  const { client, deltaPath } = await setup(t);
  await rename(deltaPath, deltaPath + '-old');
  await createTable(deltaPath, schema, { rows: [added] });
  await assert.rejects(client.queryTable(orders), { status: 409, errorCode: 'SOURCE_CHANGED' });
});

test('a recipient accepts legacy Parquet responses and opts in to Delta responses', async () => {
  const profile = { endpoint: 'https://data.example', shareCredentialsVersion: 1, bearerToken: 'example' };
  let format = 'delta';
  const client = new SharingClient(profile, {
    fetch: async () =>
      new Response('{"protocol":{}}\n{"metaData":{}}\n', {
        headers: {
          'Delta-Table-Version': '0',
          'Delta-Sharing-Capabilities': 'newcapability=true;responseformat=' + format,
        },
      }),
  });
  await assert.rejects(client.queryTable(orders), { errorCode: 'INVALID_RESPONSE' });
  await assert.rejects(client.queryTable(orders, {}, { responseFormat: 'parquet' }), {
    errorCode: 'INVALID_RESPONSE',
  });
  assert.equal((await lines(client.queryTable(orders, {}, { responseFormat: 'delta' }))).length, 2);
  format = 'parquet';
  assert.equal((await lines(client.queryTable(orders, {}, { responseFormat: 'delta' }))).length, 2);
});

test('streamed metadata handles split UTF-8, CRLF and a final line at EOF', async () => {
  const profile = { endpoint: 'https://data.example', shareCredentialsVersion: 1, bearerToken: 'example' };
  const read = (bytes, size) => {
    let offset = 0;
    const stream = new ReadableStream({
      pull(controller) {
        if (offset >= bytes.length) controller.close();
        else {
          controller.enqueue(bytes.subarray(offset, offset + size));
          offset += size;
        }
      },
    });
    const client = new SharingClient(profile, {
      fetch: async () => new Response(stream, { headers: { 'Delta-Table-Version': '2' } }),
    });
    return lines(client.queryTable(orders));
  };
  const encoder = new TextEncoder();
  const expected = [{ protocol: {} }, { metaData: { description: '東京 🗺'.repeat(100) } }, { file: {} }];
  const bytes = encoder.encode(expected.map((action) => JSON.stringify(action)).join('\r\n\n'));
  for (const size of [1, 7, 512, bytes.length]) assert.deepEqual(await read(bytes, size), expected);
  for (const suffix of [[0xff], [0xe2, 0x82]]) {
    await assert.rejects(read(new Uint8Array([...bytes, ...suffix]), 17), { errorCode: 'INVALID_RESPONSE' });
  }
});

test('file downloads omit bearer credentials and malformed streams fail closed', async () => {
  const profile = { endpoint: 'https://data.example', shareCredentialsVersion: 1, bearerToken: 'example' };
  const base = '{"protocol":{"minReaderVersion":1}}\r\n{"metaData":{}}\n';
  for (const [data, code] of [
    [base, 'INVALID_RESPONSE'],
    [base + '{"endStreamAction":{"errorMessage":"failed"}}', 'STREAM_ERROR'],
    ['bad\n', 'INVALID_RESPONSE'],
  ]) {
    const client = new SharingClient(profile, {
      fetch: async () =>
        new Response(data, {
          headers: {
            'Delta-Table-Version': '0',
            'Delta-Sharing-Capabilities': 'includeendstreamaction=true',
          },
        }),
    });
    await assert.rejects(lines(client.queryTable(orders)), { errorCode: code });
    await assert.rejects(client.queryTable(orders, {}, { fileIdHash: 'parquet' }), {
      errorCode: 'INVALID_RESPONSE',
    });
  }
  const client = new SharingClient(profile, {
    fetch: async (url, init) => {
      assert.equal(new URL(url).hostname, 'objects.example');
      assert.equal(new Headers(init.headers).has('Authorization'), false);
      assert.equal(init.credentials, 'omit');
      return new Response('data');
    },
  });
  assert.equal((await client.download({ url: 'https://objects.example/file' })).length, 4);
});

for (const columnMapping of ['name', 'id']) {
  test('row changes use the physical CDC field with ' + columnMapping + ' column mapping', async (t) => {
    const { root, provider, client } = await setup(t);
    const ref = { ...orders, name: 'mapped' };
    const location = join(root, 'mapped');
    const original = await createTable(location, schema, {
      rows: initial,
      partitionBy: ['region'],
      columnMapping,
      deletionVectors: true,
      changeDataFeed: true,
    });
    const updated = await original.update({ where: 'id = 1', values: { units: 75 } });
    await provider.addTable({ ...ref, location, format: 'delta', history: true });
    assert.deepEqual(
      await Array.fromAsync(client.changes(ref, { startingVersion: 1 })),
      await Array.fromAsync(updated.changes(1)),
    );
  });
}

test('recipient cancellation reaches discovery, version lookup and change requests', async (t) => {
  const { profile } = await setup(t);
  const reason = new Error('cancel discovery');
  const signal = AbortSignal.abort(reason);
  const client = new SharingClient(profile);
  for (const read of [
    () => client.getTable(orders, signal),
    () => client.getTableVersion(orders, undefined, signal),
    () => Array.fromAsync(client.changes(orders, { startingVersion: 0 }, signal)),
  ]) {
    await assert.rejects(read(), (error) => error === reason);
  }
});
