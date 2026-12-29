import assert from 'node:assert/strict';
import { realpath, rename, symlink } from 'node:fs/promises';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { RestCatalog } from 'iceberg-typescript/rest';
import { LocalTable } from 'iceberg-typescript/table';
import { SharingProvider, createProfile } from 'opensharing-typescript';
import { connectIceberg } from 'opensharing-typescript/iceberg';
import { setup, id, stock } from './fixture.mjs';

async function share(t, loadLocalIceberg) {
  const provider = new SharingProvider({ loadLocalIceberg });
  const server = await provider.listen();
  t.after(async () => {
    await server.close();
    provider.close();
  });
  provider.createShare('store');
  const profile = createProfile(server.endpoint, provider.createRecipient('reader'));
  provider.grant('store', 'reader');
  return { provider, profile };
}

test('a local REST catalog selects the published version on each load and supports pinned reads', async (t) => {
  const { profile, icePath, iceberg } = await setup(t);
  const upstream = await RestCatalog.connect(profile.icebergEndpoint, {
    warehouse: 'store',
    token: profile.bearerToken,
  });
  let published = await upstream.loadTable(id);
  const seen = [];
  const downstream = await share(t, async (location) => {
    seen.push(location);
    return published;
  });
  const alias = icePath + '-alias';
  await symlink(icePath, alias, 'dir');
  await downstream.provider.addTable({ ...stock, format: 'iceberg', location: alias });
  const catalog = await connectIceberg(downstream.profile, 'store');
  const pinned = await catalog.openTable(id);
  const second = await iceberg.append([{ id: 2n, units: 21 }]);
  assert.equal(await catalog.countRows(id), 1n);
  published = await upstream.loadTable(id);
  assert.equal(await catalog.countRows(id), 2n);
  assert.deepEqual(await Array.fromAsync(pinned.scan()), [{ id: 1n, units: 10 }]);
  await second.append([{ id: 3n, units: 32 }]);
  published = undefined;
  assert.equal(await catalog.countRows(id), 3n);
  assert.ok(seen.length >= 5);
  assert.deepEqual([...new Set(seen)], [pathToFileURL(await realpath(icePath)).href]);
});

test('a catalog refresh stays within the registered directory and preserves the table UUID and grant', async (t) => {
  const { icePath, iceberg } = await setup(t);
  const other = await LocalTable.create(icePath + '-other', iceberg.metadata.schemas[0], {
    formatVersion: 2,
  });
  let source = other;
  let loads = 0;
  const { provider, profile } = await share(t, async () => {
    loads++;
    if (source instanceof Error) throw source;
    return source;
  });
  const register = () => provider.addTable({ ...stock, format: 'iceberg', location: icePath });
  const invalid = { status: 400, errorCode: 'INVALID_PARAMETER_VALUE' };
  await assert.rejects(register(), invalid);
  const link = join(icePath, 'metadata', 'linked.metadata.json');
  await symlink(new URL(other.metadataLocation), link);
  for (const metadataLocation of [
    other.metadataLocation,
    's3://warehouse/stock/metadata/v1.metadata.json',
    pathToFileURL(link).href,
    pathToFileURL(join(icePath, 'metadata')).href,
    pathToFileURL(join(icePath, 'metadata', 'missing.metadata.json')).href,
  ]) {
    source = { metadata: iceberg.metadata, metadataLocation };
    await assert.rejects(register(), invalid);
  }
  source = iceberg;
  await register();
  async function status() {
    const response = await fetch(profile.icebergEndpoint + '/v1/shares/store/namespaces/sales/tables/stock', {
      headers: { Authorization: 'Bearer ' + profile.bearerToken },
    });
    await response.text();
    return response.status;
  }
  assert.equal(await status(), 200);
  source = new Error('catalog unavailable');
  assert.equal(await status(), 500);
  source = other;
  assert.equal(await status(), 400);
  source = { metadata: iceberg.metadata, metadataLocation: other.metadataLocation };
  assert.equal(await status(), 400);
  await rename(icePath, icePath + '-previous');
  source = await LocalTable.create(icePath, iceberg.metadata.schemas[0], { formatVersion: 2 });
  assert.equal(await status(), 409);
  provider.revoke('store', 'reader');
  const before = loads;
  assert.equal(await status(), 404);
  assert.equal(loads, before);
});
