import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createTable, s } from 'delta-typescript';
import { defineSchema, required } from 'iceberg-typescript/metadata';
import { LocalTable } from 'iceberg-typescript/table';
import { SharingProvider, SharingClient, createProfile } from 'opensharing-typescript';

export const orders = { share: 'store', schema: 'sales', name: 'orders' };
export const stock = { ...orders, name: 'stock' };
export const id = { namespace: ['sales'], name: 'stock' };
export const schema = s.struct({ id: s.long(), region: s.string(), units: s.integer() });
export const initial = [
  { id: 1n, region: 'EU', units: 10 },
  { id: 2n, region: 'US', units: 20 },
];
export const added = { id: 3n, region: 'EU', units: 30 };

export async function fixture(options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'opensharing-'));
  const provider = new SharingProvider(options);
  const server = await provider.listen();
  const close = async () => {
    await server.close();
    provider.close();
    await rm(root, { recursive: true, force: true });
  };
  try {
    const deltaPath = join(root, 'delta');
    const icePath = join(root, 'iceberg');
    const delta = await createTable(deltaPath, schema, {
      rows: initial,
      changeDataFeed: true,
      partitionBy: ['region'],
    });
    const iceberg = await (
      await LocalTable.create(icePath, defineSchema([required('id', 'long'), required('units', 'int')]), {
        formatVersion: 2,
      })
    ).append([{ id: 1n, units: 10 }]);
    provider.createShare('store', { displayName: 'Store reports' });
    await provider.addTable({ ...orders, format: 'delta', location: deltaPath, history: true });
    await provider.addTable({ ...stock, format: 'iceberg', location: icePath });
    const token = provider.createRecipient('retailer');
    provider.grant('store', 'retailer');
    const profile = createProfile(server.endpoint, token);
    const client = new SharingClient(profile);
    const request = (path, init = {}) =>
      fetch(server.endpoint + path, {
        ...init,
        headers: { Authorization: 'Bearer ' + profile.bearerToken, ...init.headers },
      });
    return { root, deltaPath, icePath, provider, server, delta, iceberg, profile, client, request, close };
  } catch (error) {
    await close();
    throw error;
  }
}
export async function setup(t, options) {
  const context = await fixture(options);
  t.after(context.close);
  return context;
}
