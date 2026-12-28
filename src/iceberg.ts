import type { TableMetadata } from 'iceberg-typescript/metadata';
import type { DeepReadonly } from 'iceberg-typescript';
import { invalid, missing, SharingError } from './protocol.js';
import { body, json, page, type Context } from './http.js';
import { assertIdentity } from './storage.js';

const endpoints = [
  'GET /v1/{prefix}/namespaces',
  'GET /v1/{prefix}/namespaces/{namespace}',
  'GET /v1/{prefix}/namespaces/{namespace}/tables',
  'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}',
  'GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials',
  'POST /v1/{prefix}/namespaces/{namespace}/tables/{table}/metrics',
];

function referenced(metadata: DeepReadonly<TableMetadata>) {
  const live = new Set(Object.values(metadata.refs ?? {}).map((ref) => ref['snapshot-id']));
  const current = metadata['current-snapshot-id'];
  if (current != null) live.add(current);
  const historical = new Set(
    metadata.snapshots?.map((snapshot) => snapshot['snapshot-id']).filter((id) => !live.has(id)),
  );
  const kept = (entry: { 'snapshot-id': bigint }) => !historical.has(entry['snapshot-id']);
  return {
    ...metadata,
    snapshots: metadata.snapshots?.filter(kept),
    statistics: metadata.statistics?.filter(kept),
    'partition-statistics': metadata['partition-statistics']?.filter(kept),
  };
}

export async function iceberg(ctx: Context) {
  const { path, params, req, res, files, endpoint, recipient } = ctx;
  const catalog = files.catalog;
  const [, version, route, share, ns, schema, tables, name, action] = path;
  if (version !== 'v1') missing('Route');
  if (route === 'config' && path.length === 3 && req.method === 'GET') {
    const warehouse = params.get('warehouse');
    if (!warehouse) invalid('Specify a share as warehouse');
    try {
      const granted = catalog.requireShare(warehouse, recipient);
      return json(res, {
        defaults: {},
        overrides: { prefix: 'shares/' + encodeURIComponent(granted.name) },
        endpoints,
      });
    } catch (error) {
      if (error instanceof SharingError && error.status === 404)
        throw new SharingError(403, 'PERMISSION_DENIED', 'Choose a warehouse granted to the recipient');
      throw error;
    }
  }
  if (route !== 'shares' || !share || ns !== 'namespaces' || path.length > 9) missing('Route');
  const grant = catalog.requireShare(share, recipient);
  if (!name) {
    if (req.method === 'GET' && path.length === 5) {
      const parent = params.get('parent')?.toLowerCase();
      if (parent && !catalog.hasSchema(grant.id, parent)) missing('Namespace');
      const result = page(ctx, (window) => (parent ? [] : catalog.schemas(grant, window)), grant.grantId);
      return json(res, {
        namespaces: result.items.map((s) => [s.name]),
        'next-page-token': result.nextPageToken,
      });
    }
    if (!schema || !catalog.hasSchema(grant.id, schema.toLowerCase())) missing('Namespace');
    const namespace = [schema.toLowerCase()];
    if (req.method === 'GET' && path.length === 6) return json(res, { namespace, properties: {} });
    if (tables !== 'tables') missing('Route');
    if (req.method === 'GET' && path.length === 7) {
      const result = page(
        ctx,
        (window) => catalog.tables(grant.id, { ...window, schema: schema.toLowerCase(), format: 'iceberg' }),
        grant.grantId,
      );
      const identifiers = result.items.map((row) => ({ namespace, name: row.name }));
      return json(res, { identifiers, 'next-page-token': result.nextPageToken });
    }
    missing('Route');
  }
  if (!schema || tables !== 'tables') missing('Route');
  const table = catalog.table(grant.id, schema, name);
  if (table.format !== 'iceberg') missing('Table');
  const access = { table, recipient, grantId: grant.grantId };
  if (action === 'metrics' && req.method === 'POST') {
    await body(req);
    res.writeHead(204).end();
    return;
  }
  if (req.method !== 'GET') throw new SharingError(405, 'READ_ONLY', 'Read-only catalog');
  if (action === 'credentials')
    return json(res, { 'storage-credentials': await files.icebergCredentials(endpoint, access) });
  if (action !== undefined) missing('Route');
  const mode = params.get('snapshots') ?? 'all';
  if (mode !== 'all' && mode !== 'refs') invalid('snapshots must be all or refs');
  const { metadata, metadataLocation } = await files.sources.iceberg(table.location);
  assertIdentity(table, metadata['table-uuid']);
  const delegate = String(req.headers['x-iceberg-access-delegation'])
    .split(',')
    .some((s) => s.trim().toLowerCase() === 'vended-credentials');
  const credentials = delegate ? await files.icebergCredentials(endpoint, access) : undefined;
  catalog.active(recipient.keyId, grant.grantId, table.id);
  json(res, {
    'metadata-location': metadataLocation,
    metadata: mode === 'refs' ? referenced(metadata) : metadata,
    'storage-credentials': credentials,
    config: credentials?.[0]?.config,
  });
}
