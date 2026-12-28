import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CreateBucketCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { createTable, s } from 'delta-typescript';
import { S3Storage } from 'delta-typescript/s3';
import { defineSchema, required } from 'iceberg-typescript/metadata';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createS3FileIO } from 'iceberg-typescript/s3';
import { SharingProvider, SharingClient, connectIceberg, createProfile } from 'opensharing-typescript';
import { s3Delta, s3Iceberg } from 'opensharing-typescript/s3';
import { createS3Server, createStaticAuthenticator, FileObjectStore } from '../../s3-platform/dist/index.js';
import { bearerToken, createSQLiteCatalogServer } from '../../iceberg-catalog/dist/index.js';

const root = await mkdtemp(join(tmpdir(), 'sharing-s3-'));
const secret = () => randomBytes(32).toString('hex');
const credentials = { accessKeyId: 'LOCALSHARING', secretAccessKey: secret() };
process.env.AWS_ACCESS_KEY_ID = credentials.accessKeyId;
process.env.AWS_SECRET_ACCESS_KEY = credentials.secretAccessKey;
delete process.env.AWS_SESSION_TOKEN;
delete process.env.AWS_PROFILE;
const region = 'us-east-1';
const account = '111111111111';
const bucket = 'lakehouse';
const auth = createStaticAuthenticator({
  accounts: [{ id: account }],
  keys: [{ ...credentials, account }],
  roles: [
    {
      name: 'reports',
      account,
      grants: [{ bucket, actions: ['s3:GetObject', 's3:ListBucket', 's3:GetBucketLocation'] }],
    },
  ],
});
const store = await FileObjectStore.open({ directory: join(root, 'data') });
const storage = createS3Server({ store, region, ...auth });
let client, io, catalogServer, provider, server;
try {
  storage.listen(0, '127.0.0.1');
  await once(storage, 'listening');
  const endpoint = 'http://127.0.0.1:' + storage.address().port;
  client = new S3Client({ endpoint, region, credentials, forcePathStyle: true });
  await client.send(new CreateBucketCommand({ Bucket: bucket }));
  const delta = new S3Storage({ bucket, prefix: 'orders', client });
  const orders = await createTable(delta, s.struct({ id: s.integer() }), {
    rows: [{ id: 10 }],
    changeDataFeed: true,
  });
  io = createS3FileIO({ endpoint, region, credentials, pathStyle: true, multipart: true });
  const token = secret();
  catalogServer = await createSQLiteCatalogServer({
    database: join(root, 'catalog.sqlite'),
    warehouse: 's3://lakehouse/warehouse',
    fileIO: io,
    authenticate: bearerToken(token),
    logger: () => {},
  });
  const { port } = await catalogServer.listen(0, '127.0.0.1');
  const upstream = await RestCatalog.connect('http://127.0.0.1:' + port, {
    token,
    s3: { endpoint, region, credentials, pathStyle: true, multipart: true },
  });
  const id = { namespace: ['sales'], name: 'stock' };
  await upstream.createNamespace(id.namespace);
  const table = await upstream.createTable(id, defineSchema([required('id', 'long')]));
  await table.append([{ id: 42n }]);
  const stock = await upstream.loadTableMetadata(id);
  provider = new SharingProvider({
    remote: {
      delta: s3Delta(client),
      iceberg: s3Iceberg({
        roleArn: 'arn:aws:iam::' + account + ':role/reports',
        stsEndpoint: endpoint,
        region,
        load: async (location) => {
          assert.equal(location, stock.metadata.location);
          return upstream.loadTableMetadata(id);
        },
      }),
    },
  });
  provider.createShare('reports');
  const ref = { share: 'reports', schema: 'sales', name: 'orders' };
  await provider.addTable({ ...ref, format: 'delta', location: 's3://lakehouse/orders', history: true });
  await provider.addTable({ ...ref, name: 'stock', format: 'iceberg', location: stock.metadata.location });
  const buyer = provider.createRecipient('buyer');
  provider.grant('reports', 'buyer');
  server = await provider.listen();
  const profile = createProfile(server.endpoint, buyer);
  const recipient = new SharingClient(profile);
  assert.deepEqual(await recipient.read(ref), [{ id: 10 }]);
  await orders.append([{ id: 20 }]);
  const paged = await recipient.read(ref, { maxFiles: 1 });
  assert.deepEqual(paged.map((row) => row.id).sort(), [10, 20]);
  const changes = await Array.fromAsync(recipient.changes(ref, { startingVersion: 0, maxFiles: 1 }));
  assert.deepEqual(
    changes.map((row) => [row._commit_version, row.id]),
    [
      [0n, 10],
      [1n, 20],
    ],
  );
  const shared = await connectIceberg(profile, 'reports', {
    storage: 'cloud',
    s3: { endpoint, region, pathStyle: true },
  });
  assert.deepEqual(await Array.fromAsync(shared.scan(id)), [{ id: 42n }]);
  const [{ config }] = await shared.loadTableCredentials(id);
  const reader = new S3Client({
    endpoint,
    region,
    forcePathStyle: true,
    credentials: {
      accessKeyId: config['s3.access-key-id'],
      secretAccessKey: config['s3.secret-access-key'],
      sessionToken: config['s3.session-token'],
    },
  });
  try {
    const key = new URL(stock.metadata.location).pathname.slice(1) + '/data/read-only-check';
    await assert.rejects(reader.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: 'read only' })), {
      name: 'AccessDenied',
    });
  } finally {
    reader.destroy();
  }
  provider.revoke('reports', 'buyer');
  await assert.rejects(shared.loadTableCredentials(id), { status: 404 });
  console.log(
    'S3 passed signed Delta reads, CDF, Iceberg REST, scoped STS, read-only enforcement and revocation',
  );
} finally {
  await server?.close();
  provider?.close();
  await catalogServer?.close();
  io?.destroy();
  client?.destroy();
  await new Promise((resolve) => storage.close(resolve));
  await store.close();
  await rm(root, { recursive: true, force: true });
}
