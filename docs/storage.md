# Share local tables and tables in object storage

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Local tables managed by a catalog](#local-tables-managed-by-a-catalog) · [S3](#s3) · [Read an S3-backed Iceberg table](#read-an-s3-backed-iceberg-table) · [Additional storage providers](#additional-storage-providers)

The provider resolves the current table metadata for each query. Recipients read data directly from object storage using signed Delta GET URLs or temporary Iceberg credentials.

Pass the full Parquet file action to `client.download(file)` to check the downloaded byte count
against `file.size`. For range reads, configure the object store to expose `Content-Range` to
browser clients. The reader checks the returned offsets and total size against the snapshot.

## Local tables managed by a catalog

Use `loadLocalIceberg` when a trusted REST catalog such as Unity Catalog publishes the
current Iceberg metadata file in a local table directory. Map each configured directory
to its catalog identifier. The provider passes its canonical file URI at registration
and on each metadata request. Return `undefined` to use local table discovery for a
directory. A catalog error reaches the caller as a failed request.

Give access to a full-table audience. Iceberg grants cover every file and retained
snapshot in the registered directory. When a Delta table and its Iceberg mirror share
the same directory, choose recipients who may read both formats and their history.

```ts
import { realpath } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import type { RestCatalog } from 'iceberg-typescript/rest';
import { SharingProvider } from 'opensharing-typescript';

export async function shareStock(catalog: RestCatalog, directory: string) {
  const root = pathToFileURL(await realpath(directory)).href;
  const provider = new SharingProvider({
    async loadLocalIceberg(location) {
      if (location === root) return catalog.loadTable({ namespace: ['sales'], name: 'inventory' });
      return undefined;
    },
  });
  provider.createShare('store');
  await provider.addTable({
    share: 'store', schema: 'sales', name: 'inventory', format: 'iceberg', location: root,
  });
  return provider;
}
```

The provider checks that the catalog reports the registered root and that the metadata
file resolves inside it. Refreshes keep the original table UUID and require an active grant.
Use `catalog.openTable` on the recipient to pin a version across reads.

## S3

Install the optional AWS SDK modules in the provider application.

```sh
npm install @aws-sdk/client-s3 @aws-sdk/client-sts @aws-sdk/s3-request-presigner
```

Use a provider role with read access to the Delta log and objects. For Iceberg, allow the provider to assume a designated read role. The Iceberg SDK scopes the STS session to the table's directory. Choose one dedicated S3 prefix per table.

The example below connects a provider to an existing Iceberg REST catalog. The application supplies the upstream catalog, role ARN, and AWS region.

```ts
import { S3Client } from '@aws-sdk/client-s3';
import type { RestCatalog } from 'iceberg-typescript/rest';
import { SharingProvider } from 'opensharing-typescript';
import { s3Delta, s3Iceberg } from 'opensharing-typescript/s3';

export async function reports(upstream: RestCatalog, roleArn: string, region: string) {
  const client = new S3Client({ region });
  const stock = { namespace: ['sales'], name: 'inventory' };
  const provider = new SharingProvider({
    remote: {
      delta: s3Delta(client),
      iceberg: s3Iceberg({
        roleArn, region,
        async load(location) {
          const { metadata, metadataLocation } = await upstream.loadTableMetadata(stock);
          if (!metadataLocation || metadata.location !== location) {
            throw new Error('Check the inventory registration');
          }
          return { metadata, metadataLocation };
        },
      }),
    },
  });
  provider.createShare('store');
  await provider.addTable({
    share: 'store', schema: 'sales', name: 'orders',
    format: 'delta', location: 's3://example/warehouse/orders', history: true,
  });
  await provider.addTable({
    share: 'store', schema: 'sales', name: 'inventory',
    format: 'iceberg', location: 's3://example/warehouse/inventory',
  });
  return { provider, client };
}
```

Use `provider.createRecipient`, `provider.grant`, and `provider.listen` as in the [quick start](../README.md). When the application shuts down, close the listener and provider, then call `client.destroy()`. The S3 client uses its configured credentials. STS uses the AWS SDK credential chain and supports `externalId` and `stsEndpoint` for custom deployments.

Iceberg sessions use the smaller of one hour and the remaining credential lifetime, with a five-second allowance for issuance. Allow at least 905 seconds of lifetime for the 15-minute STS minimum. External storage enforces its own expiration after the provider revokes a share.

## Read an S3-backed Iceberg table

Install the S3 peer dependencies required by your version of `iceberg-typescript`. Select cloud storage in the recipient.

```ts
import { connectIceberg } from 'opensharing-typescript/iceberg';

const catalog = await connectIceberg(profile, 'store', {
  storage: 'cloud',
  s3: { region: 'eu-central-1' },
});
for await (const row of catalog.scan({ namespace: ['sales'], name: 'inventory' })) {
  console.log(row);
}
```

For S3-compatible services, pass the same trusted object endpoint and path-style setting to the storage client and the recipient. Delta recipients use the ordinary `SharingClient` for both local and remote tables.

## Additional storage providers

Implement `RemoteStorage` for a custom catalog or object store. A Delta adapter opens a `DeltaStorage` at the registered root and signs a GET for the decoded table-relative key. An Iceberg adapter loads the current metadata with its metadata location, and vends credentials separately so recipients can refresh existing scans. Each signing request includes the recipient name, table identity, registered location and maximum expiration in Unix milliseconds.

Keep credentials read-only and scope them to the registered root. Each Iceberg credential uses the standard `{ prefix, config }` shape. Supply a custom `fileIO` to `connectIceberg` for application-specific storage.
