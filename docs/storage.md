# Share tables in object storage

The provider resolves the current table metadata for each query. Recipients read data directly from object storage using signed Delta GET URLs or temporary Iceberg credentials.

Pass the full Parquet file action to `client.download(file)` to check the downloaded byte count
against `file.size`. For range reads, configure the object store to expose `Content-Range` to
browser clients. The reader checks the returned offsets and total size against the snapshot.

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
