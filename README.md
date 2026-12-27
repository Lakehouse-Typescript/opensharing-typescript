# OpenSharing TypeScript — Delta Lake and Iceberg sharing

Give a partner read-only access to Delta Lake and Apache Iceberg tables. The provider keeps the data in place. A recipient uses one JSON profile to discover both formats, read a snapshot, and follow new commits.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](FEATURES.md) · [Examples](examples) · [Development](#development) · [License](#license)

The provider runs on Node.js 22.15 or later. The recipient modules run in Node.js and modern browsers. The package uses ESM and includes TypeScript declarations.

## Quick start

Run the orders example from the project directory.

```sh
npm ci
npm run example
```

[The example](examples/orders.mjs) shares two local tables with a retailer over HTTP. Compare the first read with the next update.

| Table | First read | Next update | Resume point |
| --- | --- | --- | --- |
| Delta orders | Order 1, four units | Order 2, three units | `startingVersion: 1` includes version 1 |
| Iceberg inventory | 32 units of coffee | 18 units of tea | `fromSnapshotExclusive` starts after the coffee snapshot |

The example then revokes the grant, checks the retailer’s share list and removes the temporary files.

To install the local build in another project, run `npm pack` here and install the resulting `opensharing-typescript-0.1.0.tgz` with npm.

## Share two existing tables

Each grant covers every table in a share. Choose a separate share for each audience. A schema appears when you add its first table.

```ts
import { writeFile } from 'node:fs/promises';
import { SharingProvider, createProfile } from 'opensharing-typescript';

const provider = new SharingProvider({ database: 'sharing.sqlite' });
provider.createShare('store', { displayName: 'Store reports' });
await provider.addTable({
  share: 'store', schema: 'sales', name: 'orders',
  format: 'delta', location: './warehouse/orders', history: true,
});
await provider.addTable({
  share: 'store', schema: 'sales', name: 'inventory',
  format: 'iceberg', location: './warehouse/inventory',
});

const server = await provider.listen({ port: 8080 });
const retailer = provider.createRecipient('retailer', new Date(Date.now() + 86_400_000));
provider.grant('store', 'retailer');
await writeFile('retailer.share', JSON.stringify(createProfile(server.endpoint, retailer)), {
  flag: 'wx', mode: 0o600,
});
```

Run the setup once. SQLite keeps the grants, table registrations, and recipient token digests across restarts. To resume serving, open the same database and call `listen`. The default `new SharingProvider()` uses in-memory SQLite.

The listener defaults to loopback. For a public service behind a TLS proxy, set `endpoint` to its public HTTPS URL and forward the same path to the listener. For an existing Node HTTP or HTTPS server, mount `provider.handler(publicEndpoint)` as its request listener.

## Read from Node.js or a browser

Use the recipient entry points with a profile delivered through a trusted channel. For Node.js, `profile` can be the contents of the `.share` file. In a browser, pass the text of a file chosen by the recipient and configure the application's origin in the provider's `allowedOrigins` array.

```ts
import { SharingClient } from 'opensharing-typescript/client';
import { connectIceberg } from 'opensharing-typescript/iceberg';

export async function reports(profile: string) {
  const client = new SharingClient(profile);
  for await (const table of client.tables('store')) {
    console.log(table.schema, table.name, table.format);
  }

  const orders = { share: 'store', schema: 'sales', name: 'orders' };
  const version = await client.getTableVersion(orders);
  for await (const row of client.scan(orders, { version, limit: 10 })) {
    console.log(row);
  }

  const catalog = await connectIceberg(profile, 'store');
  const inventory = { namespace: ['sales'], name: 'inventory' };
  for await (const row of catalog.scan(inventory)) console.log(row);
}
```

`client.read(orders)` collects a Delta snapshot in memory. `client.scan` yields rows as the reader decodes the files. The low-level `queryTable` and `queryChanges` methods expose an async iterable of protocol actions and signed file URLs.

### Follow a table

Continue inside `reports` with the table names and clients from the previous example. For Delta, enable Change Data Feed on the source and set `history: true` on the registration. Load `lastAppliedVersion` as the number of the last version you processed. Both version bounds are inclusive. Save the end version after applying the complete batch.

```ts
const end = await client.getTableVersion(orders);
if (end > lastAppliedVersion) {
  for await (const change of client.changes(orders, {
    startingVersion: lastAppliedVersion + 1, endingVersion: end,
  })) {
    console.log(change._change_type, change._commit_version, change.id);
  }
}
```

For automatic checkpoints, add `lakeflow-typescript` to the recipient’s
Node.js project. Put these imports at the top of a separate module and
call `syncOrders(profile)` with the same profile text used by `reports`.

```ts
import { Pipeline } from 'lakeflow-typescript';
import { sharedDeltaChanges } from 'lakeflow-typescript/sharing';
import { SharingClient } from 'opensharing-typescript/client';

export async function syncOrders(profile: string) {
  const client = new SharingClient(profile);
  const orders = { share: 'store', schema: 'sales', name: 'orders' };
  const job = new Pipeline('orders', { checkpoint: './orders.sqlite' });
  job.connect('changes', sharedDeltaChanges(client, orders, {
    keys: ['id'], maxCommits: 10,
  }));
  let update;
  do {
    update = await job.run();
    console.log(update.metrics[0]?.written, update.hasMore);
  } while (update.hasMore);
}
```

Each run processes up to ten commits. A successful update stores the
registration ID, version and rows together. Reuse the same checkpoint
file to resume on the next call.
For direct reads, pass the same abort signal to `getTable(orders, signal)`,
`getTableVersion(orders, undefined, signal)` and `changes(orders, bounds, signal)`.

For Iceberg, load the last processed snapshot ID into `lastSnapshotId` as a `bigint`. `scanAppends` reads appends after that snapshot. `scanChanges` returns row images for inserts and deletes, and can pair updates using identifier columns.

```ts
for await (const row of catalog.scanAppends(inventory, { fromSnapshotExclusive: lastSnapshotId })) {
  console.log(row);
}
```

## Manage access

In the [provider example](#share-two-existing-tables), revoke the retailer's grant before closing the listener and database.

```ts
provider.revoke('store', 'retailer');
await server.close();
provider.close();
```

Revocation stops new discovery, queries, and credential issuance for that share. The local file service checks each request against the original grant, token generation, and table registration. URLs and credentials issued by external storage remain usable until their own expiration. Recipients retain data they already downloaded.

Use dedicated Iceberg roots containing just the table's files and history. Grant access to recipients who can read the underlying files, including physical rows covered by deletes. Publish a separate curated table for an audience that needs a subset of the data.

## Guides

- [CLI, profiles, and deployment](docs/operations.md)
- [S3 and remote catalogs](docs/storage.md)
- [Protocol coverage and interoperability](FEATURES.md)

## Development

`npm test` builds the package, type-checks an example consumer, and runs the Node tests. `npm run format:check` checks formatting. [Additional checks](FEATURES.md#local-checks) exercise Chromium, the Python connectors, the installed package, and an S3-compatible store.

## License

[Apache License 2.0](LICENSE)
