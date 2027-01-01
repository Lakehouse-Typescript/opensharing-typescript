# Sharing Delta Lake and Iceberg tables

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Share two existing tables](#share-two-existing-tables) · [Read from Node.js or a browser](#read-from-nodejs-or-a-browser) · [Manage access](#manage-access)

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

### Discover tables as the catalog changes

`client.tables('store', undefined, 100)` walks every schema in pages of up to
100 tables. For one schema, use `client.tables('store', 'sales', 100)`.
The provider orders tables by schema and name. Each page starts after the
last pair returned, even when someone removes an earlier registration.
New names ahead of the cursor can appear during the walk. Start a fresh scan
to collect additions that sort before the cursor.

For manual paging, pass the `nextPageToken` from `listAllTables` as the next
call's `pageToken`. Reuse the same list and recipient. Start a fresh scan
after a provider restart or a new grant. The same ordering rules apply to
share and schema names and to paged Iceberg REST discovery.

### Page through a Delta snapshot

Set `maxFiles` to control how many data files the provider signs per snapshot request.
Both `scan` and `read` follow continuation tokens automatically. Each page belongs to
the version selected by the first request, even as writers append more data.

```ts
for await (const order of client.scan(orders, {
  maxFiles: 100,
  where: "region = 'EU'",
  columns: ['id', 'units'],
  limit: 250,
})) {
  console.log(order.id, order.units);
}
```

This scan requests up to 100 files at a time and yields up to 250 matching orders
across all pages. The iterator saves the table name, columns and structured filter
when you call `scan`. Page requests begin with the first iteration. Breaking out
of the loop also stops page requests.

For manual paging, start with `client.queryTable(orders, { maxFiles: 100 })`.
Consume `response.actions` through the final `endStreamAction`. When it carries a
`nextPageToken`, repeat the query with the same snapshot selectors and hints,
passing the token as `pageToken`. The final page has an empty or absent token.
OpenSharing binds each continuation to the original table, recipient and grant.
Historical snapshot pages carry the first page’s version and commit time.
This keeps file timestamps consistent and reads the history listing once.
Tokens last up to 24 hours in the running provider process. Start a fresh query
after a restart.

### Follow a table

Continue inside `reports` with the table names and clients from the previous example. For Delta, enable Change Data Feed on the source and set `history: true` on the registration. Load `lastAppliedVersion` as the number of the last version you processed. Both version bounds are inclusive. Save the end version after applying the complete batch.

The provider checks an explicit `endingVersion` before streaming rows. If the
writer is still publishing that version, retry the same range after it commits.
An empty batch can cover a schema change, so checkpoint the requested end
even when the iterator yields zero rows.

```ts
const end = await client.getTableVersion(orders);
if (end > lastAppliedVersion) {
  for await (const change of client.changes(orders, {
    startingVersion: lastAppliedVersion + 1, endingVersion: end, maxFiles: 100,
  })) {
    console.log(change._change_type, change._commit_version, change.id);
  }
}
```

`changes` saves the selected table and bounds when you create the iterator.
It checks each page against those bounds and orders the file references and
schema changes by commit before reading rows. Set `maxFiles` to bound the
references held for each page. This example requests up to 100 files at a time.
A single commit can span pages. Save the checkpoint after the iterator
finishes so every change in the final commit reaches your destination.
With an open upper bound, the first request fixes the final version for the scan.

For manual paging with `queryChanges`, repeat the original bounds and history
options with the returned `pageToken`. Each page repeats the initial protocol
and metadata. Apply those two headers once, then process the remaining actions
in order, including schema updates between commits.

For automatic checkpoints, add `lakeflow` to the recipient’s
Node.js project. Put these imports at the top of a separate module and
call `syncOrders(profile)` with the same profile text used by `reports`.

```ts
import { Pipeline } from 'lakeflow';
import { sharedDeltaChanges } from 'lakeflow/sharing';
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

### Pin an Iceberg schema and snapshot

Open the table once to read metadata, count rows and scan changes against
the same table state. A column rename can change the schema while keeping
the current snapshot ID. Open a fresh reader at the start of each update.

```ts
const reader = await catalog.openTable(inventory);
const head = reader.currentSnapshot();
if (head) {
  const end = head['snapshot-id'];
  const schemaId = reader.schema['schema-id'];
  for await (const change of reader.scanChanges({ fromSnapshotExclusive: lastSnapshotId, toSnapshot: end })) {
    console.log(change.type, change.row);
  }
  console.log('Processed through', end, 'with schema', schemaId);
}
```

For a Lakeflow pipeline, pass the shared catalog directly to
`icebergChanges({ catalogId: 'store', catalog, table: inventory }, { keys: ['id'] })`
from `lakeflow/iceberg`. Lakeflow checks the table UUID, schema,
name mapping and snapshot ancestry when it resumes. Run a full refresh to
rebuild the projection after a rename.

Run `node examples/history.mjs` to follow a [column rename](../examples/history.mjs)
in both table formats, read the original snapshots and resume from each saved position.

## Manage access

In the [provider example](#share-two-existing-tables), revoke the retailer's grant before closing the listener and database.

```ts
provider.revoke('store', 'retailer');
await server.close();
provider.close();
```

Revocation stops new discovery, queries, and credential issuance for that share. The local file service checks each request against the original grant, token generation, and table registration. URLs and credentials issued by external storage remain usable until their own expiration. Recipients retain data they already downloaded.

Use dedicated Iceberg roots containing just the table's files and history. Grant access to recipients who can read the underlying files, including physical rows covered by deletes. Publish a separate curated table for an audience that needs a subset of the data.

## Development

`npm test` builds the package, type-checks an example consumer, and runs the Node tests. `npm run format:check` checks formatting. [Additional checks](../FEATURES.md#local-checks) exercise Chromium, the Python connectors, the installed package, and an S3-compatible store.
