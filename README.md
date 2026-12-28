# OpenSharing TypeScript — Share Delta Lake and Apache Iceberg tables

Grant read-only access to lakehouse tables over HTTP. A recipient uses one JSON profile to discover tables, read a snapshot and follow new commits from Node.js or a browser. The provider runs in Node.js and keeps the files in place.

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/opensharing-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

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

## Share your own tables

[Register the two table formats](docs/sharing.md#share-two-existing-tables) under one share for a single audience. Use `provider.createRecipient`, `provider.grant` and `provider.listen` to give the recipient access. A grant covers the entire share, so create separate shares for groups with different access.

[Read snapshots and changes](docs/sharing.md#read-from-nodejs-or-a-browser) · [Manage access](docs/sharing.md#manage-access) · [Storage](docs/storage.md) · [Operations](docs/operations.md)
