# OpenSharing TypeScript

Give a recipient read-only access to Delta Lake and Apache Iceberg tables over HTTP. The Node.js provider keeps the files in place. With one JSON profile, the recipient can browse tables, read snapshots and follow commits in Node.js or a browser.

Node.js 22.15+ · [Quick start](#quick-start) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/opensharing-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Run the [orders example](examples/orders.mjs) from the repository root. A retailer gets access to two local tables over HTTP.

```sh
npm ci
npm run example
```

The retailer reads each table once, then asks for just the new rows. Notice where each format resumes.

| Table | First read | Next update | Resume point |
| --- | --- | --- | --- |
| Delta orders | Order 1, four units | Order 2, three units | `startingVersion: 1` includes version 1 |
| Iceberg inventory | 32 units of coffee | 18 units of tea | `fromSnapshotExclusive` starts after the coffee snapshot |

Finally, the example revokes access, checks that the retailer’s share list is empty and cleans up the temporary files.

To use this build in another project, run `npm pack` here and install `opensharing-typescript-0.1.0.tgz` there with npm.

## Share your own tables

A grant covers every table in a share, so use a separate share for each audience.

1. [Register both table formats](docs/sharing.md#share-two-existing-tables) in the same share.
2. Start the server with `provider.listen`.
3. Create the recipient with `provider.createRecipient` and grant access with `provider.grant`.

## Command line

The package provides `opensharing`. In a built checkout, run `node dist/cli.js --help` for commands.

Use `read` with `--version 0` for the first published version. On its own, `--version` prints the CLI version. The [restart walkthrough](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#resume-a-shared-table) follows a saved cursor into the next batch.

[Read snapshots and changes](docs/sharing.md#read-from-nodejs-or-a-browser) · [Manage access](docs/sharing.md#manage-access) · [Storage](docs/storage.md) · [Operations](docs/operations.md)
