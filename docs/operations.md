# Run a provider

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

## CLI

The packaged binary is `opensharing`. From a checkout, run `npm run build` and use `node dist/cli.js` for the same commands. The default database is `sharing.sqlite` in the working directory. Use `--db PATH` to select a database for each command.

Start with an existing Delta table at `./warehouse/orders` and an Iceberg table at `./warehouse/inventory`.

```sh
opensharing share store
opensharing add store sales orders delta ./warehouse/orders --history
opensharing add store sales inventory iceberg ./warehouse/inventory
opensharing recipient retailer --endpoint http://127.0.0.1:8080/open-sharing --profile retailer.share
opensharing grant store retailer
opensharing inspect
opensharing serve --port 8080
```

In a second terminal, use the recipient profile.

```sh
opensharing list --profile retailer.share
opensharing list store --profile retailer.share
opensharing read store sales orders --profile retailer.share
opensharing read store sales orders --version 0 --profile retailer.share
opensharing read store sales inventory --profile retailer.share
```

The CLI writes one JSON object per row. It renders big integers as decimal strings. The TypeScript readers preserve the native value types.

## Profiles and rotation

The CLI creates a new profile file with mode `0600`. Use `--expires` with a UTC timestamp to set a deadline. The database holds a digest of the bearer token. Keep the profile private and deliver it through your organization's secret distribution channel.

```sh
opensharing rotate retailer --endpoint http://127.0.0.1:8080/open-sharing --profile retailer-next.share
opensharing revoke store retailer
```

Rotation immediately replaces the active token and keeps its expiration unless you supply a new one. Revoking one share leaves the recipient's other grants in place. A later grant creates a new grant identity. The provider checks live grants from SQLite, so administrative changes take effect while the listener runs.

`remove SHARE SCHEMA TABLE` removes the registration. `drop-share NAME` removes the share and its grants. `drop-recipient NAME` removes the recipient and their grants. The source tables stay in their original storage.

## Deployment settings

| Setting | Default | Use |
| --- | --- | --- |
| `database` | In memory for the API, `sharing.sqlite` for the CLI | Persist administration in a private directory |
| `fileTtlMs` | 300000 | Local file permissions and Delta object URLs |
| `storageCredentialTtlMs` | 960000 | Upper bound for external Iceberg credentials |
| `allowedOrigins` | Empty array | Exact origins for browser access, including scheme and port |
| `remote` | Local storage | [Remote storage adapters](storage.md) |
| `onError` | Optional | Receive provider errors inside the hosting application |

The recipient's expiration also caps file access. Signed local URLs, refresh tokens, and page cursors belong to the running provider instance. After a restart, recipients can repeat discovery or open a new scan with their existing profile. Keep a client on the same instance throughout a query.

Use `--host` for the bind address, `--port` for the TCP port, `--endpoint` for the public URL, and a separate `--origin` for each browser origin. Keep credentials and signed file URLs private in access logs. Put the database and profiles outside shared directories. The public listener exposes read operations and metrics submission. The local TypeScript API and CLI manage permissions.

For browsers, configure storage CORS for GET, HEAD and Range requests when using a separate object store. Expose Content-Range, Accept-Ranges and Content-Length to the application origin.

## Snapshot and file access

A Delta registration shares the latest snapshot by default. `history: true` enables time travel, commit ranges and Change Data Feed queries. Keep the relevant commit logs and data files for the entire period recipients need to read. Retain explicit CDC files for commits that replace deletion vectors in place.

An Iceberg registration delegates read access to the dedicated table directory and its retained history. For local tables, the TypeScript reader uses a scoped HTTP file service and the paths recorded in Iceberg metadata. For standard Iceberg engines on other machines, use object storage and a compatible credential vendor. Use a fresh registration when replacing the table at a location with a new UUID.
