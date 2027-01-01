# Protocol coverage

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line)

This release shares Delta Lake and Apache Iceberg tables. The provider uses one grant per share and recipient. The recipient selects a table format from discovery and reads through the corresponding protocol.

| Workflow | Provider | TypeScript recipient |
| --- | --- | --- |
| Access | Create and remove shares, register tables, issue and rotate expiring bearer tokens, grant and revoke access | Version 1 JSON profiles with Delta and Iceberg endpoints |
| Discovery | List and get shares, list schemas, list tables by schema or share, get a table | Paged responses and async iterators |
| Delta snapshots | Latest version, metadata, time travel, [file pagination](docs/sharing.md#page-through-a-delta-snapshot), JSON partition hints and limit hints | Automatic page traversal, row scans, projections, filters, column mapping, deletion vectors and file downloads |
| Delta changes | Inclusive commit ranges, [paged Change Data Feed](docs/sharing.md#follow-a-table), historical metadata and protocol actions | Automatic page traversal, projected data columns and row images with change type, commit version and time |
| Delta streams | Parquet and Delta response formats, file ID hashes, end markers and snapshot refresh tokens | Streaming NDJSON parser with error propagation |
| Iceberg REST | Catalog configuration, namespace listing and lookup, table listing and loading, credential refresh and metrics receipt | [Pinned table readers](docs/sharing.md#pin-an-iceberg-schema-and-snapshot), metadata, snapshots, append scans, row changes, columnar scans and scan planning |
| Storage | Signed local file URLs, [catalog-managed local Iceberg tables](docs/storage.md#local-tables-managed-by-a-catalog), scoped directory access, signed S3 GETs and read-only STS sessions | HTTP ranges, automatic local Iceberg credential refresh and cloud storage adapters |

## How to choose a reader

- Use `SharingClient` for discovery and Delta tables. Set `history: true` when registering a Delta table to share earlier versions. Enable Change Data Feed on the source for row changes. Commits that replace a deletion vector in place require explicit CDC files for row images.
- For a list of changed keys, call `client.changes(orders, { startingVersion: 1, columns: ['id'] })`. The recipient reads each file with its commit schema and keeps `_change_type`, `_commit_version` and `_commit_timestamp` on each row. Select columns present throughout the range, or pass `columns: []` for change metadata alone. Omit `columns` to read full row images.
- Use `connectIceberg` for Iceberg tables. Each share maps to one warehouse and each schema maps to a single-level namespace. Iceberg table access covers the dedicated storage root and retained history.
- Import the browser entry points `opensharing-typescript/client` and `opensharing-typescript/iceberg`. The main entry point also loads the Node.js provider.
- For other Iceberg engines, use a storage backend the engine can reach. The TypeScript reader understands the provider's local HTTP credentials. PyIceberg can read local paths on the same host. S3 clients can request standard vended credentials.

See [operations](docs/operations.md) for the lifetime of each permission and [storage](docs/storage.md) for adapter configuration.

## Local checks

Start with `npm ci`. The core tests use temporary tables and loopback HTTP servers.

| Command | What it exercises |
| --- | --- |
| `npm test` | Strict TypeScript build, public consumer types, provider, clients, CLI and persistent grants |
| `npm run example` | Two tables, one grant, snapshot and incremental reads, then revocation |
| `npm run test:packed` | A clean temporary npm installation of the tarball, TypeScript imports, CLI and example |
| `npm run test:browser` | A Chromium page reading both formats across origins. Set `CHROME_PATH` to override `/usr/bin/google-chrome` |
| `npm run test:interop` | Python Delta Sharing with Parquet and Delta Kernel, plus PyIceberg REST discovery, same-host reads and credential refresh |
| `npm run test:local` | Local S3 signatures, STS read permissions, Iceberg REST and revocation using sibling builds of `s3-platform` and `iceberg-catalog` |
| `npm run format:check` | Source, tests, scripts, example and package formatting |

To run the Python checks, create an isolated environment.

```sh
python3 -m venv /tmp/opensharing-interop
/tmp/opensharing-interop/bin/python -m pip install delta-sharing 'pyiceberg[pyarrow]' pandas requests
PYTHON=/tmp/opensharing-interop/bin/python npm run test:interop
```

## Protocol references

The [OpenSharing overview](https://github.com/OpenSharing-IO/OpenSharing/blob/main/spec/protocols/OVERVIEW.md) describes profile and endpoint discovery. The [shares](https://github.com/OpenSharing-IO/OpenSharing/blob/main/spec/protocols/SHARES.md), [schemas](https://github.com/OpenSharing-IO/OpenSharing/blob/main/spec/protocols/SCHEMAS.md) and [tables](https://github.com/OpenSharing-IO/OpenSharing/blob/main/spec/protocols/TABLES.md) specifications define the resource model. The [Delta Sharing protocol](https://github.com/delta-io/delta-sharing/blob/main/PROTOCOL.md) covers table queries and change streams. The [reference Java server](https://github.com/OpenSharing-IO/OpenSharing/tree/e4a2ca0fe73b97bc023b7216209e1bc1b25d6b05/server/opensharing-server-core/src/main/java/io/opensharing) provides additional examples of request handling.
