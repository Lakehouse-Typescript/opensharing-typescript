import { GetObjectCommand, type S3Client } from '@aws-sdk/client-s3';
import { getSignedUrl } from '@aws-sdk/s3-request-presigner';
import { S3Storage } from 'delta-typescript/s3';
import { createMetadata } from 'iceberg-typescript/metadata';
import { createS3StorageCredentialVendor } from 'iceberg-typescript/server';
import type { IcebergSource, RemoteStorage } from './storage.js';
import { invalid } from './protocol.js';

function root(location: string) {
  const match = /^s3:\/\/([a-z\d.-]+)\/(.+)$/.exec(location);
  if (!match?.[1] || !match[2] || match[2].split('/').some((s) => !s || s === '.' || s === '..'))
    invalid('Expected s3://bucket/table-prefix');
  return { bucket: match[1], prefix: match[2] };
}

/** Use the caller's S3 client for Delta log reads and per-object GET URLs. */
export function s3Delta(client: S3Client): NonNullable<RemoteStorage['delta']> {
  return {
    storage(location) {
      return new S3Storage({ ...root(location), client });
    },
    async sign({ location, key, expiresAt }) {
      const { bucket, prefix } = root(location);
      const expiresIn = Math.min(604800, Math.floor((expiresAt - Date.now()) / 1000));
      if (expiresIn < 1) invalid('The remaining grant lifetime is too short to sign a file');
      return getSignedUrl(client, new GetObjectCommand({ Bucket: bucket, Key: prefix + '/' + key }), {
        expiresIn,
      });
    },
  };
}

export interface S3IcebergOptions {
  /** Resolve the current metadata through the provider's own catalog. */
  load(location: string): Promise<IcebergSource>;
  roleArn: string;
  region?: string;
  externalId?: string;
  stsEndpoint?: string;
}

/** Obtain read-only STS sessions scoped by the Iceberg SDK to the registered directory. */
export function s3Iceberg(options: S3IcebergOptions): NonNullable<RemoteStorage['iceberg']> {
  return {
    async load(location) {
      root(location);
      return options.load(location);
    },
    async credentials({ location, expiresAt, schema, name }) {
      root(location);
      const durationSeconds = Math.min(3600, Math.floor((expiresAt - Date.now()) / 1000) - 5);
      if (durationSeconds < 900) invalid('Allow at least 905 seconds for an S3 storage session');
      const vendor = createS3StorageCredentialVendor({
        roleArn: options.roleArn,
        access: 'read-only',
        durationSeconds,
        ...(options.region && { region: options.region }),
        ...(options.externalId && { externalId: options.externalId }),
        ...(options.stsEndpoint && { endpoint: options.stsEndpoint }),
      });
      try {
        const credentials = await vendor({
          request: new Request('https://sharing.invalid/credentials', {
            headers: { 'X-Iceberg-Access-Delegation': 'vended-credentials' },
          }),
          identifier: { namespace: [schema], name },
          access: 'read-only',
          metadata: createMetadata(location, { type: 'struct', 'schema-id': 0, fields: [] }),
        });
        if (
          !credentials.length ||
          credentials.some((c) => Number(c.config['s3.session-token-expires-at-ms']) > expiresAt)
        )
          invalid('Unexpected STS session lifetime');
        return [...credentials];
      } finally {
        vendor.close();
      }
    },
  };
}
