import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';
import {
  invalid,
  isRecord,
  missing,
  objectName,
  SharingError,
  unauthorized,
  type RecipientToken,
  type Share,
  type ShareDetails,
  type SharedTable,
  type TableFormat,
  type TableName,
} from './protocol.js';

export interface TableRegistration extends TableName {
  location: string;
  format: TableFormat;
  /** Enable Delta time travel, streaming and change data feed. */
  history?: boolean;
}
export interface TableRecord extends TableName {
  location: string;
  format: TableFormat;
  history: number;
  id: string;
  shareId: string;
  sourceId: string;
}
export interface Recipient {
  name: string;
  keyId: string;
  expires: number | null;
}
export interface Access {
  recipient: Recipient;
  grantId: string;
  table: TableRecord;
}
export interface Grant extends Share {
  id: string;
  grantId: string;
}
export interface ListWindow {
  after?: { name: string; schema?: string };
  limit: number;
}

function digest(token: string) {
  return createHash('sha256').update(token).digest('hex');
}

export function describe({ name, schema, share, id, shareId, format, location }: TableRecord): SharedTable {
  const common = { name, schema, share, id, shareId, format: [format] };
  return format === 'delta'
    ? { ...common, accessModes: ['url'] }
    : { ...common, accessModes: ['dir'], location };
}

function shareFrom(row: Record<string, unknown>): Share & { id: string } {
  return { id: String(row.id), name: String(row.name), ...JSON.parse(String(row.details)) };
}

function conflict(kind: string): never {
  throw new SharingError(409, 'RESOURCE_ALREADY_EXISTS', kind + ' already exists');
}

export function names(table: TableName): TableName {
  return {
    share: objectName(table.share, 'share'),
    schema: objectName(table.schema, 'schema'),
    name: objectName(table.name, 'table'),
  };
}

export class Catalog {
  readonly #db: DatabaseSync;
  constructor(
    path: string,
    readonly now: () => number,
  ) {
    this.#db = new DatabaseSync(path);
    this.#db.exec(`
      PRAGMA foreign_keys = ON;
      PRAGMA busy_timeout = 5000;
      CREATE TABLE IF NOT EXISTS shares (
        id TEXT PRIMARY KEY, name TEXT UNIQUE NOT NULL, details TEXT NOT NULL
      ) STRICT;
      CREATE TABLE IF NOT EXISTS recipients (
        name TEXT PRIMARY KEY, keyId TEXT NOT NULL UNIQUE, digest TEXT NOT NULL UNIQUE, expires INTEGER
      ) STRICT;
      CREATE TABLE IF NOT EXISTS grants (
        id TEXT PRIMARY KEY, shareId TEXT NOT NULL REFERENCES shares(id) ON DELETE CASCADE,
        recipient TEXT NOT NULL REFERENCES recipients(name) ON DELETE CASCADE, UNIQUE (shareId,recipient)
      ) STRICT;
      CREATE TABLE IF NOT EXISTS tables (
        id TEXT PRIMARY KEY, shareId TEXT NOT NULL REFERENCES shares(id) ON DELETE CASCADE,
        schema TEXT NOT NULL, name TEXT NOT NULL, format TEXT NOT NULL, location TEXT NOT NULL,
        history INTEGER NOT NULL, sourceId TEXT NOT NULL, UNIQUE (shareId,schema,name)
      ) STRICT;
    `);
  }
  close() {
    this.#db.close();
  }
  createShare(raw: string, { displayName, comment, properties }: ShareDetails = {}): Share {
    const name = objectName(raw, 'share');
    if (displayName !== undefined && (typeof displayName !== 'string' || displayName.length > 255))
      invalid('Invalid display name');
    if (comment !== undefined && (typeof comment !== 'string' || comment.length > 65536))
      invalid('Invalid comment');
    if (
      properties !== undefined &&
      (!isRecord(properties) ||
        Object.keys(properties).length > 50 ||
        Object.entries(properties).some(
          ([key, value]) => key.length > 255 || typeof value !== 'string' || value.length > 1000,
        ))
    )
      invalid('Invalid share properties');
    const id = randomUUID();
    const details = JSON.stringify({ displayName, comment, properties });
    if (
      !this.#db
        .prepare('INSERT INTO shares VALUES(?,?,?) ON CONFLICT(name) DO NOTHING')
        .run(id, name, details).changes
    )
      conflict('Share');
    return shareFrom({ name, id, details });
  }
  dropShare(name: string) {
    if (!this.#db.prepare('DELETE FROM shares WHERE name=?').run(objectName(name, 'share')).changes)
      missing('Share');
  }
  shares(recipient?: Recipient, { after, limit }: ListWindow = { limit: -1 }): Share[] {
    const rows = recipient
      ? this.#db
          .prepare(
            `SELECT s.* FROM shares s WHERE s.name>? AND EXISTS
              (SELECT 1 FROM grants g WHERE g.shareId=s.id AND g.recipient=?)
              ORDER BY s.name LIMIT ?`,
          )
          .all(after?.name ?? '', recipient.name, limit)
      : this.#db.prepare('SELECT * FROM shares ORDER BY name').all();
    return rows.map(shareFrom);
  }
  shareId(name: string): string {
    const row = this.#db.prepare('SELECT id FROM shares WHERE name=?').get(objectName(name, 'share'));
    if (!row) missing('Share');
    return String(row.id);
  }
  issue(raw: string, expiresAt: Date | undefined, rotate: boolean): RecipientToken {
    const name = objectName(raw, 'recipient');
    let expires = expiresAt?.getTime() ?? null;
    if (expires !== null && (!Number.isSafeInteger(expires) || expires <= this.now()))
      invalid('Choose an expiration in the future');
    const bearerToken = randomBytes(32).toString('base64url');
    const values = [randomUUID(), digest(bearerToken), expires, name] as const;
    if (rotate) {
      const record = this.#db
        .prepare(
          `
        UPDATE recipients SET keyId=?,digest=?,expires=coalesce(?,expires)
        WHERE name=? RETURNING expires
      `,
        )
        .get(...values);
      if (!record) missing('Recipient');
      expires = record.expires === null ? null : Number(record.expires);
    } else if (
      !this.#db
        .prepare(
          'INSERT INTO recipients(keyId,digest,expires,name) VALUES(?,?,?,?) ON CONFLICT(name) DO NOTHING',
        )
        .run(...values).changes
    )
      conflict('Recipient');
    return {
      name,
      bearerToken,
      ...(expires !== null && { expirationTime: new Date(expires).toISOString() }),
    };
  }
  dropRecipient(name: string) {
    if (!this.#db.prepare('DELETE FROM recipients WHERE name=?').run(objectName(name, 'recipient')).changes)
      missing('Recipient');
  }
  recipients() {
    return this.#db
      .prepare('SELECT name,expires FROM recipients ORDER BY name')
      .all()
      .map(({ name, expires }) => ({
        name: String(name),
        ...(expires !== null && { expirationTime: new Date(Number(expires)).toISOString() }),
      }));
  }
  authenticate(header: string | undefined): Recipient {
    const token = header?.match(/^Bearer +([^\s]+)$/i)?.[1];
    if (!token) unauthorized();
    const record = this.#db
      .prepare('SELECT name,keyId,expires FROM recipients WHERE digest=? AND (expires IS NULL OR expires>?)')
      .get(digest(token), this.now());
    if (!record) unauthorized();
    return {
      name: String(record.name),
      keyId: String(record.keyId),
      expires: record.expires as number | null,
    };
  }
  grant(share: string, recipient: string) {
    const name = objectName(recipient, 'recipient');
    const result = this.#db
      .prepare(
        `INSERT INTO grants SELECT ?,?,name FROM recipients WHERE name=?
      ON CONFLICT(shareId,recipient) DO UPDATE SET recipient=excluded.recipient`,
      )
      .run(randomUUID(), this.shareId(share), name);
    if (!result.changes) missing('Recipient');
  }
  revoke(share: string, recipient: string) {
    return (
      this.#db
        .prepare('DELETE FROM grants WHERE shareId=? AND recipient=?')
        .run(this.shareId(share), objectName(recipient, 'recipient')).changes !== 0
    );
  }
  grants() {
    return this.#db
      .prepare(
        'SELECT s.name AS share, recipient FROM grants g JOIN shares s ON s.id=g.shareId ORDER BY share,recipient',
      )
      .all()
      .map((row) => ({ share: String(row.share), recipient: String(row.recipient) }));
  }
  requireShare(raw: string, recipient: Recipient): Grant {
    const row = this.#db
      .prepare(
        `SELECT s.*,g.id AS grantId FROM shares s JOIN grants g ON g.shareId=s.id
      WHERE s.name=? AND g.recipient=?`,
      )
      .get(objectName(raw, 'share'), recipient.name);
    if (!row) missing('Share');
    return { ...shareFrom(row), grantId: String(row.grantId) };
  }
  add(table: TableRegistration, shareId: string, sourceId: string) {
    const { share, schema, name } = names(table);
    const id = randomUUID();
    const { format, location } = table;
    const history = Number(format === 'iceberg' || table.history === true);
    if (
      !this.#db
        .prepare('INSERT INTO tables VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(shareId,schema,name) DO NOTHING')
        .run(id, shareId, schema, name, format, location, history, sourceId).changes
    )
      conflict('Table');
    return describe({ id, shareId, share, schema, name, format, location, history, sourceId });
  }
  remove(table: TableName) {
    const { share, schema, name } = names(table);
    if (
      !this.#db
        .prepare('DELETE FROM tables WHERE shareId=? AND schema=? AND name=?')
        .run(this.shareId(share), schema, name).changes
    )
      missing('Table');
  }
  table(shareId: string, schema: string, name: string): TableRecord {
    const row = this.#db
      .prepare(
        `
      SELECT t.*,s.name AS share FROM tables t JOIN shares s ON s.id=t.shareId
      WHERE t.shareId=? AND t.schema=? AND t.name=?
    `,
      )
      .get(shareId, objectName(schema, 'schema'), objectName(name, 'table'));
    if (!row) missing('Table');
    return row as unknown as TableRecord;
  }
  hasSchema(shareId: string, schema: string) {
    return !!this.#db
      .prepare('SELECT 1 FROM tables WHERE shareId=? AND schema=? LIMIT 1')
      .get(shareId, schema);
  }
  schemas(share: Grant, { after, limit }: ListWindow) {
    return this.#db
      .prepare('SELECT DISTINCT schema FROM tables WHERE shareId=? AND schema>? ORDER BY schema LIMIT ?')
      .all(share.id, after?.name ?? '', limit)
      .map(({ schema }) => ({ share: share.name, name: String(schema) }));
  }
  tables(
    shareId: string,
    { after, limit, schema, format }: ListWindow & { schema?: string; format?: TableFormat } = { limit: -1 },
  ): TableRecord[] {
    // Match the (shareId, schema, name) index and keep ordering in SQLite for Unicode names.
    const range = schema === undefined ? '(t.schema,t.name)>(?,?)' : 't.schema=? AND t.name>?';
    return this.#db
      .prepare(
        `SELECT t.*,s.name AS share FROM tables t JOIN shares s ON s.id=t.shareId
      WHERE t.shareId=? AND ${range} ${format ? 'AND t.format=?' : ''} ORDER BY t.schema,t.name LIMIT ?`,
      )
      .all(
        shareId,
        schema ?? after?.schema ?? '',
        after?.name ?? '',
        ...(format ? [format] : []),
        limit,
      ) as unknown as TableRecord[];
  }
  // Every delegated read checks the original grant, credential generation and table registration.
  active(keyId: string, grantId: string, tableId: string): TableRecord {
    const row = this.#db
      .prepare(
        `SELECT t.*,s.name AS share FROM tables t JOIN shares s ON s.id=t.shareId
      JOIN grants g ON g.shareId=t.shareId JOIN recipients r ON r.name=g.recipient
      WHERE r.keyId=? AND g.id=? AND t.id=? AND (r.expires IS NULL OR r.expires>?)`,
      )
      .get(keyId, grantId, tableId, this.now());
    if (!row) unauthorized();
    return row as unknown as TableRecord;
  }
}
