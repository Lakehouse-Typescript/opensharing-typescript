#!/usr/bin/env node
import { createRequire } from 'node:module';
import { open, readFile, unlink } from 'node:fs/promises';
import { parseArgs } from 'node:util';
import { SharingClient } from './client.js';
import { connectIceberg } from './iceberg-client.js';
import { createProfile, endpointUrl, invalid, parseProfile } from './protocol.js';
import { SharingProvider } from './provider.js';

const usage = `Usage: opensharing <command> [--db sharing.sqlite]

  serve [--port 8080] [--host 127.0.0.1] [--endpoint URL] [--origin URL ...]
  share NAME
  add SHARE SCHEMA TABLE delta|iceberg DIRECTORY [--history]
  remove SHARE SCHEMA TABLE
  recipient NAME --endpoint URL --profile FILE [--expires ISO_TIME]
  rotate NAME --endpoint URL --profile FILE [--expires ISO_TIME]
  grant SHARE RECIPIENT
  revoke SHARE RECIPIENT
  drop-recipient NAME
  drop-share NAME
  inspect

  -h, --help  Show this help
  --version   Print the installed version when used alone

Recipient commands
  list --profile FILE [SHARE]
  read --profile FILE SHARE SCHEMA TABLE [--version NUMBER]

Example:
  opensharing read --profile profile.json demo sales orders --version 0
`;

function print(value: unknown) {
  console.log(JSON.stringify(value, (_key, item) => (typeof item === 'bigint' ? item.toString() : item)));
}
function required(value: string | undefined, name: string) {
  if (!value) invalid('Supply ' + name);
  return value;
}
function number(value: string, label: string) {
  if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value)))
    invalid('Expected an integer for ' + label);
  return Number(value);
}

async function main() {
  if (process.argv.length === 3 && process.argv[2] === '--version')
    return console.log(createRequire(import.meta.url)('../package.json').version);
  const { values, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' },
      db: { type: 'string', default: 'sharing.sqlite' },
      port: { type: 'string', default: '8080' },
      host: { type: 'string', default: '127.0.0.1' },
      endpoint: { type: 'string' },
      origin: { type: 'string', multiple: true },
      history: { type: 'boolean' },
      profile: { type: 'string' },
      expires: { type: 'string' },
      version: { type: 'string' },
    },
  });
  const [command, first, second, third, format, directory] = positionals;
  if (values.help || !command) {
    console.log(usage);
    return;
  }
  function count(n: number) {
    if (positionals.length !== n + 1) invalid('Check arguments with opensharing --help');
  }
  const table = () => ({
    share: required(first, 'share'),
    schema: required(second, 'schema'),
    name: required(third, 'table'),
  });
  if (command === 'list' || command === 'read') {
    const profile = parseProfile(await readFile(required(values.profile, '--profile'), 'utf8'));
    const client = new SharingClient(profile);
    if (command === 'list') {
      count(first ? 1 : 0);
      for await (const item of first ? client.tables(first) : client.shares()) print(item);
      return;
    }
    count(3);
    const ref = table();
    const info = await client.getTable(ref);
    if (info.format?.includes('iceberg') && !info.format.includes('delta')) {
      if (values.version !== undefined) invalid('--version selects a Delta commit');
      const catalog = await connectIceberg(profile, ref.share, {
        storage: info.location?.startsWith('file:') ? 'provider' : 'cloud',
      });
      for await (const row of catalog.scan({ namespace: [ref.schema], name: ref.name })) print(row);
    } else {
      for await (const row of client.scan(
        ref,
        values.version === undefined ? {} : { version: number(values.version, 'version') },
      ))
        print(row);
    }
    return;
  }
  const provider = new SharingProvider({ database: values.db, allowedOrigins: values.origin ?? [] });
  try {
    switch (command) {
      case 'serve': {
        count(0);
        const server = await provider.listen({
          host: values.host,
          port: number(values.port, 'port'),
          ...(values.endpoint && { endpoint: values.endpoint }),
        });
        console.log(server.endpoint);
        await new Promise<void>((done) => {
          process.once('SIGTERM', done);
          process.once('SIGINT', done);
        });
        await server.close();
        return;
      }
      case 'share':
        count(1);
        print(provider.createShare(required(first, 'share')));
        return;
      case 'drop-share':
        count(1);
        provider.dropShare(required(first, 'share'));
        return;
      case 'drop-recipient':
        count(1);
        provider.dropRecipient(required(first, 'recipient'));
        return;
      case 'add': {
        count(5);
        if (format !== 'delta' && format !== 'iceberg') invalid('Choose delta or iceberg');
        print(
          await provider.addTable({
            ...table(),
            format,
            location: required(directory, 'table directory'),
            ...(values.history && { history: true }),
          }),
        );
        return;
      }
      case 'remove':
        count(3);
        provider.removeTable(table());
        return;
      case 'recipient':
      case 'rotate': {
        count(1);
        const name = required(first, 'recipient');
        const endpoint = endpointUrl(required(values.endpoint, '--endpoint'));
        const path = required(values.profile, '--profile');
        const expires = values.expires === undefined ? undefined : new Date(values.expires);
        // Reserve a new private file before rotating the active credential.
        const output = await open(path, 'wx', 0o600);
        try {
          const token =
            command === 'rotate'
              ? provider.rotateRecipient(name, expires)
              : provider.createRecipient(name, expires);
          await output.writeFile(JSON.stringify(createProfile(endpoint, token), null, 2) + '\n');
        } catch (error) {
          await unlink(path).catch(() => {});
          throw error;
        } finally {
          await output.close();
        }
        console.log('Wrote ' + path);
        return;
      }
      case 'grant':
      case 'revoke': {
        count(2);
        provider[command](required(first, 'share'), required(second, 'recipient'));
        return;
      }
      case 'inspect': {
        count(0);
        print({
          shares: provider.listShares().map((s) => ({ ...s, tables: provider.listTables(s.name) })),
          recipients: provider.listRecipients(),
          grants: provider.listGrants(),
        });
        return;
      }
      default:
        invalid('Unknown command. Run opensharing --help');
    }
  } finally {
    provider.close();
  }
}

main().catch((error: unknown) => {
  if (error instanceof Error && 'code' in error && error.code === 'ERR_PARSE_ARGS_UNKNOWN_OPTION') {
    const message = error.message.split('. To specify a positional argument')[0];
    console.error(`opensharing: ${message}\nRun opensharing --help for usage.`);
  } else {
    console.error(error instanceof Error ? error.message : 'Command failed');
  }
  process.exitCode = 1;
});
