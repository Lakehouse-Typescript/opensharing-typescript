import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { copyFile, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const cwd = await mkdtemp(join(tmpdir(), 'opensharing-consumer-'));
const run = (bin, ...args) => execFileSync(bin, args, { cwd, encoding: 'utf8' });
try {
  const file = execFileSync('npm', ['pack', '--silent', '--pack-destination', cwd], { encoding: 'utf8' })
    .trim()
    .split('\n')
    .at(-1);
  await writeFile(join(cwd, 'package.json'), JSON.stringify({ private: true, type: 'module' }));
  run('npm', 'install', '--no-fund', '--no-audit', './' + file, 'typescript', '@types/node');
  await copyFile('test/consumer.mts', join(cwd, 'consumer.mts'));
  run(
    join(cwd, 'node_modules/.bin/tsc'),
    '--strict',
    '--module',
    'nodenext',
    '--target',
    'es2023',
    '--types',
    'node',
    'consumer.mts',
  );
  run(process.execPath, 'consumer.mjs');
  assert.match(run(join(cwd, 'node_modules/.bin/opensharing'), '--help'), /opensharing/);
  assert.match(
    run(process.execPath, 'node_modules/opensharing-typescript/examples/orders.mjs'),
    /Access revoked/,
  );
  console.log('Clean installation, TypeScript consumer, CLI and example passed');
} finally {
  await rm(cwd, { recursive: true, force: true });
}
