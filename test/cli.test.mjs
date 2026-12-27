import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { readFile, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { setup } from './fixture.mjs';

test('CLI manages persistent shares while serving both formats and revokes a live profile', async (t) => {
  const { root, deltaPath, icePath } = await setup(t);
  const bin = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
  const command = (...args) =>
    execFileSync(process.execPath, [bin, ...args], { cwd: root, encoding: 'utf8', stdio: 'pipe' }).trim();
  command('share', 'demo');
  command('add', 'demo', 'sales', 'orders', 'delta', deltaPath, '--history');
  command('add', 'demo', 'sales', 'stock', 'iceberg', icePath);
  const child = spawn(process.execPath, [bin, 'serve', '--port', '0'], {
    cwd: root,
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  const done = once(child, 'exit');
  try {
    const lines = createInterface({ input: child.stdout });
    const [endpoint] = await once(lines, 'line', { signal: AbortSignal.timeout(10000) });
    assert.match(endpoint, /^http:\/\/127.0.0.1:\d+\/open-sharing$/);
    const file = join(root, 'first.share');
    const issue = ['buyer', '--endpoint', endpoint, '--profile'];
    command('recipient', ...issue, file);
    const profile = JSON.parse(await readFile(file, 'utf8'));
    assert.equal((await stat(file)).mode & 0o777, 0o600);
    assert.equal(command('list', '--profile', file), '');
    command('grant', 'demo', 'buyer');
    assert.equal(JSON.parse(command('list', '--profile', file)).name, 'demo');
    assert.equal(command('list', 'demo', '--profile', file).split('\n').length, 2);
    assert.equal(
      command('read', 'demo', 'sales', 'orders', '--profile', file, '--version', '0').split('\n').length,
      2,
    );
    assert.equal(JSON.parse(command('read', 'demo', 'sales', 'stock', '--profile', file)).units, 10);
    assert.equal(command('inspect').includes(profile.bearerToken), false);
    assert.throws(() => command('rotate', ...issue, file));
    assert.equal(JSON.parse(command('list', '--profile', file)).name, 'demo');
    command('rotate', ...issue, 'second.share');
    assert.throws(() => command('list', '--profile', file));
    command('revoke', 'demo', 'buyer');
    assert.equal(command('list', '--profile', 'second.share'), '');
    command('remove', 'demo', 'sales', 'orders');
    command('drop-share', 'demo');
    command('drop-recipient', 'buyer');
    assert.deepEqual(JSON.parse(command('inspect')), { shares: [], recipients: [], grants: [] });
  } finally {
    child.kill('SIGTERM');
    assert.equal((await done)[0], 0);
  }
});
