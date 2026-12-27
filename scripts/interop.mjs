import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { fixture, added } from '../test/fixture.mjs';

const context = await fixture();
try {
  await context.delta.append([added]);
  const path = join(context.root, 'recipient.share');
  await writeFile(path, JSON.stringify(context.profile), { mode: 0o600 });
  const child = spawn(
    process.env.PYTHON ?? 'python3',
    [fileURLToPath(new URL('./interop.py', import.meta.url)), path],
    { stdio: 'inherit' },
  );
  const [code] = await once(child, 'exit');
  if (code !== 0) throw new Error('Python interoperability check failed');
} finally {
  await context.close();
}
