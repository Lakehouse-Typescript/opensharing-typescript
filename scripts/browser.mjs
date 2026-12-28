import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { build } from 'esbuild';
import { chromium } from 'playwright-core';
import { fixture, added } from '../test/fixture.mjs';

const bundle = await build({
  stdin: {
    contents: `
import { SharingClient } from 'opensharing-typescript/client';
import { connectIceberg } from 'opensharing-typescript/iceberg';
globalThis.consume = async (profile) => {
  const client=new SharingClient(profile);
  const orders={share:'store',schema:'sales',name:'orders'};
  const rows=await client.read(orders,{maxFiles:1});
  const changes=await Array.fromAsync(client.changes(orders,{startingVersion:0,maxFiles:1}));
  const catalog=await connectIceberg(profile,'store');
  const stock=await Array.fromAsync(catalog.scan({namespace:['sales'],name:'stock'}));
  return [(await client.listShares()).items[0].name,rows.map(row=>Number(row.id)).sort(),
    changes.map(row=>[Number(row._commit_version),Number(row.id),row.region]).sort(),stock[0].units];
}`,
    resolveDir: process.cwd(),
  },
  bundle: true,
  platform: 'browser',
  write: false,
  format: 'esm',
});
const web = createServer((req, res) => {
  if (req.url === '/client.js') {
    res.setHeader('Content-Type', 'text/javascript');
    res.end(bundle.outputFiles[0].contents);
  } else res.end('<!doctype html><script type="module" src="/client.js"></script>');
});
web.listen(0, '127.0.0.1');
await once(web, 'listening');
const origin = 'http://127.0.0.1:' + web.address().port;
let context, browser;
try {
  context = await fixture({ allowedOrigins: [origin] });
  await context.delta.append([added]);
  browser = await chromium.launch({ executablePath: process.env.CHROME_PATH ?? '/usr/bin/google-chrome' });
  const page = await browser.newPage();
  page.on('pageerror', (error) => console.error(error.message));
  page.on('console', (msg) => {
    if (msg.type() === 'error') console.error(msg.text());
  });
  await page.goto(origin);
  const rows = await page.evaluate((profile) => globalThis.consume(profile), context.profile);
  assert.deepEqual(rows, [
    'store',
    [1, 2, 3],
    [
      [0, 1, 'EU'],
      [0, 2, 'US'],
      [1, 3, 'EU'],
    ],
    10,
  ]);
  console.log('Chromium passed cross-origin discovery, Delta snapshot and change reads, and an Iceberg scan');
} finally {
  await browser?.close();
  await context?.close();
  web.close();
}
