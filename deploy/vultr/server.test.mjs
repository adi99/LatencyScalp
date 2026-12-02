import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { createDeployServer } from './server.mjs';

const origin = 'https://deploy.example.test';
const authorization = 'Bearer sample-not-a-real-token';
const selection = { confirmed: true, monthlyCost: 20, requestId: '7d6558d0-6818-4df0-9145-fa9bd2fd7f54' };

async function service(t, { available = true, cost = 20, referralUrl, create = () => Response.json({ instance: { id: 'test-instance' } }) } = {}) {
  const calls = [];
  const server = createDeployServer({ origin, referralUrl, fetchVultr: async (url, options) => {
    calls.push({ url, options });
    if (url.endsWith('/instances')) return create();
    return Response.json({ plans: [{ id: 'vc2-2c-4gb', locations: available ? ['ord'] : ['ewr'],
      deploy_ondemand: true, monthly_cost: 30, location_cost: { ord: { monthly_cost: cost } }, vcpu_count: 2, ram: 4096 }] });
  } });
  server.listen(0, '127.0.0.1');
  t.after(() => new Promise(resolve => server.close(resolve)));
  await once(server, 'listening');
  const base = `http://127.0.0.1:${server.address().port}`;
  return { calls, base, submit: (body = selection, headers = {}) => fetch(`${base}/api/deploy`, {
    method: 'POST', headers: { origin, authorization, 'content-type': 'application/json', ...headers }, body: JSON.stringify(body),
  }) };
}

test('quotes Chicago, provisions the fixed plan and forwards the startup script once', async t => {
  const { calls, base, submit } = await service(t);
  const html = await fetch(base);
  const page = await html.text();
  assert.match(page, /Deploy to Chicago/);
  assert.doesNotMatch(page, /Sign up with the Vultr referral link/);
  assert.match(html.headers.get('content-security-policy'), /form-action 'none'/);
  assert.deepEqual(await (await fetch(`${base}/api/quote`)).json(), { monthlyCost: 20, vcpus: 2, memoryMiB: 4096 });
  const responses = await Promise.all([submit({ ...selection, region: 'ewr', plan: 'ignore' }), submit()]);
  assert.deepEqual(responses.map(response => response.status).sort(), [201, 409]);
  assert.deepEqual(await responses.find(response => response.status === 201).json(), {
    id: 'test-instance', label: 'latencyscalp-7d6558d0-681',
  });
  const writes = calls.filter(call => call.url === 'https://api.vultr.com/v2/instances');
  assert.equal(writes.length, 1);
  const { headers, body, redirect } = writes[0].options;
  assert.equal(headers.Authorization, authorization);
  assert.equal(redirect, 'error');
  const { user_data, ...instance } = JSON.parse(body);
  assert.deepEqual(instance, { region: 'ord', plan: 'vc2-2c-4gb', os_id: 2284, backups: 'disabled', label: 'latencyscalp-7d6558d0-681' });
  assert.deepEqual(Buffer.from(user_data, 'base64'), await readFile(new URL('./startup.sh', import.meta.url)));
});

test('discloses the configured signup link and rejects lookalike domains', async t => {
  const { base } = await service(t, { referralUrl: 'https://www.vultr.com/?ref=example&campaign=example' });
  const page = await (await fetch(base)).text();
  assert.match(page, /href="https:\/\/www\.vultr\.com\/\?ref=example&amp;campaign=example" rel="sponsored noreferrer"/);
  assert.match(page, /The maintainer may earn a referral reward/);
  assert.throws(() => createDeployServer({ origin, referralUrl: 'https://www.vultr.com.example.test/' }), /HTTPS Vultr link/);
});

test('blocks cross-origin requests, missing consent and price changes before provisioning', async t => {
  const { calls, submit } = await service(t, { cost: 25 });
  assert.equal((await submit(selection, { origin: 'https://unrelated.example' })).status, 403);
  assert.equal((await submit({ ...selection, confirmed: false })).status, 400);
  assert.equal((await submit({ ...selection, requestId: [selection.requestId] })).status, 400);
  assert.equal((await submit()).status, 409);
  assert.equal(calls.length, 1);
  assert.ok(calls[0].url.includes('/plans?'));
});

test('unavailable plans and uncertain provisioning cannot cause automatic retries', async t => {
  const unavailable = await service(t, { available: false });
  assert.equal((await unavailable.submit()).status, 503);
  const { calls, submit } = await service(t, { create: () => { throw new Error(authorization); } });
  const response = await submit();
  assert.equal(response.status, 502);
  const result = await response.json();
  assert.equal(result.uncertain, true);
  assert.doesNotMatch(result.message, /sample-not-a-real-token/);
  assert.equal((await submit()).status, 409);
  assert.equal(calls.filter(call => call.url.endsWith('/instances')).length, 1);
});
