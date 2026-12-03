import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { deploy } from './deploy.mjs';

function mockDeployment({
  answer = 'DEPLOY',
  prices = [25, 25],
  help = { status: 0, stdout: '--userdata-file' },
  result = { status: 0, stdout: '{"instance":{"id":"test-instance","default_password":"secret"}}' },
} = {}) {
  const orders = [];
  const messages = [];
  let quotes = 0;
  const options = {
    confirm: async () => answer,
    print: message => messages.push(message),
    cli: args => {
      if (args.includes('--help')) return help;
      orders.push(args);
      return result;
    },
    fetchVultr: async (url, request) => {
      assert.equal(new URL(url).origin, 'https://api.vultr.com');
      assert.equal(request.headers, undefined);
      const price = prices[quotes++];
      return {
        ok: true,
        json: async () => ({
          plans: [{
            id: 'vc2-2c-4gb',
            deploy_ondemand: price !== undefined,
            locations: ['ord'],
            monthly_cost: 30,
            location_cost: { ord: { monthly_cost: price } },
          }],
        }),
      };
    },
  };
  return { options, orders, messages, quoteCount: () => quotes };
}

test('quotes the Chicago price and sends one confirmed order with the bootstrap file', async () => {
  const { options, orders, messages, quoteCount } = mockDeployment();
  await deploy(options);

  assert.equal(quoteCount(), 2);
  assert.equal(orders.length, 1);
  const [order] = orders;
  assert.deepEqual(order.slice(0, 5), [
    'instance', 'create', '--region=ord', '--plan=vc2-2c-4gb', '--os=2284',
  ]);
  assert.match(order[5], /^--label=latencyscalp-[0-9a-f]{8}$/);
  assert.deepEqual(order.slice(6, 8), ['--auto-backup=false', '--userdata-file']);
  assert.equal(await readFile(order[8], 'utf8'), await readFile(new URL('./startup.sh', import.meta.url), 'utf8'));
  assert.equal(order[9], '--output=json');
  assert.match(messages.join('\n'), /\$25\.00 USD\/month/);
  assert.match(messages.join('\n'), /test-instance/);
  assert.doesNotMatch(messages.join('\n'), /secret/);
});

test('declining the confirmation never creates a VPS', async () => {
  const { options, orders, quoteCount } = mockDeployment({ answer: '' });
  await deploy(options);
  assert.equal(quoteCount(), 1);
  assert.equal(orders.length, 0);
});

test('a changed price or unavailable plan prevents VPS creation', async () => {
  const changed = mockDeployment({ prices: [25, 30] });
  await assert.rejects(deploy(changed.options), /price changed/);
  assert.equal(changed.orders.length, 0);

  const unavailable = mockDeployment({ prices: [] });
  await assert.rejects(deploy(unavailable.options), /unavailable in Chicago/);
  assert.equal(unavailable.orders.length, 0);
});

test('a missing or outdated CLI fails before querying the price', async () => {
  const missing = mockDeployment({ help: { error: { code: 'ENOENT' } } });
  await assert.rejects(deploy(missing.options), /add it to your PATH/);
  assert.equal(missing.quoteCount(), 0);

  const outdated = mockDeployment({ help: { status: 0, stdout: '--userdata' } });
  await assert.rejects(deploy(outdated.options), /recent Vultr CLI/);
  assert.equal(outdated.quoteCount(), 0);
});

test('an uncertain response identifies the order without printing credentials or retrying', async () => {
  const { options, orders } = mockDeployment({ result: { status: 1, stderr: 'secret' } });
  await assert.rejects(deploy(options), error => {
    assert.match(error.message, /Check your Vultr console for latencyscalp-[0-9a-f]{8}/);
    assert.doesNotMatch(error.message, /secret/);
    return true;
  });
  assert.equal(orders.length, 1);
});
