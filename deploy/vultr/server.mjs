import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';

const api = 'https://api.vultr.com/v2';
const region = 'ord';
const planId = 'vc2-2c-4gb';
const osId = 2284;
const userData = (await readFile(new URL('./startup.sh', import.meta.url))).toString('base64');
const assets = new Map(await Promise.all([
  ['/', 'text/html; charset=utf-8', 'index.html'],
  ['/deploy.js', 'text/javascript; charset=utf-8', 'deploy.js'],
  ['/style.css', 'text/css; charset=utf-8', 'style.css'],
].map(async ([path, type, file]) => [path, [type, await readFile(new URL(`./public/${file}`, import.meta.url))]])));

const headers = {
  'Cache-Control': 'no-store',
  'Content-Security-Policy': "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; frame-ancestors 'none'; form-action 'none'; base-uri 'none'",
  'Referrer-Policy': 'no-referrer',
  'X-Content-Type-Options': 'nosniff',
};

class RequestError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

function reply(response, status, value, type = 'application/json; charset=utf-8') {
  response.writeHead(status, { ...headers, 'Content-Type': type });
  response.end(Buffer.isBuffer(value) ? value : JSON.stringify(value));
}

async function readConfirmation(request) {
  let data = '';
  request.setEncoding('utf8');
  for await (const part of request) {
    data += part;
    if (Buffer.byteLength(data) > 1024) throw new RequestError(413, 'Request is too large.');
  }
  try {
    const body = JSON.parse(data);
    if (body?.confirmed !== true || typeof body.monthlyCost !== 'number' || typeof body.requestId !== 'string' ||
        !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(body.requestId)) throw new Error();
    return body;
  } catch {
    throw new RequestError(400, 'Confirm the current quote before deploying.');
  }
}

function referralBlock(referralUrl) {
  if (!referralUrl) return '';
  const url = URL.parse(referralUrl);
  if (url?.protocol !== 'https:' || url.port || url.username || url.password ||
      !['vultr.com', 'www.vultr.com', 'my.vultr.com', 'discover.vultr.com'].includes(url.hostname)) {
    throw new Error('VULTR_REFERRAL_URL must be an HTTPS Vultr link.');
  }
  const href = url.href.replaceAll('&', '&amp;').replaceAll('"', '&quot;');
  return `<p>New to Vultr? <a href="${href}" rel="sponsored noreferrer">Sign up with the Vultr referral link</a>, then return here with your API key. The maintainer may earn a referral reward.</p>`;
}

export function createDeployServer({ origin, referralUrl, fetchVultr = fetch }) {
  const attempts = new Map();
  const [pageType, page] = assets.get('/');
  const signupPage = Buffer.from(page.toString().replace('<!-- VULTR_REFERRAL_LINK -->', () => referralBlock(referralUrl)));

  async function quote() {
    const result = await fetchVultr(`${api}/plans?type=vc2&per_page=500`, {
      redirect: 'error', signal: AbortSignal.timeout(10000),
    });
    if (!result.ok) throw new RequestError(502, 'Vultr pricing is temporarily unavailable.');
    const { plans } = await result.json();
    const plan = plans.find(item => item.id === planId && item.deploy_ondemand && item.locations.includes(region));
    const monthlyCost = plan?.location_cost?.[region]?.monthly_cost ?? plan?.monthly_cost;
    if (!Number.isFinite(monthlyCost) || monthlyCost <= 0) {
      throw new RequestError(503, 'This Vultr plan is currently unavailable in Chicago.');
    }
    return { monthlyCost, vcpus: plan.vcpu_count, memoryMiB: plan.ram };
  }

  async function deploy(request, response) {
    if (request.headers.origin !== origin || request.headers['content-type']?.split(';')[0] !== 'application/json') {
      throw new RequestError(403, 'Submit the deployment from this page.');
    }
    const authorization = request.headers.authorization;
    if (!/^Bearer [!-~]{16,256}$/.test(authorization ?? '')) {
      throw new RequestError(401, 'Enter your Vultr API key.');
    }
    const { requestId, monthlyCost } = await readConfirmation(request);
    try {
      if ((await quote()).monthlyCost !== monthlyCost) {
        throw new RequestError(409, 'The price changed. Reload the page to review the new price.');
      }
    } catch (error) {
      if (error instanceof RequestError) throw error;
      throw new RequestError(502, 'Vultr pricing is unavailable. No instance creation was attempted.');
    }

    const now = Date.now();
    for (const [id, expiry] of attempts) if (expiry <= now) attempts.delete(id);
    if (attempts.has(requestId)) throw new RequestError(409, 'This deployment was already submitted. Check your Vultr console.');
    if (attempts.size >= 1024) throw new RequestError(503, 'The deploy service is busy. Try again later.');
    attempts.set(requestId, now + 10 * 60_000);
    const label = `latencyscalp-${requestId.slice(0, 12)}`;
    let result;
    try {
      result = await fetchVultr(`${api}/instances`, {
        method: 'POST', redirect: 'error', signal: AbortSignal.timeout(15000),
        headers: { Authorization: authorization, 'Content-Type': 'application/json' },
        body: JSON.stringify({ region, plan: planId, os_id: osId, label, user_data: userData, backups: 'disabled' }),
      });
      if (result.ok) {
        const { instance } = await result.json();
        if (typeof instance?.id !== 'string') throw new Error('Missing instance ID');
        return reply(response, 201, { id: instance.id, label });
      }
    } catch {
      return reply(response, 502, { message: `Check your Vultr console for ${label} before trying again.`, uncertain: true });
    }
    if (result.status >= 500 || result.status === 408) {
      return reply(response, 502, { message: `Check your Vultr console for ${label} before trying again.`, uncertain: true });
    }
    attempts.delete(requestId);
    const denied = result.status === 401 || result.status === 403;
    throw new RequestError(denied ? 403 : 422, denied
      ? 'Vultr denied access. Check your API key and the deploy host IP allowlist.'
      : 'Vultr rejected the request. Check your account billing, limits, and Chicago availability.');
  }

  return createServer(async (request, response) => {
    try {
      const { pathname } = new URL(request.url, origin);
      if (request.method === 'GET' && pathname === '/') return reply(response, 200, signupPage, pageType);
      if (request.method === 'GET' && assets.has(pathname)) {
        const [type, body] = assets.get(pathname);
        return reply(response, 200, body, type);
      }
      if (request.method === 'GET' && pathname === '/api/quote') return reply(response, 200, await quote());
      if (request.method === 'POST' && pathname === '/api/deploy') return await deploy(request, response);
      reply(response, 404, { message: 'Page not found.' });
    } catch (error) {
      const message = error instanceof RequestError ? error.message : 'The deploy service could not complete the request.';
      const status = error instanceof RequestError ? error.status : 502;
      if (!response.writableEnded && !response.headersSent) reply(response, status, { message });
    }
  });
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const port = Number(process.env.PORT || 8787);
  const local = `http://127.0.0.1:${port}`;
  const origin = new URL(process.env.DEPLOY_ORIGIN || local).origin;
  if (!origin.startsWith('https://') && origin !== local) throw new Error('DEPLOY_ORIGIN must use HTTPS.');
  const host = process.env.DEPLOY_BIND_HOST || '127.0.0.1';
  if (host !== '127.0.0.1' && !origin.startsWith('https://')) throw new Error('A public bind requires an HTTPS origin.');
  createDeployServer({ origin, referralUrl: process.env.VULTR_REFERRAL_URL })
    .listen(port, host, () => console.log(`Vultr deploy page listening on ${host}:${port}`));
}
