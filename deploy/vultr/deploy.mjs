import { spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { access } from 'node:fs/promises';
import { createInterface } from 'node:readline/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';

const region = 'ord';
const planId = 'vc2-2c-4gb';
const startupScript = fileURLToPath(new URL('./startup.sh', import.meta.url));

function runCli(args, timeout) {
  return spawnSync('vultr-cli', args, { encoding: 'utf8', timeout, windowsHide: true });
}

async function quote(fetchVultr) {
  // The public plan response includes regional price overrides omitted by the CLI printer.
  try {
    const response = await fetchVultr('https://api.vultr.com/v2/plans?type=vc2&per_page=500', {
      signal: AbortSignal.timeout(10000), redirect: 'error',
    });
    if (!response.ok) throw new Error();
    const { plans } = await response.json();
    const plan = plans.find(item => item.id === planId && item.deploy_ondemand && item.locations.includes(region));
    const monthlyCost = plan?.location_cost?.[region]?.monthly_cost ?? plan?.monthly_cost;
    if (Number.isFinite(monthlyCost) && monthlyCost > 0) return monthlyCost;
  } catch {
    throw new Error('Could not read the current Vultr price. Try again later.');
  }
  throw new Error('This plan is currently unavailable in Chicago.');
}

export async function deploy({ confirm, print = console.log, cli = runCli, fetchVultr = fetch }) {
  const help = cli(['instance', 'create', '--help'], 10000);
  if (help.error?.code === 'ENOENT') throw new Error('Install Vultr CLI and add it to your PATH.');
  if (help.error || help.status !== 0 || !help.stdout.includes('--userdata-file')) {
    throw new Error('Install a recent Vultr CLI with support for instance create --userdata-file.');
  }
  await access(startupScript);

  const monthlyCost = await quote(fetchVultr);
  print(`Chicago · Ubuntu 24.04 x64 · 2 vCPU · 4 GB RAM · $${monthlyCost.toFixed(2)} USD/month base price`);
  if ((await confirm('Type DEPLOY to create one billable VPS on your Vultr account: ')).trim() !== 'DEPLOY') {
    print('Deployment canceled.');
    return;
  }
  if (await quote(fetchVultr) !== monthlyCost) throw new Error('The price changed. Run the launcher again to review it.');

  const label = `latencyscalp-${randomBytes(4).toString('hex')}`;
  print(`Submitting ${label} to Vultr…`);
  const result = cli([
    'instance', 'create', `--region=${region}`, `--plan=${planId}`, '--os=2284',
    `--label=${label}`, '--auto-backup=false', '--userdata-file', startupScript, '--output=json',
  ], 60000);

  if (result.status === 0 && !result.error) {
    let id;
    try { id = JSON.parse(result.stdout).instance?.id; } catch { /* Report the uncertain result below. */ }
    if (typeof id === 'string' && /^[a-zA-Z0-9-]+$/.test(id)) {
      print(`Vultr accepted ${label} (instance ${id}).`);
      print('In https://my.vultr.com/, open View Console for this instance to find the dashboard URL and setup code after first boot.');
      return;
    }
  }

  // CLI output can include a root password. Report only the instance label and known errors.
  if (/api key|unauthorized|forbidden|\b401\b|\b403\b/i.test(result.stderr ?? '')) {
    throw new Error('Vultr CLI could not authenticate. Check your CLI API key and Vultr IP allowlist.');
  }
  throw new Error(`Could not confirm the request. Check your Vultr console for ${label} before trying again.`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    await deploy({ confirm: async prompt => {
      const terminal = createInterface({ input: process.stdin, output: process.stdout });
      try { return await terminal.question(prompt); } finally { terminal.close(); }
    } });
  } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
}
