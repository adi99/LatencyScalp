# Vultr deploy page

The deploy page creates one Chicago Cloud Compute VPS per confirmed request. It displays Vultr's current base price for the 2 vCPU, 4 GB plan, provisions Ubuntu 24.04 x64, and passes [`startup.sh`](startup.sh) as first-boot user data. Vultr bills the account backing the API key. The startup script installs the dashboard and leaves the trading engine stopped. In Vultr, open **View Console** for the new instance to find the dashboard URL and setup code.

## Run locally

From the repository root, with Node.js 22 or later:

```sh
node deploy/vultr/server.mjs
```

Open `http://127.0.0.1:8787`. Enter an API key for the Vultr account that will own the VPS. Allowlist your computer's public outbound IP in Vultr. A click on **Deploy to Chicago** after confirmation creates a billable instance. Use the Vultr Console to check setup progress. [Vultr API access control](https://docs.vultr.com/platform/other/api/manage-api-access-control)

## Publish a GitHub README button

### Use a free sslip.io hostname

Copy this checkout to a Linux host with a fixed public IPv4, Python 3, Docker, and Docker Compose. Allow inbound TCP ports 80 and 443. Those ports must be available for this Compose stack.

```sh
bash deploy/vultr/start-https.sh YOUR_PUBLIC_IPV4
```

The script prints `https://<ip-with-dashes>.sslip.io`. It uses the same hostname for the deploy form and Caddy. Caddy requests and renews the HTTPS certificate, and Docker keeps both services running after a reboot. Verify the printed URL in a browser before sharing it. If certificate issuance fails, check that the host is reachable on ports 80 and 443 and inspect `docker compose -f deploy/vultr/compose.https.yml logs proxy` with `DEPLOY_HOSTNAME` set to the printed hostname. [Caddy HTTPS requirements](https://caddyserver.com/docs/automatic-https)

### Use an existing HTTPS proxy

If a proxy already owns ports 80 and 443, give the deploy service its own hostname on that proxy. Set `DEPLOY_ORIGIN` to the full public HTTPS origin and forward that hostname to the Node service, listening at `127.0.0.1:8787` by default. Run Node under a service manager.

```sh
DEPLOY_ORIGIN=https://deploy.example.com node deploy/vultr/server.mjs
```

### Link the badge

Tell visitors the host's outbound IP so they can allowlist it. The service forwards each visitor's token to Vultr for the provisioning request. It does not store the token. Keep request headers and bodies out of proxy logs and telemetry, since a Vultr API key grants access to the user's account. [Vultr API key permissions](https://docs.vultr.com/support/platform/api/can-i-scope-api-keys-to-specific-products)

Once the page loads over HTTPS and shows Vultr's price, set the root README's `vultr-deploy` link reference to the verified URL and change the badge label from **Deploy Setup** to **Deploy**. Visitors review the price and confirm the charge on that page.

### Use your Vultr referral link

Copy your referral signup URL from your Vultr account and export it before starting the deploy page. For Docker Compose, run the same launcher again to apply the change.

```sh
export VULTR_REFERRAL_URL='YOUR_VULTR_REFERRAL_URL'
bash deploy/vultr/start-https.sh YOUR_PUBLIC_IPV4
```

The deploy page displays a disclosed **Sign up with the Vultr referral link** link before the API-key form. New users sign up through it and return with their API key. Vultr determines referral eligibility based on account signup and qualifying usage. Existing users can use their current API key. [Vultr referral program](https://docs.vultr.com/public/doc-assets/pdfs/collection_item/platform-glossary.pdf#page=20)

## Verification

Run `node --test deploy/vultr/server.test.mjs` from the repository root. The tests use a local HTTP server and mock Vultr responses. They create no Vultr resources.
