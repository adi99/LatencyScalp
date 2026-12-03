# Deploy to Vultr Chicago

The launcher uses your local Vultr CLI to order a Chicago Cloud Compute VPS with Ubuntu 24.04 x64, 2 vCPU, and 4 GB RAM. It shows Vultr's current base price and requires you to type `DEPLOY` before ordering. The account associated with your CLI credentials pays for the VPS.

## Set up once

1. [Sign up for Vultr](https://www.vultr.com/register/) and add a payment method. If you have a referral signup link, use it when creating the account.
2. Install [Node.js 22 or later](https://nodejs.org/en/download) and a recent [Vultr CLI](https://github.com/vultr/vultr-cli/releases) that supports `instance create --userdata-file`. Make both commands available on your `PATH`.
3. [Enable Vultr API access](https://docs.vultr.com/platform/other/api/enable-user-api-access). Configure your key locally through the CLI's `api-key` field in `~/.vultr-cli.yaml`, or set `VULTR_API_KEY` and run the launcher from that same terminal. If Vultr restricts the key by IP, allowlist your computer's public outbound IP. Check your credentials with `vultr-cli instance list`. [CLI authentication](https://github.com/vultr/vultr-cli#authentication) · [Vultr IP access control](https://docs.vultr.com/platform/other/api/manage-api-access-control)

## Open the launcher

Clone the repository and keep the files in `deploy/vultr` together.

| Platform | Launcher |
| --- | --- |
| Windows | Double-click [Deploy-LatencyScalp.cmd](Deploy-LatencyScalp.cmd) in File Explorer. |
| macOS | Double-click [Deploy-LatencyScalp.command](Deploy-LatencyScalp.command) in Finder. |
| Linux | Open [Deploy-LatencyScalp.desktop](Deploy-LatencyScalp.desktop) in your file manager. Your desktop may ask you to trust the shortcut. |

You can also run `node deploy/vultr/deploy.mjs` from the repository root on any of these platforms. This is useful if you installed the CLI or configured the key in a terminal session.

Review the quote and type `DEPLOY` to create the VPS. The launcher prints the instance ID and label. In the [Vultr Console](https://my.vultr.com/), open **View Console** for that instance to get the HTTPS dashboard URL and one-time admin setup code once installation completes. The trading engine stays stopped until you start it.

The CLI attaches [`startup.sh`](startup.sh) as first-boot user data. The script installs Docker, pulls the published LatencyScalp image, and starts the dashboard. [Vultr CLI instance creation](https://docs.vultr.com/reference/vultr-cli/instance/create)
