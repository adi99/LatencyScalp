import React, { useState } from "react";

// A forgotten admin password is replaced on the machine that runs the dashboard,
// never from the browser: anyone who can reach this page could otherwise take it over.
// `admin reset` keeps the username, asks for a new password and signs every session out.

type Step = { where: string; command: string; note?: string };

const LOCAL: Step[] = [
  {
    where: "On this computer, in PowerShell in the LatencyScalp folder:",
    command: String.raw`.\.venv\Scripts\python.exe -m src.dashboard.admin reset`,
    note: "macOS or Linux: .venv/bin/python -m src.dashboard.admin reset",
  },
  {
    where: "A VPS installed from Setup → Deployment: from your own computer, with the same SSH options as the install:",
    command: String.raw`.\.venv\Scripts\python.exe scripts/vps.py set-admin --host YOUR_VPS_HOST --user ubuntu --identity C:\path\to\key --known-hosts C:\path\to\known_hosts`,
  },
];

const HOSTED: Step[] = [
  {
    where: "On the server, as root (SSH or your provider's browser console):",
    command: "cd /opt/latencyscalp && docker compose exec app python -m src.dashboard.admin reset",
  },
  {
    where: "Hostinger: Docker Manager → latencyscalp → the app container's terminal:",
    command: "python -m src.dashboard.admin reset",
  },
];

export function ForgotPassword({ hosted }: { hosted: boolean }) {
  const [open, setOpen] = useState(false);
  const steps = hosted ? HOSTED : LOCAL;
  return (
    <div className="forgot-password">
      <button
        type="button"
        className="link-button"
        aria-expanded={open}
        aria-controls="forgot-password-help"
        onClick={() => setOpen(!open)}
      >
        Forgot password?
      </button>
      {open && (
        <section id="forgot-password-help" aria-label="Reset the admin password">
          <p>
            For security, the password can only be reset where the dashboard runs, not from this page. Run:
          </p>
          <ol>
            {steps.map((step) => (
              <li key={step.command}>
                {step.where}
                <code>{step.command}</code>
                {step.note && <small>{step.note}</small>}
              </li>
            ))}
          </ol>
          <p>It keeps your username, asks for a new password twice and signs out every session. Then sign in here.</p>
        </section>
      )}
    </div>
  );
}
