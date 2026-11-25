import React, { useState } from "react";
import { Activity, ArrowUpRight, LockKeyhole } from "lucide-react";
import { apiFetch } from "./session";

/**
 * First sign-in on a hosted install: create the admin login with the one-time
 * setup code shown in the server's container logs or console. Local installs
 * never show this; their account is created at the terminal.
 */
export function FirstRunSetup({ onDone }: { onDone: (key: string) => void }) {
  const [code, setCode] = useState("");
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const [again, setAgain] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);

  async function submit(e: React.FormEvent) {
    e.preventDefault();
    setError("");
    if (password !== again) {
      setError("The two passwords do not match.");
      return;
    }
    setBusy(true);
    try {
      const r = await apiFetch("/api/session/setup", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ code, username, password }),
      });
      if (!r.ok) {
        throw Error(r.status === 403 ? "Wrong setup code. Copy it again from your server's logs or console."
          : r.status === 429 ? "Too many attempts. Wait one minute."
          : r.status === 409 ? "The admin account already exists. Reload and sign in."
          : (await r.text()) || "Could not create the account.");
      }
      setPassword("");
      setAgain("");
      onDone((await r.json()).key);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="login-shell">
      <div className="login-brand"><Activity /> LatencyScalp</div>
      <form onSubmit={submit} className="login-card" aria-label="Create admin login">
        <span className="eyebrow">FIRST-TIME SETUP</span>
        <h1>Create your<br />admin login.</h1>
        <p>
          Enter the setup code from your server: on Hostinger, open <strong>Docker Manager → latencyscalp →
          Logs</strong>; on Vultr, open the server's <strong>View Console</strong>. The code works once.
        </p>
        <label htmlFor="setup-code">Setup code</label>
        <input id="setup-code" autoComplete="one-time-code" placeholder="XXXX-XXXX-XXXX-XXXX"
          value={code} onChange={(e) => setCode(e.target.value)} required />
        <label htmlFor="setup-username">Username</label>
        <input id="setup-username" autoComplete="username" value={username}
          onChange={(e) => setUsername(e.target.value)} required />
        <label htmlFor="setup-password">Password (at least 12 characters)</label>
        <input id="setup-password" type="password" autoComplete="new-password" minLength={12}
          value={password} onChange={(e) => setPassword(e.target.value)} required />
        <label htmlFor="setup-again">Password again</label>
        <input id="setup-again" type="password" autoComplete="new-password" minLength={12}
          value={again} onChange={(e) => setAgain(e.target.value)} required />
        <button className="primary" disabled={busy}>
          {busy ? "Creating…" : "Create admin login"} <ArrowUpRight size={17} />
        </button>
        {error && <p role="alert" className="negative">{error}</p>}
        <small><LockKeyhole size={13} /> Only a hash of the password is stored on your server</small>
      </form>
      <footer>HOSTED TRADING DESK <span>FIRST RUN</span></footer>
    </div>
  );
}
