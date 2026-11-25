import { useCallback, useEffect, useMemo, useState } from "react";
import { apiFetch } from "./session";

export type AlertItem = {
  code: string; title: string; severity: "urgent" | "warning" | "info"; runbook: string;
  deliver: boolean; delay_seconds: number; active: boolean; known: boolean;
};
type Rule = { deliver: boolean; delay_seconds: number };
type Report = {
  alerts: AlertItem[]; recommended: Record<string, Rule>; pending: number;
  channels: { webhook: boolean; telegram: boolean; ntfy: boolean };
  delivery: { configured: boolean; pending: number; error: string | null; channel_errors?: Record<string, string> } | null;
};

export const DELAYS: [number, string][] = [[0, "At once"], [60, "After 1 min"], [300, "After 5 min"], [900, "After 15 min"], [3600, "After 1 hour"]];
const SEVERITY_TONE: Record<string, string> = { urgent: "red", warning: "amber", info: "" };

/** Rules that differ from the default (deliver at once); the server keeps only these meaningful. */
export function changedRules(rules: Record<string, Rule>) {
  return Object.fromEntries(Object.entries(rules).filter(([, r]) => !r.deliver || r.delay_seconds > 0));
}

export function Alerts() {
  const [report, setReport] = useState<Report | null>(null);
  const [rules, setRules] = useState<Record<string, Rule>>({});
  const [error, setError] = useState(""), [message, setMessage] = useState(""), [busy, setBusy] = useState(false);

  const load = useCallback(() => {
    apiFetch("/api/alerts")
      .then(async r => { if (!r.ok) throw Error(await r.text()); return r.json(); })
      .then((data: Report) => {
        setReport(data);
        setRules(Object.fromEntries(data.alerts.map(a => [a.code, { deliver: a.deliver, delay_seconds: a.delay_seconds }])));
      })
      .catch(e => setError(e.message));
  }, []);
  useEffect(load, [load]);

  const dirty = useMemo(() => !!report && report.alerts.some(a =>
    rules[a.code] && (rules[a.code].deliver !== a.deliver || rules[a.code].delay_seconds !== a.delay_seconds)), [report, rules]);

  async function save() {
    setBusy(true); setError(""); setMessage("");
    try {
      const response = await apiFetch("/api/alerts/rules", {
        method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ rules: changedRules(rules) }),
      });
      if (response.status === 428) throw Error("Not saved: the password was not confirmed.");
      if (!response.ok) throw Error(await response.text());
      setMessage((await response.json()).message); load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  const set = (code: string, change: Partial<Rule>) => setRules(r => ({ ...r, [code]: { ...r[code], ...change } }));
  if (!report) return <section className="product-card"><h2>Alerts</h2>{error ? <p role="alert">{error}</p> : <p>Loading…</p>}</section>;
  const active = report.alerts.filter(a => a.active);
  const channels = Object.entries(report.channels).filter(([, on]) => on).map(([name]) => name);
  const errors = Object.values(report.delivery?.channel_errors ?? {});

  return <div className="alerts-page">
    <section className="product-card" aria-label="Alert delivery">
      <h2>Alert delivery</h2>
      <p>The supervisor checks the engine every 10 seconds and sends each alert, and its resolution, to every channel below,
        retrying until each accepts it. Messages carry the alert's title and what to do, never balances, keys or provider data.</p>
      <div className="alert-channels">
        {(["telegram", "ntfy", "webhook"] as const).map(name => <span key={name} className={`badge ${report.channels[name] ? "green" : ""}`}>
          {name === "ntfy" ? "ntfy" : name[0].toUpperCase() + name.slice(1)}: {report.channels[name] ? "configured" : "not set up"}</span>)}
      </div>
      {!channels.length && <p className="notice warning">No channel is set up, so alerts only show on this dashboard. Add Telegram or ntfy in
        Setup → Connections (then use Test), or set ALERT_WEBHOOK_URL.</p>}
      {(report.delivery?.error || errors.length > 0) && <p className="notice warning">{[report.delivery?.error, ...errors].filter(Boolean).join(" · ")}</p>}
      {report.pending > 0 && <p>{report.pending} alert {report.pending === 1 ? "message is" : "messages are"} waiting to be delivered.</p>}
    </section>

    {active.length > 0 && <section className="product-card" aria-label="Active alerts">
      <h2>Active now</h2>
      {active.map(a => <div key={a.code} className="active-alert">
        <span className={`badge ${SEVERITY_TONE[a.severity]}`}>{a.severity}</span> <strong>{a.title}</strong>
        <p><strong>What to do:</strong> {a.runbook}</p>
      </div>)}
    </section>}

    <section className="product-card" aria-label="Alert rules">
      <h2>Alert rules</h2>
      <p>Urgent alerts mean money or positions may be at risk; warnings mean trading is degraded; info needs no action
        unless it persists. Alerts that page people too often stop being trusted: hold warnings until they last a few
        minutes, so brief blips clear on their own. A held alert that clears in time is never sent. Muting stops messages
        only; the alert still shows here and on Home.</p>
      <div className="product-actions">
        <button onClick={() => setRules(r => ({ ...r, ...report.recommended }))}>Use recommended timing</button>
        <button disabled={!dirty || busy} onClick={save}>Save alert rules</button>
        {dirty && <span className="muted">Unsaved changes</span>}
      </div>
      {error && <p role="alert" className="notice warning">{error}</p>}
      {message && <p role="status" className="notice">{message}</p>}
      <div className="table-wrap"><table aria-label="Alert rules">
        <thead><tr><th>Severity</th><th>Alert</th><th>Send</th><th>When</th></tr></thead>
        <tbody>{report.alerts.map(a => {
          const rule = rules[a.code] ?? { deliver: true, delay_seconds: 0 };
          return <tr key={a.code} className={a.active ? "alert-active" : ""}>
            <td><span className={`badge ${SEVERITY_TONE[a.severity]}`}>{a.severity}</span></td>
            <td><strong>{a.title}</strong>{a.active && <span className="badge amber"> active</span>}
              <details><summary>What to do</summary><p>{a.runbook}</p><p className="muted">Code: {a.code}</p></details></td>
            <td><label><input type="checkbox" checked={rule.deliver} aria-label={`Send ${a.title}`}
              onChange={e => set(a.code, { deliver: e.target.checked })} /> {rule.deliver ? "Send" : "Muted"}</label></td>
            <td><select aria-label={`When to send ${a.title}`} value={rule.delay_seconds} disabled={!rule.deliver}
              onChange={e => set(a.code, { delay_seconds: Number(e.target.value) })}>
              {[...DELAYS, ...(DELAYS.some(([s]) => s === rule.delay_seconds) ? [] : [[rule.delay_seconds, `After ${rule.delay_seconds} s`] as [number, string]])]
                .map(([s, label]) => <option key={s} value={s}>{label}</option>)}
            </select></td>
          </tr>;
        })}</tbody>
      </table></div>
      <p className="muted">The conditions themselves (latency limits, loss limits, disk space) are engine settings; these rules only decide whether and when an alert is sent.</p>
    </section>
  </div>;
}
