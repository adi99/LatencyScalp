export type RestartEvidence = {positions: number | null; orders: number | null; uncertain_orders: number | null; trading_mode: string};
export type ConfigHistory = {time: string; revision: string; previous_revision: string; changes: {key: string; before: unknown; after: unknown; reset: boolean}[]; credentials_changed: boolean; sensitive_settings_changed?: boolean};
type Fields = Record<string, {label: string; percent?: boolean}>;
const SIZING_LABELS: Record<string, string> = {
  quarter_kelly: "Quarter-Kelly", half_kelly: "Half-Kelly", full_kelly: "Full Kelly",
  fixed_cash_percent: "Fixed cash percentage",
};
export function settingValue(key: string, value: unknown, fields: Fields) {
  if (value == null) return "Unavailable";
  if (key === "ENTRY_SIZING_MODE") return SIZING_LABELS[String(value)] ?? String(value);
  if (/ADDRESS|GROUP_ID|SUBACCOUNT/.test(key)) return "Account value excluded";
  if (Array.isArray(value)) return value.join(", ");
  if (fields[key]?.percent) return `${Number((Number(value) * 100).toFixed(4))}%`;
  if (key.endsWith('_SECONDS')) return `${value} seconds`;
  if (key.endsWith('_HOURS')) return `${value} hours`;
  if (key.endsWith('_CENTS')) return `${value} cents`;
  if (fields[key]?.label.includes('($)')) return `$${value}`;
  return String(value) || "Automatic";
}
export function RestartChecklist({evidence}: {evidence?: RestartEvidence}) {
  return <section className="product-card" aria-label="Restart checklist"><h2>Controlled restart checklist</h2>
    <p>Current engine evidence: {evidence?.trading_mode || 'unknown'}. Counts are observations, not permission to restart.</p>
    <ul><li>Pause new entries on Home; wait for the command to complete.</li>
      <li>Open positions: <strong>{evidence?.positions ?? 'Unknown'}</strong>. Review exposure and pending exits. Recovered positions use the new exit settings.</li>
      <li>Open orders: <strong>{evidence?.orders ?? 'Unknown'}</strong>. Uncertain orders: <strong>{evidence?.uncertain_orders ?? 'Unknown'}</strong>. Resolve uncertain submissions through reconciliation before restarting.</li>
      <li>Use Safe shutdown on Home. Wait for completed shutdown and a stopped process; acknowledgement alone is insufficient.</li>
      <li>Review the saved settings before starting. Entries begin after feed, order book, and reconciliation checks pass.</li>
    </ul></section>;
}
export function SettingsReview({saved, draft, reset, fields, choices, history = []}: {saved: Record<string, unknown>; draft: Record<string, unknown>; reset: string[]; fields: Fields; choices: Record<string, {label: string}>; history?: ConfigHistory[]}) {
  const keys = [...new Set([...Object.keys(draft).filter(k => JSON.stringify(draft[k]) !== JSON.stringify(saved[k])), ...reset])];
  const label = (key: string) => fields[key]?.label || choices[key]?.label || key.replaceAll('_', ' ');
  return <>
    <section className="product-card" aria-label="Review settings changes"><h2>Review before saving</h2>
      {keys.length ? <ul>{keys.map(key => <li key={key}><strong>{label(key)}</strong>: {settingValue(key, saved[key], fields)} → {settingValue(key, draft[key], fields)}{reset.includes(key) ? ' · Reset to environment' : ''}</li>)}</ul> : <p>No pending setting changes.</p>}
      <p>Applies after restart. Recovered positions will use the new exit settings. Saving does not change the running engine.</p>
    </section>
    <section className="product-card" aria-label="Configuration history"><h2>Configuration history</h2>
      <p>Latest 100 dashboard saves. Credentials and account identifiers are excluded. External environment edits are not recorded.</p>
      {!history.length && <p>No configuration history recorded yet.</p>}
      {!!history.length && <details><summary>Show {history.length} saved revisions</summary>{[...history].reverse().map(row => <details key={row.revision}><summary>{row.time} · Revision {row.revision}</summary>
        <p>Previous revision: {row.previous_revision || 'Initial settings'}</p>
        <ul>{row.changes.map(c => <li key={c.key}>{label(c.key)}: {c.before == null ? 'Environment (previous value not recorded)' : settingValue(c.key, c.before, fields)} → {c.reset ? 'Environment fallback' : settingValue(c.key, c.after, fields)}</li>)}</ul>
        {row.credentials_changed && <p>Credentials changed; values excluded.</p>}{row.sensitive_settings_changed && <p>Account settings changed; values excluded.</p>}
      </details>)}</details>}
    </section>
  </>;
}
