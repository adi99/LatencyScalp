import React from "react";
import { modeLabel } from "./modes";
import type { Snapshot } from "./types";

export const scopeLabel = (scope: string) => scope === "all" ? "All modes (includes simulations)" : scope === "unknown" ? "Unknown mode" : `${modeLabel(scope)} only`;
const money = (value: string | number | null | undefined) => value == null ? "—" : new Intl.NumberFormat("en-US", {style: "currency", currency: "USD"}).format(Number(value));
const utc = (value?: string | null) => value && Number.isFinite(Date.parse(value)) ? `${new Date(value).toISOString().replace("T", " ").slice(0, 19)} UTC` : "Timestamp unavailable";

// Explanations sit behind a small toggle: still on the page, out of the way.
function Fine({children}: {children: React.ReactNode}) {
  return <details className="fine-print"><summary aria-label="Explain this figure">&#9432;</summary><small>{children}</small></details>;
}

export function PnlSummary({snapshot: s, scope, onScope, fresh}: {snapshot: Snapshot | null; scope: string; onScope: (scope: string) => void; fresh: boolean}) {
  const exits = s?.pnl_scopes?.[scope];
  const positions = (s?.positions || []).filter(p => scope === "all" || p.mode === scope);
  const quoted = fresh && s?.engine_online ? positions.filter(p => p.quote_status === "Fresh") : [];
  const valued = quoted.filter(p => p.unrealized_pnl != null);
  const unrealized = valued.length ? valued.reduce((sum, p) => sum + Number(p.unrealized_pnl), 0) : null;
  const equity = s?.account_equity;
  const equityInScope = equity && (scope === "all" || scope === equity.mode);
  return <section aria-label="P&L accounting and scope" className="pnl-summary">
    <div className="panel pnl-scope">
      <label>Performance mode scope <select aria-label="Performance mode scope" value={scope} onChange={e => onScope(e.target.value)}>
        {["all", "live", "shadow", "replay", "unknown"].map(mode => <option key={mode} value={mode}>{scopeLabel(mode)}</option>)}
      </select></label>
      <Fine>{scope === "all" ? "Combined ledger performance includes paper trading, replay and unknown records. It is not live-only performance." : "Exit results, open holdings and the recent-exit chart use this recorded mode. Unknown records remain separate."}</Fine>
    </div>
    <div className="stats-grid pnl-cards">
      <article className="stat" aria-label="Realized exit P&L">
        <h3>Realized exit P&L</h3><strong>{money(exits?.realized_exit_pnl)}</strong>
        <p>{exits ? `${exits.accounted_exits} of ${exits.exit_count} executed exits have accounting` : "Exit accounting unavailable"}</p>
        <Fine>{scopeLabel(scope)} · All recorded history · Partial exits included. Missing cost basis excluded{exits && exits.accounted_exits < exits.exit_count ? "; displayed value is a partial total" : ""}.</Fine>
      </article>
      <article className="stat" aria-label="Daily ledger P&L">
        <h3>Daily ledger P&L</h3><strong>{money(scope === "all" ? s?.daily_pnl : null)}</strong>
        <p>{s?.accounting_day || "Day unavailable"} · UTC accounting day</p>
        <Fine>{scope !== "all" ? "Unavailable for this mode: daily accounting has no mode breakdown. Select All modes to inspect the combined total." : s?.daily_pnl != null ? `All modes · ${s.daily_accounting_count ?? "Unknown count of"} accounting trade records. Updated ${utc(s.accounting_at)}. Attribution follows the ledger day, not the exit-history total.` : "No daily accounting record available; missing is not zero."}</Fine>
      </article>
      <article className="stat" aria-label="Estimated unrealized P&L">
        <h3>Estimated unrealized P&L</h3><strong>{money(unrealized)}</strong>
        <p>{s?.ledger_available ? `${quoted.length} of ${positions.length} positions have fresh quotes; ${valued.length} valued` : "Position coverage unavailable"}</p>
        <Fine>{scopeLabel(scope)} · Available bids less remaining cost, entry fees and estimated exit fees. Unvalued positions excluded; estimates are not guaranteed proceeds.{!fresh || !s?.engine_online ? " Engine valuation unavailable or stale." : ""}</Fine>
      </article>
      <article className="stat" aria-label="Account equity">
        <h3>Account equity</h3><strong>{money(equityInScope ? equity.value : null)}</strong>
        <p>{equityInScope ? `${equity.mode.toUpperCase()} Kalshi account · Kalshi-reported cash and holdings` : "No Kalshi-reported account value for this scope"}</p>
        <Fine>{equityInScope ? `Account snapshot: ${utc(equity.as_of)}. Reconciliation: ${equity.reconciliation_status}. Includes the whole Kalshi account, not only bot positions.${!fresh || !s?.engine_online ? " Connection stale; last reported value." : ""}` : "Simulation bankroll and local risk equity are not account equity."}</Fine>
      </article>
    </div>
  </section>;
}
