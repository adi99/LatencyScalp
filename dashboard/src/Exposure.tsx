import React, { useState } from "react";
import { modeLabel } from "./modes";
import type { Position, Snapshot } from "./types";
const money = (value: string | number | null | undefined) => value == null ? "Unavailable" : new Intl.NumberFormat("en-US", {style: "currency", currency: "USD"}).format(Number(value));
export function gameGroups(rows: Position[]) {
  const groups = new Map<string, Position[]>();
  for (const p of rows) {
    // Missing identities remain separate; never match games by display names.
    const key = p.game_id ? JSON.stringify([p.mode, p.game_id_source, p.game_id]) : `unmatched:${p.id}`;
    groups.set(key, [...(groups.get(key) || []), p]);
  }
  return [...groups.entries()];
}
export function Exposure({snapshot, rows, fresh, renderPositions}: {
  snapshot: Snapshot | null; rows: Position[]; fresh: boolean; renderPositions: (rows: Position[]) => React.ReactNode;
}) {
  const [grouped, setGrouped] = useState(false);
  const current = fresh && !!snapshot?.engine_online;
  const groups = gameGroups(rows);
  return <>
    <section className="exposure-summary" aria-label="Exposure summary">
      <h2>Exposure and exit readiness</h2>
      <p>Balances: current engine account. Open cost and reserved buy principal: entire ledger, all modes. Reserved principal excludes fees. Available cash already deducts pending buys; do not subtract reservations twice.</p>
      <div className="table-wrap"><table><thead><tr><th>Venue</th><th>Available cash</th><th>Reserved buy principal</th><th>Open cost</th><th>Cash evidence</th></tr></thead>
        <tbody>{snapshot?.venue_exposure?.map(v => <tr key={v.venue}><td>{v.venue}</td><td>{money(current ? v.available_cash : null)}</td><td>{money(v.reserved_principal)}</td><td>{money(v.open_cost)}</td><td>{current && v.cash_observed_at ? new Date(v.cash_observed_at * 1000).toLocaleString() : "Unavailable"}</td></tr>)}</tbody></table></div>
      {!snapshot?.venue_exposure && <p>Exposure accounting unavailable.</p>}
      <p>Uncertain orders across the engine (including entries without a holding): {current ? snapshot?.uncertain_order_count ?? "Unknown" : "Unknown"}.</p>
      <p>Filtered holdings: <strong>{rows.filter(p => p.pending_exit).length}</strong> pending exits · <strong>{current ? rows.filter(p => (p.uncertain_orders || 0) > 0).length : "Unknown"}</strong> with uncertain orders{current && rows.some(p => p.uncertain_orders == null) ? " (incomplete evidence)" : ""} · <strong>{rows.filter(p => !current || p.quote_status !== "Fresh").length}</strong> without reliable fresh quotes.</p>
      <label><input type="checkbox" checked={grouped} onChange={e => setGrouped(e.target.checked)} /> Group holdings by recorded game identity</label>
      {groups.filter(([, holdings]) => new Set(holdings.map(p => p.venue)).size > 1).map(([key, holdings]) => <p key={key}><strong>Shared game {holdings[0].game_id}</strong> · {modeLabel(holdings[0].mode)} · Combined open cost {money(holdings.reduce((sum, p) => sum + Number(p.cost), 0))} · Kalshi + Polymarket</p>)}
      <p>Same-game costs are gross exposure, not a hedge calculation. Modes stay separate. Missing game identities are never guessed.</p>
    </section>
    {grouped ? groups.map(([key, holdings]) => <section className="game-holdings" key={key}>
      <h3>{holdings[0].game_id ? `Game ${holdings[0].game_id}` : "Game identity unavailable"} · {modeLabel(holdings[0].mode)}</h3>
      <p>Combined open cost: {money(holdings.reduce((sum, p) => sum + Number(p.cost), 0))} · {[...new Set(holdings.map(p => p.venue))].join(" + ")}</p>
      {renderPositions([...holdings].sort((a, b) => (a.outcome || a.ticker).localeCompare(b.outcome || b.ticker)))}
    </section>) : renderPositions(rows)}
  </>;
}
