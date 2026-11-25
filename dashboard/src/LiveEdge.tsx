import React, { useMemo, useState } from "react";
import type { LiveEdge as Row, LiveEdgeStatus, Snapshot } from "./types";

const STATUS: Record<LiveEdgeStatus, { label: string; tone: string; help: string }> = {
  entry: { label: "Entry edge", tone: "green", help: "Net edge clears the minimum on a fresh price and a tight spread" },
  near: { label: "Near", tone: "amber", help: "Within 2¢ of the minimum net edge" },
  far: { label: "Far", tone: "", help: "More than 2¢ below the minimum net edge" },
  wide: { label: "Spread too wide", tone: "", help: "The Kalshi spread is above the entry limit" },
  stale: { label: "Stale price", tone: "", help: "The Pinnacle price is older than the entry age limit; the edge may not exist" },
  no_quote: { label: "No quote", tone: "", help: "No two-sided Kalshi book to price against" },
};

const cents = (v: number | null | undefined, signed = false) =>
  v == null ? "—" : `${signed && v > 0 ? "+" : ""}${Number(v).toFixed(1).replace(/\.0$/, "")}¢`;
const seconds = (v: number | null | undefined) =>
  v == null ? "—" : v < 1 ? "<1s" : v < 60 ? `${Math.round(v)}s` : v < 3600 ? `${Math.round(v / 60)}m` : `${Math.round(v / 3600)}h`;
const human = (s: string | null | undefined) => (s ? s.replaceAll("_", " ") : "—");

export function liveEdgeCounts(rows: Row[]) {
  const counts: Record<LiveEdgeStatus, number> = { entry: 0, near: 0, far: 0, wide: 0, stale: 0, no_quote: 0 };
  for (const row of rows) counts[row.status] = (counts[row.status] || 0) + 1;
  return counts;
}

export function filterLiveEdges(rows: Row[], { sport, search, actionable }: { sport: string; search: string; actionable: boolean }) {
  const term = search.trim().toLowerCase();
  return rows.filter(row =>
    (sport === "all" || row.sport === sport)
    && (!actionable || row.status === "entry" || row.status === "near")
    && (!term || [row.team, row.title, row.ticker].some(v => v?.toLowerCase().includes(term))));
}

/** Every recently evaluated market, priced against its current Kalshi book. Read-only. */
export function LiveEdge({ snapshot, fresh }: { snapshot: Snapshot | null; fresh: boolean }) {
  const [sport, setSport] = useState("all");
  const [search, setSearch] = useState("");
  const [actionable, setActionable] = useState(false);
  const board = snapshot?.engine_online ? snapshot.live_edges : null;
  const rows = board?.markets ?? [];
  const sports = useMemo(() => [...new Set(rows.map(r => r.sport).filter((s): s is string => !!s))].sort(), [rows]);
  const shown = filterLiveEdges(rows, { sport, search, actionable });
  const counts = liveEdgeCounts(rows);

  return <section className="panel live-edge" aria-label="Live edge">
    <div className="panel-heading">
      <div>
        <h2>Live edge</h2>
        <p>
          Each market's latest Pinnacle fair value, priced against the current Kalshi book with the bot's own
          spread and fee model.{board && <> Entry needs a net edge of at least {cents(board.min_edge_cents)}, a spread
          of at most {cents(board.max_spread_cents)} and a Pinnacle price at most {seconds(board.max_reference_age_seconds)} old.</>}
          {" "}The fair value only changes on a Pinnacle alert. Read-only: nothing here places an order.
        </p>
      </div>
      {!fresh && snapshot?.engine_online && <span className="badge amber">Delayed</span>}
    </div>
    {!snapshot?.engine_online ? (
      <p className="live-edge-empty">The engine is offline. Live edges appear once it is running and receiving Pinnacle alerts.</p>
    ) : board == null ? (
      <p className="live-edge-empty">This engine does not report live edges. Restart it on the current version.</p>
    ) : <>
      <div className="live-edge-summary" role="status">
        {(Object.keys(STATUS) as LiveEdgeStatus[]).map(key =>
          <span key={key} className={`badge ${STATUS[key].tone}`} title={STATUS[key].help}>{STATUS[key].label}: {counts[key]}</span>)}
      </div>
      <div className="filters">
        <input className="live-edge-search" type="search" placeholder="Search team or market" aria-label="Search live edges"
          value={search} onChange={e => setSearch(e.target.value)} />
        <select aria-label="Filter sport" value={sport} onChange={e => setSport(e.target.value)}>
          <option value="all">All sports</option>
          {sports.map(s => <option key={s} value={s}>{human(s)}</option>)}
        </select>
        <label><input type="checkbox" checked={actionable} onChange={e => setActionable(e.target.checked)} /> Entry and near only</label>
      </div>
      {rows.length === 0 ? (
        <p className="live-edge-empty">No markets evaluated yet. Rows appear as Pinnacle alerts arrive for mapped games.</p>
      ) : shown.length === 0 ? (
        <p className="live-edge-empty">No markets match these filters.</p>
      ) : (
        <div className="table-wrap">
          <table>
            <thead><tr>
              <th>Market</th><th>Sport</th><th title="Pinnacle no-vig probability">Fair</th><th>Kalshi bid / ask</th>
              <th>Spread</th><th title="Fair value minus the Kalshi ask">Gap</th>
              <th title="After paying the spread and both fees">Net edge</th><th>To entry</th>
              <th>Pinnacle age</th><th>Book age</th><th>Status</th><th>Last evaluation</th>
            </tr></thead>
            <tbody>{shown.map(row => <tr key={row.ticker} className={`live-edge-row ${row.status}`}>
              <td><strong title={row.ticker}>{row.team || row.ticker}</strong>{row.title && <div className="muted">{row.title}</div>}</td>
              <td>{human(row.sport)}</td>
              <td>{cents(row.fair_cents)}</td>
              <td>{row.bid_cents == null ? "—" : `${row.bid_cents} / ${row.ask_cents}`}</td>
              <td>{cents(row.spread_cents)}</td>
              <td className={row.gap_cents != null && row.gap_cents > 0 ? "positive" : ""}>{cents(row.gap_cents, true)}</td>
              <td className={row.net_edge_cents == null ? "" : row.net_edge_cents >= 0 ? "positive" : "negative"}>{cents(row.net_edge_cents, true)}</td>
              <td>{row.to_threshold_cents == null ? "—" : row.to_threshold_cents <= 0 ? "Clears" : cents(row.to_threshold_cents)}</td>
              <td>{seconds(row.pinnacle_age_seconds)}</td>
              <td>{seconds(row.book_age_seconds)}</td>
              <td><span className={`badge ${STATUS[row.status]?.tone ?? ""}`} title={STATUS[row.status]?.help}>{STATUS[row.status]?.label ?? row.status}</span></td>
              <td title={new Date(row.evaluated_at * 1000).toLocaleString()}>{human(row.last_decision)}{row.last_reason ? ` · ${human(row.last_reason)}` : ""}</td>
            </tr>)}</tbody>
          </table>
        </div>
      )}
    </>}
  </section>;
}
