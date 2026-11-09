import React from "react";
import { modeLabel } from "./modes";
import type {BankrollPoint, Snapshot} from "./types";
const usd = (value: string | number) => new Intl.NumberFormat("en-US", {style: "currency", currency: "USD"}).format(Number(value));
const dayTime = (day: string) => Date.parse(`${day}T00:00:00Z`);

function Graph({points, start, end, name}: {points: BankrollPoint[]; start: string; end: string; name: string}) {
  const max = Math.max(1, ...points.map(p => Number(p.equity))) * 1.1;
  const x = (p: BankrollPoint) => 85 + (dayTime(p.day) - dayTime(start)) / Math.max(86400000, dayTime(end) - dayTime(start)) * 390;
  const y = (p: BankrollPoint) => 155 - Number(p.equity) / max * 125;
  return <svg viewBox="0 0 500 190" role="img" aria-label={`${name} daily bankroll graph. ${points.length} recorded days. Missing days are gaps.`}>
    <line x1="85" y1="30" x2="85" y2="155" stroke="#bccbc1" />
    <line x1="85" y1="155" x2="475" y2="155" stroke="#bccbc1" />
    <text x="78" y="34" textAnchor="end">{usd(max)}</text><text x="78" y="159" textAnchor="end">$0</text>
    <text x="85" y="180">{start}</text><text x="475" y="180" textAnchor="end">{end}</text>
    {points.map((p, i) => <g key={p.day}>
      {i > 0 && dayTime(p.day) - dayTime(points[i - 1].day) === 86400000 && <line x1={x(points[i - 1])} y1={y(points[i - 1])} x2={x(p)} y2={y(p)} stroke="#24744f" strokeWidth="2" />}
      <circle cx={x(p)} cy={y(p)} r="3.5" fill="#24744f"><title>{p.day}: {usd(p.equity)} · Cash {usd(p.cash)} · Holdings {usd(p.holdings)}</title></circle>
    </g>)}
  </svg>;
}

export function Bankroll({snapshot, scope}: {snapshot: Snapshot | null; scope: string}) {
  const history = snapshot?.bankroll_history;
  const modes = ["live"];
  return <section className="panel bankroll-panel" aria-label="Venue bankroll history">
    <div className="panel-heading"><div><h2>Kalshi &amp; Polymarket bankroll</h2>
      <p>Bankroll = venue-reported cash + holdings value · USD · Live accounts only</p></div></div>
    <p className="bankroll-note">Latest observation for each UTC day over 90 days. Today updates as the engine reconciles accounts, including while this dashboard is closed. Missing days remain gaps. Balance changes include deposits, withdrawals and valuation changes; they are not trading P&amp;L.</p>
    {!history && <p className="bankroll-note">Bankroll history unavailable. Update the dashboard service to load recorded account evidence.</p>}
    {history?.complete === false && <p className="bankroll-note" role="status">Loading earlier account evidence; more days appear over the next few updates.</p>}
    {!["live", "all"].includes(scope) ? <p className="bankroll-note">No venue account bankroll for {modeLabel(scope)}. Select Live to inspect funded account evidence.</p> : modes.map(mode => <div key={mode}>
      <h3 className="bankroll-mode">{mode.toUpperCase()} accounts</h3>
      <div className="bankroll-grid">{["kalshi", "polymarket"].map(venue => {
        const points = (history?.points || []).filter(p => p.mode === mode && p.venue === venue);
        const latest = points.at(-1);
        const previous = points.at(-2);
        const name = venue === "kalshi" ? "Kalshi" : "Polymarket";
        return <article className="bankroll-card" key={venue} aria-label={`${name} ${mode} bankroll`}>
          <h3>{name} <span>{mode.toUpperCase()}</span></h3>
          <strong className="bankroll-value">{latest ? usd(latest.equity) : "—"}</strong>
          {latest ? <>
            <p>Cash {usd(latest.cash)} · Holdings {usd(latest.holdings)}</p>
            <p>Last reported: {latest.as_of} · {points.length} of 90 days recorded</p>
            <p>{latest.day === history?.end ? "Today’s balance is still updating." : "No observation for today; showing the last recorded balance."}{!snapshot?.engine_online ? " Engine offline; history retained." : ""}</p>
            {previous && <p>Change since {previous.day}: {usd(Number(latest.equity) - Number(previous.equity))}</p>}
            <Graph points={points} start={history!.start} end={history!.end} name={`${name} ${mode}`} />
            <details><summary>Daily balances ({points.length} days)</summary><div className="bankroll-table"><table>
              <thead><tr><th>UTC day</th><th>Cash</th><th>Holdings</th><th>Bankroll</th></tr></thead>
              <tbody>{[...points].reverse().map(p => <tr key={p.day}><td>{p.day}</td><td>{usd(p.cash)}</td><td>{usd(p.holdings)}</td><td>{usd(p.equity)}</td></tr>)}</tbody>
            </table></div></details>
          </> : <p>No recorded balance in this period. History starts when the updated engine reconciles this venue in {mode} mode. An unavailable account is not a zero balance.</p>}
        </article>;
      })}</div>
    </div>)}
  </section>;
}
