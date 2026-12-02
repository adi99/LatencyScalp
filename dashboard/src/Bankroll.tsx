import { LineChart, type Datum } from "./Charts";
import { modeLabel } from "./modes";
import type { BankrollPoint, RealizedPoint, Snapshot } from "./types";

const usd = (value: string | number) => new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }).format(Number(value));
const signedUsd = (value: string | number) => `${Number(value) > 0 ? "+" : ""}${usd(value)}`;
const shortDay = (day: string) => new Date(`${day}T00:00:00Z`).toLocaleDateString([], { month: "short", day: "numeric", timeZone: "UTC" });

/** Live account equity per day, with material unexplained cash changes as markers. */
export function liveCurve(points: BankrollPoint[]) {
  const dayMs = (day: string) => Date.parse(`${day}T00:00:00Z`);
  const data: Datum[] = points.map((p, i) => ({
    key: p.day, label: shortDay(p.day), value: Number(p.equity),
    gap: i > 0 && dayMs(p.day) - dayMs(points[i - 1].day) > 86400000,
    detail: `Cash ${usd(p.cash)} · Holdings ${usd(p.holdings)}${p.flow ? ` · ${Number(p.external_flow) > 0 ? "Deposit" : "Withdrawal"} ${usd(Math.abs(Number(p.external_flow)))}` : ""}`,
  }));
  const markers = points.flatMap((p, index) => p.flow ? [{
    index, tone: Number(p.external_flow) > 0 ? "up" as const : "down" as const,
    label: `${p.day}: ${signedUsd(p.external_flow!)} not explained by recorded fills (deposit, withdrawal, or trading outside this bot)`,
  }] : []);
  return { data, markers, flows: points.filter(p => p.flow) };
}

/** Paper equity per day: the starting balance plus cumulative realized P&L; today adds unrealized P&L. */
export function paperCurve(history: RealizedPoint[], start: number | null, unrealized: number | null, today: string) {
  const base = start ?? 0;
  const data: Datum[] = history.map(p => ({
    key: p.day, label: shortDay(p.day), value: base + Number(p.cumulative),
    detail: `Realized that day ${signedUsd(p.net_realized_pnl)}`,
  }));
  if (unrealized != null) {
    const last = data.at(-1);
    const realizedToday = last && history.at(-1)?.day === today ? last.value : (last?.value ?? base);
    const point = { key: `${today}-now`, label: "Now", value: realizedToday + unrealized,
      detail: `Includes ${signedUsd(unrealized)} unrealized on open positions at fresh bids` };
    data.push(point);
  }
  return data;
}

export function Bankroll({ snapshot, scope }: { snapshot: Snapshot | null; scope: string }) {
  const history = snapshot?.bankroll_history;
  const paper = snapshot?.ledger === "shadow";
  if (scope === "shadow" || (paper && scope === "all")) {
    if (paper && snapshot.ledger_available !== false) return <PaperEquity snapshot={snapshot} />;
    return <section className="panel bankroll-panel" aria-label="Paper equity">
      <div className="panel-heading"><h2>Paper equity</h2></div>
      <p className="bankroll-note">Paper ledger data is unavailable in this view.</p>
    </section>;
  }
  return <section className="panel bankroll-panel" aria-label="Kalshi bankroll history">
    <div className="panel-heading"><div><h2>Kalshi equity</h2>
      <p>Equity = Kalshi-reported cash + holdings value (so it includes unrealized P&amp;L) · USD · Live account only</p></div></div>
    <p className="bankroll-note">Latest observation for each UTC day over 90 days. Today updates as the engine reconciles accounts, including while this dashboard is closed. Missing days are breaks in the line. Triangles mark cash changes that recorded fills do not explain: deposits, withdrawals, or trading outside this bot.</p>
    {(!history || paper) && <p className="bankroll-note">Bankroll history unavailable.</p>}
    {!paper && history?.complete === false && <p className="bankroll-note" role="status">Loading earlier account evidence; more days appear over the next few updates.</p>}
    {!["live", "all"].includes(scope) ? <p className="bankroll-note">No Kalshi account bankroll for {modeLabel(scope)}. Select Live to inspect funded account evidence.</p> : !paper && (() => {
      const points = (history?.points || []).filter(p => p.mode === "live" && p.venue === "kalshi");
      const latest = points.at(-1), previous = points.at(-2);
      const { data, markers, flows } = liveCurve(points);
      return <article className="bankroll-card" aria-label="Kalshi live bankroll">
        <h3>Kalshi <span>LIVE</span></h3>
        <strong className="bankroll-value">{latest ? usd(latest.equity) : "—"}</strong>
        {latest ? <>
          <p>Cash {usd(latest.cash)} · Holdings {usd(latest.holdings)}</p>
          <p>Last reported: {latest.as_of} · {points.length} of 90 days recorded</p>
          <p>{latest.day === history?.end ? "Today’s balance is still updating." : "No observation for today; showing the last recorded balance."}{!snapshot?.engine_online ? " Engine offline; history retained." : ""}</p>
          {previous && <p>Change since {previous.day}: {signedUsd(Number(latest.equity) - Number(previous.equity))}{latest.flow ? `, of which ${signedUsd(latest.external_flow!)} is a transfer` : ""}</p>}
          {data.length > 1 && <LineChart data={data} markers={markers} zero={false} label={`Kalshi live equity by day, ${data.length} days, ${flows.length} cash transfers marked`} />}
          {flows.length > 0 && <details><summary>Cash transfers ({flows.length})</summary><div className="bankroll-table"><table>
            <thead><tr><th>UTC day</th><th>Unexplained cash change</th><th>Cash moved by fills</th></tr></thead>
            <tbody>{[...flows].reverse().map(p => <tr key={p.day}><td>{p.day}</td><td>{signedUsd(p.external_flow!)}</td><td>{signedUsd(p.trading_cash!)}</td></tr>)}</tbody>
          </table></div></details>}
          <details><summary>Daily balances ({points.length} days)</summary><div className="bankroll-table"><table>
            <thead><tr><th>UTC day</th><th>Cash</th><th>Holdings</th><th>Equity</th></tr></thead>
            <tbody>{[...points].reverse().map(p => <tr key={p.day}><td>{p.day}</td><td>{usd(p.cash)}</td><td>{usd(p.holdings)}</td><td>{usd(p.equity)}</td></tr>)}</tbody>
          </table></div></details>
        </> : <p>No recorded balance in this period. History starts when the engine reconciles the Kalshi account in live mode. An unavailable account is not a zero balance.</p>}
      </article>;
    })()}
  </section>;
}

function PaperEquity({ snapshot }: { snapshot: Snapshot | null }) {
  const history = snapshot?.realized_history ?? [];
  const start = snapshot?.paper_account?.starting_balance ?? null;
  const shadow = (snapshot?.positions || []).filter(p => p.mode === "shadow");
  const marked = shadow.filter(p => p.unrealized_pnl != null);
  const unrealized = shadow.length && marked.length === shadow.length
    ? marked.reduce((sum, p) => sum + Number(p.unrealized_pnl), 0) : shadow.length ? null : 0;
  const today = new Date().toISOString().slice(0, 10);
  const data = paperCurve(history, start, unrealized, today);
  const latest = data.at(-1);
  return <section className="panel bankroll-panel" aria-label="Paper equity">
    <div className="panel-heading"><div><h2>Paper equity</h2>
      <p>{start != null ? `Starting balance ${usd(start)} + realized P&L` : "Realized P&L since the paper ledger began"} · USD · Paper trading</p></div></div>
    <p className="bankroll-note">Each day ends at the cumulative realized P&amp;L of the paper ledger. The last point adds unrealized P&amp;L on open positions at fresh bids{unrealized == null ? "; some positions have no fresh bid, so it is left out" : ""}. Paper trading has no deposits or withdrawals.{start == null ? " The starting balance appears while the engine runs in paper trading." : ""}</p>
    {!history.length && unrealized === 0 ? <p className="bankroll-note">No realized paper trades yet.</p> : <article className="bankroll-card">
      <strong className="bankroll-value">{latest ? usd(latest.value) : "—"}</strong>
      {data.length > 1 && <LineChart data={data} zero={false} label={`Paper equity by day, ${data.length} points`} />}
    </article>}
  </section>;
}
