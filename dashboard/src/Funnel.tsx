import { useState } from "react";

export type FunnelStep = {
  key: string; label: string; passed: number; stopped: number; reasons: { reason: string; count: number }[];
};
export type NearMiss = {
  time: string | null; ticker: string | null; team: string | null; sport: string | null; fair_cents: number | null;
  bid_cents: number | null; ask_cents: number | null; net_edge_cents: number | null; minimum_edge_cents: number | null;
};
export type FunnelReport = {
  evaluated: number;
  /** Evaluations plus alerts stopped before any market was evaluated; absent in older engines. */
  considered?: number;
  steps: FunnelStep[];
  outcomes: { orders_sent: number | null; orders_filled: number | null; exit_fills: number | null; profitable_exit_fills: number | null };
  near_miss_cents: number;
  near_miss_count: number | string;
  near_misses: NearMiss[];
};

const count = (v: number | null | undefined) => (v == null ? "—" : new Intl.NumberFormat("en-US").format(v));
const pct = (part: number, whole: number) => (whole ? `${((part / whole) * 100).toFixed(part / whole < 0.01 ? 2 : 1)}%` : "—");
const human = (s: string) => s.replaceAll("_", " ");
const cents = (v: number | null | undefined) => (v == null ? "—" : `${Number(v.toFixed(2))}¢`);

/** The step that loses the most evaluations: where to look first. */
export function biggestLoss(steps: FunnelStep[]) {
  return steps.reduce<FunnelStep | null>((top, s) => (s.stopped > (top?.stopped ?? 0) ? s : top), null);
}

export function Funnel({ report }: { report: FunnelReport | null | undefined }) {
  const [open, setOpen] = useState<string | null>(null);
  if (report === undefined) return null;
  if (report === null) {
    return <section className="product-card funnel" aria-label="Opportunity funnel">
      <h2>Opportunity funnel</h2>
      <p>No strategy evaluations recorded for these filters. The funnel needs event capture, which records every evaluation.</p>
    </section>;
  }
  const total = report.considered ?? report.evaluated;
  const top = biggestLoss(report.steps);
  const { outcomes } = report;
  return <section className="product-card funnel" aria-label="Opportunity funnel">
    <h2>Opportunity funnel</h2>
    <p>
      How many Pinnacle alerts and market evaluations (one per market per alert) got through each check, in pipeline order. Select a
      step to see why the others stopped. {top && <>Most are lost at <strong>{top.label.toLowerCase()}</strong> ({count(top.stopped)} of {count(total)}).</>}
    </p>
    <ol className="funnel-steps">
      <li className="funnel-step">
        <div className="funnel-row static"><span className="funnel-label">{report.considered == null ? "Markets evaluated" : "Alerts and markets considered"}</span>
          <span className="funnel-bar"><span style={{ width: "100%" }} /></span><span className="funnel-count">{count(total)}</span></div>
      </li>
      {report.steps.map(step => {
        const expanded = open === step.key;
        return <li key={step.key} className="funnel-step">
          <button className="funnel-row" aria-expanded={expanded} aria-controls={`funnel-${step.key}`}
            onClick={() => setOpen(expanded ? null : step.key)}>
            <span className="funnel-label">{step.label}</span>
            <span className="funnel-bar" aria-hidden="true"><span style={{ width: total ? `${Math.max(0.5, (step.passed / total) * 100)}%` : "0%" }} /></span>
            <span className="funnel-count">{count(step.passed)} <small>({pct(step.passed, total)})</small></span>
            <span className="funnel-lost">{step.stopped ? `−${count(step.stopped)}` : "—"}</span>
          </button>
          {expanded && <div id={`funnel-${step.key}`} className="funnel-detail">
            {step.reasons.length ? <ul>{step.reasons.map(r => <li key={r.reason}><span>{human(r.reason)}</span><strong>{count(r.count)}</strong></li>)}</ul>
              : <p>Nothing stopped here.</p>}
            {step.key === "edge" && <NearMisses report={report} />}
          </div>}
        </li>;
      })}
    </ol>
    <div className="funnel-outcomes" aria-label="Orders and exits">
      <div><span>Entry orders sent</span><strong>{count(outcomes.orders_sent)}</strong></div>
      <div><span>Entry orders filled</span><strong>{count(outcomes.orders_filled)}</strong>
        {outcomes.orders_sent ? <small>{pct(outcomes.orders_filled ?? 0, outcomes.orders_sent)} of sent</small> : null}</div>
      <div><span>Exit fills in profit</span><strong>{count(outcomes.profitable_exit_fills)}</strong>
        {outcomes.exit_fills ? <small>of {count(outcomes.exit_fills)} accounted exit fills</small> : null}</div>
    </div>
    <p className="muted">Orders and fills are counted in their own units: one evaluation can send several orders, and an order can fill in parts. Entries still queued, expired or deduplicated after the final check are not shown as a step.</p>
  </section>;
}

function NearMisses({ report }: { report: FunnelReport }) {
  return <div className="near-misses">
    <h3>Near misses</h3>
    <p>Edge rejections within {report.near_miss_cents}¢ of the minimum net edge: {count(typeof report.near_miss_count === "number" ? report.near_miss_count : null)}{typeof report.near_miss_count === "string" ? report.near_miss_count : ""}. Many of these suggest the threshold, not the market, is the limit; few suggest Kalshi is pricing close to Pinnacle.</p>
    {report.near_misses.length > 0 && <div className="table-wrap"><table aria-label="Near misses">
      <thead><tr><th>Time</th><th>Market</th><th>Fair</th><th>Bid / ask</th><th>Net edge</th><th>Minimum</th></tr></thead>
      <tbody>{report.near_misses.map((m, i) => <tr key={i}>
        <td>{m.time ? new Date(m.time).toLocaleString() : "—"}</td>
        <td><strong>{m.team || m.ticker}</strong>{m.sport && <div className="muted">{human(m.sport)}</div>}</td>
        <td>{cents(m.fair_cents)}</td><td>{m.bid_cents ?? "—"} / {m.ask_cents ?? "—"}</td>
        <td>{cents(m.net_edge_cents)}</td><td>{cents(m.minimum_edge_cents)}</td>
      </tr>)}</tbody>
    </table></div>}
  </div>;
}
