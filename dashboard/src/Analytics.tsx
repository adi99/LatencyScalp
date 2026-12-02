import { useEffect, useState } from "react";
import { BarList, ChartTable, ColumnChart, DonutChart, LineChart, PnlKey, type Datum } from "./Charts";
import { modeLabel } from "./modes";
import { apiFetch } from "./session";
import { Markouts, type MarkoutReport } from "./Markouts";
import { Funnel, type FunnelReport } from "./Funnel";
type Totals = {
  exit_fills: number;
  accounted_fills: number;
  missing_accounting: number;
  net_pnl: string | null;
  exit_fees: string;
  win_rate: number | null;
};
type Distribution = {
  samples: number;
  p50: number | null;
  p95: number | null;
  p99: number | null;
};
type FillComparison = {
  orders: number;
  filled: number;
  fill_rate: number | null;
};
type Competition = {
  signal_count: number;
  competing_trade_signals: number;
  competing_trade_rate: number | null;
  depth_pulled_signals: number;
  alert_to_competing_trade_ms: Distribution;
  beaten: FillComparison;
  clear: FillComparison;
  by_sport: {
    sport: string;
    signals: number;
    competed: number;
    rate: number;
    after_alert_ms: Distribution;
  }[];
  recent: {
    signal_id: string;
    time: number | null;
    ticker: string | null;
    sport: string;
    price_cents: number | null;
    quantity: number | null;
    limit_cents: number | null;
    after_alert_ms: number | null;
    before_our_order: boolean | null;
  }[];
};
type Report = {
  ledger?: "live" | "shadow";
  summary: Totals;
  by_sport: (Totals & { sport: string; mode: string })[];
  daily: (Totals & { date: string })[];
  by_reference_age?: (Totals & { bucket: string })[];
  markouts?: MarkoutReport | null;
  funnel?: FunnelReport | null;
  skips?: { stage: string; reason: string; count: number }[];
  generated_at: string;
  latency_note?: string;
  verification_note?: string;
  latency: null | {
    signal_count: number;
    incomplete_signals: number;
    latency_ms: Record<
      string,
      {
        samples: number;
        p50: number | null;
        p95: number | null;
        p99: number | null;
      }
    >;
    outcomes: Record<string, number>;
    clock_basis: Record<string, string>;
    clock_skew_samples: Record<string, number>;
  };
  competition: null | Competition;
  verification:
    | null
    | {
        provider: string;
        stage: string;
        verification_mode: string;
        mode: string;
        reason: string;
        verified: boolean;
        count: number;
      }[];
};
const money = (value: string | null) =>
  value == null
    ? "Unavailable"
    : new Intl.NumberFormat("en-US", {
        style: "currency",
        currency: "USD",
      }).format(Number(value));
const human = (value: string) => value.replaceAll("_", " ");
// "2026-10-18" -> "Oct 18", read as the UTC day it is.
const shortDate = (day: string) =>
  new Date(`${day}T00:00:00Z`).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
const percent = (value: number | null) =>
  value == null ? "—" : (value * 100).toFixed(1) + "%";
const ms = (value: number | null) =>
  value == null ? "—" : Math.round(value).toLocaleString() + " ms";
const ordered = (value: boolean | null) =>
  value == null ? "No order sent" : value ? "Before ours" : "After ours";

function CompetitionSection({ data }: { data: Competition }) {
  const timing = data.alert_to_competing_trade_ms;
  const gap =
    data.beaten.fill_rate != null && data.clear.fill_rate != null
      ? data.clear.fill_rate - data.beaten.fill_rate
      : null;
  return (
    <>
      <div className="stats-grid">
        <section className="stat-card">
          <div>Signals where someone traded first</div>
          <strong>{percent(data.competing_trade_rate)}</strong>
          <small>
            {data.competing_trade_signals} of {data.signal_count} signals ·{" "}
            {data.depth_pulled_signals} also saw ask size pulled
          </small>
        </section>
        <section className="stat-card">
          <div>Time to the competing trade</div>
          <strong>{ms(timing.p50)}</strong>
          <small>
            Median after alert receipt · p95 {ms(timing.p95)} ·{" "}
            {timing.samples} samples
          </small>
        </section>
        <section className="stat-card">
          <div>Our fill rate when beaten</div>
          <strong>{percent(data.beaten.fill_rate)}</strong>
          <small>
            {data.beaten.filled} of {data.beaten.orders} orders sent after a
            competing trade filled
          </small>
        </section>
        <section className="stat-card">
          <div>Our fill rate when clear</div>
          <strong>{percent(data.clear.fill_rate)}</strong>
          <small>
            {data.clear.filled} of {data.clear.orders} orders
            {gap != null && gap > 0
              ? " · " + (gap * 100).toFixed(1) + " points better than when beaten"
              : ""}
          </small>
        </section>
      </div>
      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              {[
                "Sport",
                "Signals",
                "Someone traded first",
                "Median time",
                "p95",
              ].map((h) => (
                <th key={h}>{h}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {data.by_sport.map((r) => (
              <tr key={r.sport}>
                <td>{human(r.sport)}</td>
                <td>{r.signals}</td>
                <td>
                  <span
                    className="rate-bar"
                    role="img"
                    aria-label={percent(r.rate) + " of signals"}
                  >
                    <span style={{ width: Math.min(100, r.rate * 100) + "%" }} />
                  </span>
                  {percent(r.rate)}
                  <small>
                    {r.competed} of {r.signals}
                  </small>
                </td>
                <td>{ms(r.after_alert_ms.p50)}</td>
                <td>{ms(r.after_alert_ms.p95)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <h3>Recent competing trades</h3>
      {data.recent.length ? (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                {[
                  "Time",
                  "Market",
                  "Their trade",
                  "Our limit",
                  "After alert",
                  "Relative to our order",
                ].map((h) => (
                  <th key={h}>{h}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {data.recent.map((r) => (
                <tr key={r.signal_id}>
                  <td>
                    {r.time == null
                      ? "—"
                      : new Date(r.time * 1000).toLocaleString()}
                  </td>
                  <td>
                    {r.ticker || "Unknown"}
                    <small>{human(r.sport)}</small>
                  </td>
                  <td>
                    {r.quantity ?? "—"} @{" "}
                    {r.price_cents == null ? "—" : r.price_cents + "¢"}
                  </td>
                  <td>{r.limit_cents == null ? "—" : r.limit_cents + "¢"}</td>
                  <td>{ms(r.after_alert_ms)}</td>
                  <td>
                    <span
                      className={
                        "order-badge " +
                        (r.before_our_order == null
                          ? "none"
                          : r.before_our_order
                            ? "beaten"
                            : "clear")
                      }
                    >
                      {ordered(r.before_our_order)}
                    </span>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <p>No competing trades were observed for these signals.</p>
      )}
    </>
  );
}
const date = (days: number) =>
  new Date(Date.now() - days * 86400000).toISOString().slice(0, 10);

export function Analytics() {
  const [start, setStart] = useState(date(29)),
    [end, setEnd] = useState(date(0)),
    [mode, setMode] = useState("all"),
    [sport, setSport] = useState("");
  const [query, setQuery] = useState(
    new URLSearchParams({
      start: date(29),
      end: date(0),
      mode: "all",
    }).toString(),
  );
  const [report, setReport] = useState<Report | null>(null),
    [error, setError] = useState(""),
    [busy, setBusy] = useState(false);
  useEffect(() => {
    let current = true;
    setBusy(true);
    setReport(null);
    setError("");
    apiFetch("/api/analytics?" + query)
      .then(async (r) => {
        if (!r.ok) throw Error(await r.text());
        return r.json();
      })
      .then((data) => {
        if (current) setReport(data);
      })
      .catch((e) => {
        if (current) setError(e.message);
      })
      .finally(() => {
        if (current) setBusy(false);
      });
    return () => {
      current = false;
    };
  }, [query]);
  async function download() {
    setBusy(true);
    setError("");
    try {
      const params = new URLSearchParams(query);
      if (report?.ledger) params.set("ledger", report.ledger);
      const r = await apiFetch("/api/exports/trades.csv?" + params);
      if (!r.ok) throw Error(await r.text());
      const url = URL.createObjectURL(await r.blob());
      const a = document.createElement("a");
      a.href = url;
      a.download = "latencyscalp-exit-fills.csv";
      a.click();
      setTimeout(() => URL.revokeObjectURL(url), 10000);
    } catch (e) {
      setError((e as Error).message);
    } finally {
      setBusy(false);
    }
  }
  const daily: Datum[] = (report?.daily || [])
    .filter((d) => d.net_pnl !== null)
    .map((d) => ({
      key: d.date, label: shortDate(d.date), value: Number(d.net_pnl),
      detail: `${d.accounted_fills} of ${d.exit_fills} exit fills accounted`,
    }));
  let running = 0;
  const cumulative: Datum[] = daily.map((d) => ({ ...d, value: (running += d.value) }));
  const byAge: Datum[] = (report?.by_reference_age || [])
    .filter((r) => r.net_pnl !== null)
    .map((r) => ({ key: r.bucket, label: r.bucket, value: Number(r.net_pnl), detail: `${r.exit_fills} exit fills` }));
  const bySport: Datum[] = (report?.by_sport || [])
    .filter((r) => r.net_pnl !== null)
    .map((r) => ({
      key: r.sport + r.mode, label: `${human(r.sport)} · ${modeLabel(r.mode)}`, value: Number(r.net_pnl),
      detail: `${r.exit_fills} exit fills, ${percent(r.win_rate)} positive`,
    }))
    .sort((a, b) => b.value - a.value);
  const skipRows: Datum[] = [...(report?.skips || [])]
    .sort((a, b) => b.count - a.count)
    .map((r) => ({
      key: r.stage + r.reason, value: r.count,
      label: `${human(r.reason)} (${r.stage === "submission" ? "before sending" : "evaluation"})`,
    }));
  // Eight reasons stay readable; the long tail folds into one row.
  const skipChart = skipRows.length > 9
    ? [...skipRows.slice(0, 8), {
        key: "other", label: `Other (${skipRows.length - 8} reasons)`,
        value: skipRows.slice(8).reduce((sum, r) => sum + r.value, 0),
      }]
    : skipRows;
  return (
    <div className="product">
      <form
        className="product-card"
        onSubmit={(e) => {
          e.preventDefault();
          setQuery(
            new URLSearchParams({ start, end, mode, sport }).toString(),
          );
        }}
      >
        <h2>Historical performance</h2>
        <p>
          Dates use UTC. Results count executed exit fills, including partial
          exits. They are not account equity or a count of round-trip trades.
        </p>
        <div className="analytics-filters">
          <label>
            From (UTC)
            <input
              type="date"
              required
              value={start}
              onChange={(e) => setStart(e.target.value)}
            />
          </label>
          <label>
            Through (UTC)
            <input
              type="date"
              required
              value={end}
              onChange={(e) => setEnd(e.target.value)}
            />
          </label>
          <label>
            Operating mode
            <select value={mode} onChange={(e) => setMode(e.target.value)}>
              {["all", "shadow", "live", "replay", "unknown"].map(
                (m) => (
                  <option key={m} value={m}>{m === "all" ? "All modes" : modeLabel(m)}</option>
                ),
              )}
            </select>
          </label>
          <label>
            Sport
            <select value={sport} onChange={(e) => setSport(e.target.value)}>
              <option value="">All sports</option>
              {[
                "soccer",
                "tennis",
                "basketball",
                "ice_hockey",
                "american_football",
                "baseball",
                "rugby",
                "volleyball",
                "esports",
                "unknown",
              ].map((s) => (
                <option value={s} key={s}>
                  {human(s)}
                </option>
              ))}
            </select>
          </label>
        </div>
        <div className="product-actions">
          <button className="primary" disabled={busy}>
            Apply filters
          </button>
          <button type="button" disabled={busy || !report} onClick={download}>
            Export exit fills CSV
          </button>
        </div>
      </form>
      {error && (
        <div className="notice warning" role="alert">
          {error}
        </div>
      )}
      {busy && (
        <div className="notice" role="status">
          Loading historical data…
        </div>
      )}
      {report && (
        <>
          <div className="stats-grid">
            <section className="stat-card">
              <div>Known realized exit P&L</div>
              <strong>{money(report.summary.net_pnl)}</strong>
              <small>
                {report.summary.accounted_fills} of {report.summary.exit_fills}{" "}
                exit fills have complete accounting
              </small>
            </section>
            <section className="stat-card">
              <div>Positive exit fills</div>
              <strong>
                {report.summary.win_rate == null
                  ? "—"
                  : (report.summary.win_rate * 100).toFixed(1) + "%"}
              </strong>
              <small>Denominator: fills with known net P&L</small>
            </section>
            <section className="stat-card">
              <div>Recorded exit fees</div>
              <strong>{money(report.summary.exit_fees)}</strong>
              <small>Entry fees are already allocated in known net P&L</small>
            </section>
            <section className="stat-card">
              <div>Missing accounting</div>
              <strong>{report.summary.missing_accounting}</strong>
              <small>Excluded from P&L and positive-fill rate</small>
            </section>
          </div>
          {daily.length ? (
            <div className="viz-pair">
              <section className="product-card">
                <h2>Cumulative realized P&L</h2>
                <p>Running total of known exit P&L over the selected dates, by UTC day.</p>
                <LineChart data={cumulative} label="Cumulative realized profit or loss by day" />
                <ChartTable data={cumulative} columns={["Day (UTC)", "Running total"]} />
              </section>
              <section className="product-card">
                <h2>Daily realized P&L</h2>
                <p>Known exit P&L per UTC day. Missing accounting is excluded.</p>
                <PnlKey />
                <ColumnChart data={daily} label="Daily realized profit or loss" />
                <ChartTable data={daily} columns={["Day (UTC)", "Net P&L"]} />
              </section>
            </div>
          ) : (
            <section className="product-card">
              <h2>Daily realized P&L</h2>
              <p>No accounted exits match these filters.</p>
            </section>
          )}
          {!!report.by_reference_age?.length && (
            <section className="product-card">
              <h2>Performance by Pinnacle price age</h2>
              <p>
                How old the oldest Pinnacle price behind each entry was when its
                order was sent. If older prices lose more than newer ones, the
                edges they showed were partly stale; lower
                PINNODDS_ENTRY_MAX_AGE_SECONDS to the age where results turn.
                Entries from before this was recorded are Unknown.
              </p>
              {!!byAge.length && <><PnlKey /><BarList data={byAge} label="Known net profit or loss by Pinnacle price age" /></>}
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      {[
                        "Price age",
                        "Exit fills",
                        "Accounted",
                        "Known net P&L",
                        "Positive fills",
                        "Exit fees",
                      ].map((h) => (
                        <th key={h}>{h}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {report.by_reference_age.map((r) => (
                      <tr key={r.bucket}>
                        <td>{r.bucket}</td>
                        <td>{r.exit_fills}</td>
                        <td>{r.accounted_fills}</td>
                        <td>{money(r.net_pnl)}</td>
                        <td>{percent(r.win_rate)}</td>
                        <td>{money(r.exit_fees)}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </section>
          )}
          <Funnel report={report.funnel} />
          <Markouts report={report.markouts} />
          <section className="product-card">
            <h2>Skipped entries</h2>
            <p>
              Why candidate entries were not sent. Many stale-price skips
              (stale_pinnacle_reference, stale_pinnacle_signal) point to the
              Pinnacle feed; few, while edges still vanish, point to losing the
              race (see Competition). Evaluation skips are kept only while
              event capture is enabled.
            </p>
            {report.skips?.length ? (
              <>
              <div className="viz-split">
                <DonutChart data={skipRows} label="Share of skipped entries by reason" total="Skipped entries" />
                <BarList data={skipChart} single label="Skipped entries by reason" format={(n) => n.toLocaleString()} />
              </div>
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      {["Stage", "Reason", "Entries"].map((h) => (
                        <th key={h}>{h}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {report.skips.map((r) => (
                      <tr key={r.stage + r.reason}>
                        <td>{r.stage === "submission" ? "Before sending" : "Evaluation"}</td>
                        <td>{human(r.reason)}</td>
                        <td>{r.count.toLocaleString()}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
              </>
            ) : (
              <p>No skipped entries match these filters.</p>
            )}
          </section>
          <section className="product-card">
            <h2>Performance by sport</h2>
            {!!bySport.length && <><PnlKey /><BarList data={bySport} label="Known net profit or loss by sport and mode" /></>}
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    {[
                      "Sport",
                      "Mode",
                      "Exit fills",
                      "Accounted",
                      "Known net P&L",
                      "Positive fills",
                      "Exit fees",
                    ].map((h) => (
                      <th key={h}>{h}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {report.by_sport.map((r) => (
                    <tr key={r.sport + r.mode}>
                      <td>{human(r.sport)}</td>
                      <td>{modeLabel(r.mode)}</td>
                      <td>{r.exit_fills}</td>
                      <td>{r.accounted_fills}</td>
                      <td>{money(r.net_pnl)}</td>
                      <td>
                        {r.win_rate == null
                          ? "—"
                          : (r.win_rate * 100).toFixed(1) + "%"}
                      </td>
                      <td>{money(r.exit_fees)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </section>
          <details className="advanced-section">
            <summary>Advanced: execution latency, competition and verification</summary>
          <section className="product-card">
            <h2>Execution latency</h2>
            <p>
              Durable timing evidence for signals received in this date range.
              Source-to-decision and exchange-fill-to-receipt use different
              machines’ clocks; they include clock offset.
            </p>
            {report.latency ? (
              <>
                <p>
                  {report.latency.signal_count} signals ·{" "}
                  {report.latency.incomplete_signals} with incomplete evidence
                </p>
                <div className="table-wrap">
                  <table>
                    <thead>
                      <tr>
                        {[
                          "Stage",
                          "Samples",
                          "p50 (ms)",
                          "p95 (ms)",
                          "p99 (ms)",
                        ].map((h) => (
                          <th key={h}>{h}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {Object.entries(report.latency.latency_ms).map(
                        ([key, value]) => (
                          <tr key={key}>
                            <td title={report.latency?.clock_basis[key]}>
                              {human(key)}
                            </td>
                            <td>{value.samples}</td>
                            {[value.p50, value.p95, value.p99].map((v, i) => (
                              <td key={i}>{v == null ? "—" : v.toFixed(2)}</td>
                            ))}
                          </tr>
                        ),
                      )}
                    </tbody>
                  </table>
                </div>
                <p>
                  Observed outcomes:{" "}
                  {Object.entries(report.latency.outcomes)
                    .map(([k, v]) => `${human(k)}: ${v}`)
                    .join(" · ")}
                </p>
                <p>
                  Excluded clock-skew samples:{" "}
                  {Object.entries(report.latency.clock_skew_samples)
                    .map(([k, v]) => `${human(k)}: ${v}`)
                    .join(" · ")}
                </p>
              </>
            ) : (
              <p>
                {report.latency_note ||
                  "No persisted timing evidence matches. Missing samples are not zero latency."}
              </p>
            )}
          </section>
          <section className="product-card">
            <h2>Competition</h2>
            <p>
              Public Kalshi trades that bought the same contract
              at or below our entry limit after a Pinnacle alert, before our
              order was sent:
              someone else acted on the same mispricing first. Watched from the
              decision until submission; measurement only, never a trading
              input. Fill comparisons use only sent orders with complete
              evidence.
            </p>
            {report.competition ? (
              <CompetitionSection data={report.competition} />
            ) : (
              <p>
                {report.latency_note ||
                  "No persisted competition evidence matches. The engine records it while latency tracking runs."}
              </p>
            )}
          </section>
          <section className="product-card">
            <h2>Verification outcomes</h2>
            <p>
              Recorded checks, not unique trades. A signal may be checked at
              multiple stages. Snapshot confirmation does not guarantee an entry
              or a profit. Historical records without operating mode or sport
              remain unknown.
            </p>
            {report.verification ? (
              <div className="table-wrap">
                <table>
                  <thead>
                    <tr>
                      {[
                        "Provider / stage",
                        "Mode",
                        "Verification",
                        "Result",
                        "Checks",
                      ].map((h) => (
                        <th key={h}>{h}</th>
                      ))}
                    </tr>
                  </thead>
                  <tbody>
                    {report.verification.map((r, i) => (
                      <tr key={i}>
                        <td>
                          {human(r.provider)}
                          <small>{human(r.stage)}</small>
                        </td>
                        <td>{modeLabel(r.mode)}</td>
                        <td>{r.verification_mode}</td>
                        <td>
                          {r.verified ? "Confirmed" : "Not confirmed"} ·{" "}
                          {human(r.reason)}
                        </td>
                        <td>{r.count}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : (
              <p>
                {report.verification_note ||
                  "No recorded verification checks match. Event capture must be enabled to retain future checks."}
              </p>
            )}
          </section>
          </details>
          <p className="product-help">
            Snapshot generated {new Date(report.generated_at).toLocaleString()}.
            Export uses the applied filters.
          </p>
        </>
      )}
    </div>
  );
}
