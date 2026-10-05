import React, { useEffect, useState } from "react";
type Totals = {
  exit_fills: number;
  accounted_fills: number;
  missing_accounting: number;
  net_pnl: string | null;
  exit_fees: string;
  win_rate: number | null;
};
type Report = {
  summary: Totals;
  by_sport: (Totals & { sport: string; mode: string })[];
  daily: (Totals & { date: string })[];
  generated_at: string;
  demo?: boolean;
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
    fetch("/api/analytics?" + query)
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
      const r = await fetch("/api/exports/trades.csv?" + query);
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
  const max = Math.max(
    1,
    ...(report?.daily || []).map((d) => Math.abs(Number(d.net_pnl))),
  );
  return (
    <div className="product">
      <form
        className="product-card"
        onSubmit={(e) => {
          e.preventDefault();
          setQuery(new URLSearchParams({ start, end, mode, sport }).toString());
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
              {["all", "shadow", "demo", "live", "replay", "unknown"].map(
                (m) => (
                  <option key={m}>{m}</option>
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
          <section className="product-card">
            <h2>Daily realized exits</h2>
            <p>
              Daily sums of known exit P&L. Missing accounting is excluded; mode
              groups remain separate below.
            </p>
            {report.daily.some((d) => d.net_pnl !== null) ? (
              <svg
                className="analytics-chart"
                viewBox="0 0 800 180"
                role="img"
                aria-label="Daily net profit or loss from recorded exit fills"
              >
                <line x1="0" x2="800" y1="90" y2="90" stroke="#cad8cf" />
                {report.daily.map((d, i) => {
                  const w = 800 / report.daily.length,
                    h = (Math.abs(Number(d.net_pnl)) / max) * 75;
                  return d.net_pnl === null ? null : (
                    <rect
                      key={d.date}
                      x={i * w + 2}
                      width={Math.max(1, w - 4)}
                      y={Number(d.net_pnl) >= 0 ? 90 - h : 90}
                      height={Math.max(1, h)}
                      fill={Number(d.net_pnl) >= 0 ? "#32765c" : "#b7645a"}
                    >
                      <title>
                        {d.date}: {money(d.net_pnl)} ({d.accounted_fills}/
                        {d.exit_fills} accounted)
                      </title>
                    </rect>
                  );
                })}
              </svg>
            ) : (
              <p>No accounted exits match these filters.</p>
            )}
          </section>
          <section className="product-card">
            <h2>Performance by sport</h2>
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
                      <td>{r.mode}</td>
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
                        <td>{r.mode}</td>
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
          <p className="product-help">
            Snapshot generated {new Date(report.generated_at).toLocaleString()}.
            Export uses the applied filters.{" "}
            {report.demo ? "Synthetic preview data." : ""}
          </p>
        </>
      )}
    </div>
  );
}
