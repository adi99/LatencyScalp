import { ColumnChart, type Datum } from "./Charts";

export type MarkoutPoint = {
  horizon_ms: number;
  samples: number;
  mean_cents?: number;
  median_cents?: number;
  adverse_share?: number;
  mean_after_entry_fee_cents?: number | null;
};
export type MarkoutCurve = { fills: number; horizons: MarkoutPoint[] };
export type MarkoutReport = {
  note?: string;
  horizons_ms?: number[];
  entries?: MarkoutCurve | null;
  exits?: MarkoutCurve | null;
  by_sport?: (MarkoutCurve & { sport: string })[];
  by_reference_age?: (MarkoutCurve & { bucket: string })[];
  unclassified_samples?: number;
};

export const horizonLabel = (ms: number) => (ms < 1000 ? `${ms} ms` : `${ms / 1000} s`);
const cents = (v: number | null | undefined) =>
  v == null ? "—" : `${v > 0 ? "+" : ""}${v.toFixed(2).replace(/\.?0+$/, "") || "0"}¢`;
const axisCents = (v: number) => `${Number(v.toFixed(2))}¢`;
const share = (v: number | null | undefined) => (v == null ? "—" : `${Math.round(v * 100)}%`);
const human = (s: string) => s.replaceAll("_", " ");

/** The entry curve as chart data: one column per horizon, mean markout in cents. */
export function markoutColumns(curve: MarkoutCurve | null | undefined): Datum[] {
  return (curve?.horizons ?? [])
    .filter(p => p.samples > 0 && p.mean_cents != null)
    .map(p => ({
      key: String(p.horizon_ms), label: horizonLabel(p.horizon_ms), value: p.mean_cents as number,
      detail: `${p.samples} fills · median ${cents(p.median_cents)} · ${share(p.adverse_share)} adverse`,
    }));
}

function CurveTable({ label, rows, horizons }: {
  label: string; rows: { name: string; curve: MarkoutCurve }[]; horizons: number[];
}) {
  return <div className="table-wrap">
    <table aria-label={label}>
      <thead><tr><th>{label}</th><th>Entry fills</th>{horizons.map(h => <th key={h}>{horizonLabel(h)}</th>)}</tr></thead>
      <tbody>{rows.map(({ name, curve }) => <tr key={name}>
        <td>{human(name)}</td>
        <td>{curve.fills}</td>
        {horizons.map(h => {
          const p = curve.horizons.find(x => x.horizon_ms === h);
          const mean = p && p.samples ? p.mean_cents : null;
          return <td key={h} className={mean == null ? "" : mean > 0 ? "positive" : mean < 0 ? "negative" : ""}
            title={p && p.samples ? `${p.samples} fills · ${share(p.adverse_share)} adverse` : "No samples"}>{cents(mean)}</td>;
        })}
      </tr>)}</tbody>
    </table>
  </div>;
}

/**
 * Markout curves: how the Kalshi mid moved after each fill, in the fill's
 * favour. Positive after an entry means the market moved toward the bot's
 * position (the latency edge was real); negative means adverse selection.
 */
export function Markouts({ report }: { report: MarkoutReport | null | undefined }) {
  if (report == null) return null;
  const horizons = report.horizons_ms ?? [100, 1000, 5000, 30000];
  const entries = report.entries;
  const columns = markoutColumns(entries);
  const oneSecond = entries?.horizons.find(p => p.horizon_ms === 1000);
  return <section className="product-card markouts" aria-label="Markouts after fills">
    <h2>Markouts after entry fills</h2>
    <p>
      How far the Kalshi midpoint moved in the fill's favour 100 ms, 1 s, 5 s and 30 s after each entry fill,
      in cents per contract. Positive means the market moved toward the position: the price the bot bought was
      stale and the latency edge was real. Negative means adverse selection: whoever sold to the bot knew more.
      Midpoint markouts are not realized returns; exits pay the spread and fees.
    </p>
    {report.note ? <p className="notice warning">{report.note}</p> : !entries ? (
      <p>No entry markouts match these filters. They are recorded while the engine runs, for fills with a fresh Kalshi book.</p>
    ) : <>
      {oneSecond && oneSecond.samples > 0 && <p className="markout-headline">
        After 1 s: mean <strong className={(oneSecond.mean_cents ?? 0) >= 0 ? "positive" : "negative"}>{cents(oneSecond.mean_cents)}</strong>
        {" "}over {oneSecond.samples} entry fills, {share(oneSecond.adverse_share)} adverse
        {oneSecond.mean_after_entry_fee_cents != null && <> · {cents(oneSecond.mean_after_entry_fee_cents)} after the entry fee</>}.
      </p>}
      {columns.length > 0 && <ColumnChart data={columns} label="Mean entry markout by horizon" format={cents} axisFormat={axisCents} />}
      {!!report.by_reference_age?.length && <>
        <h3>By Pinnacle price age</h3>
        <p>If entries on older Pinnacle prices show lower or negative markouts, lower PINNODDS_ENTRY_MAX_AGE_SECONDS to the age where they turn negative.</p>
        <CurveTable label="Price age" horizons={horizons}
          rows={report.by_reference_age.map(r => ({ name: r.bucket, curve: r }))} />
      </>}
      {!!report.by_sport?.length && <>
        <h3>By sport</h3>
        <CurveTable label="Sport" horizons={horizons} rows={report.by_sport.map(r => ({ name: r.sport, curve: r }))} />
      </>}
    </>}
    {report.exits && <p>
      Exit fills ({report.exits.fills}): mean markout{" "}
      {report.exits.horizons.filter(p => p.samples).map(p => `${horizonLabel(p.horizon_ms)} ${cents(p.mean_cents)}`).join(" · ")}.
      Positive after an exit means the price kept moving the bot's way after it sold.
    </p>}
    {!!report.unclassified_samples && <p className="muted">
      {report.unclassified_samples} older samples recorded before fills stored their side are not included.
    </p>}
  </section>;
}
