/**
 * One signal on one time axis: Pinnacle's move, the bot's stages and Kalshi's
 * quotes. Stages run from milliseconds (alert to decision) to a minute (exit),
 * so the axis is logarithmic in the time since the first event.
 */
export type Timeline = {
  stages: { label: string; time: number; cross_clock?: boolean }[];
  quotes: { time: number; bid: number; ask: number | null }[];
  markers: { label: string; time: number; price?: number | null }[];
  fair_cents: number | null;
  entry_price_cents: number | null;
  start: number | null;
  end: number | null;
};

const W = 760, LEFT = 44, RIGHT = 16, LABEL_ROWS = 3, ROW = 15, PRICE_TOP = 78, PRICE_H = 150, AXIS_Y = PRICE_TOP + PRICE_H + 18;
const TICKS_MS = [0, 10, 100, 1000, 10000, 60000, 600000];

export const offsetLabel = (ms: number) =>
  ms < 1 ? "0" : ms < 1000 ? `+${Math.round(ms)} ms` : ms < 60000 ? `+${(ms / 1000).toFixed(ms < 10000 ? 2 : 1)} s` : `+${(ms / 60000).toFixed(1)} min`;
const tickLabel = (ms: number) => (ms === 0 ? "0" : ms < 1000 ? `${ms} ms` : ms < 60000 ? `${ms / 1000} s` : `${ms / 60000} min`);

/** Time since the first event, on a log scale that keeps 0 at the left edge. */
export function scaleX(ms: number, spanMs: number) {
  const plot = W - LEFT - RIGHT;
  return LEFT + (Math.log10(1 + Math.max(0, ms)) / Math.log10(1 + Math.max(10, spanMs))) * plot;
}

export function SignalTimeline({ timeline }: { timeline: Timeline | null | undefined }) {
  if (!timeline || timeline.start == null || timeline.end == null || (!timeline.stages.length && !timeline.quotes.length)) {
    return <p>No timestamps recorded for this signal.</p>;
  }
  const t0 = timeline.start;
  const span = Math.max(10, (timeline.end - t0) * 1000);
  const x = (time: number) => scaleX((time - t0) * 1000, span);
  const prices = [
    ...timeline.quotes.flatMap(q => [q.bid, q.ask ?? q.bid]),
    ...(timeline.fair_cents != null ? [timeline.fair_cents] : []),
    ...(timeline.entry_price_cents != null ? [timeline.entry_price_cents] : []),
  ];
  const low = prices.length ? Math.floor(Math.min(...prices) - 1) : 0, high = prices.length ? Math.ceil(Math.max(...prices) + 1) : 100;
  const y = (cents: number) => PRICE_TOP + ((high - cents) / (high - low || 1)) * PRICE_H;
  const end = x(timeline.end);
  const steps = (key: "bid" | "ask") => timeline.quotes
    .filter(q => q[key] != null)
    .map((q, i, all) => `${i ? "L" : "M"}${x(q.time)},${y(q[key] as number)}${i < all.length - 1 ? ` L${x(all[i + 1].time)},${y(q[key] as number)}` : ` L${end},${y(q[key] as number)}`}`)
    .join(" ");
  const ticks = TICKS_MS.filter(ms => ms <= span * 1.05);
  const rows = [...timeline.stages.map(s => ({ ...s, kind: "stage" })), ...timeline.markers.map(m => ({ ...m, kind: "marker" }))]
    .sort((a, b) => a.time - b.time);
  return <div className="signal-timeline">
    <svg viewBox={`0 0 ${W} ${AXIS_Y + 14}`} role="img"
      aria-label={`Signal timeline: ${timeline.stages.map(s => `${s.label} ${offsetLabel((s.time - t0) * 1000)}`).join(", ")}`}>
      {ticks.map(ms => <g key={ms}>
        <line className="viz-grid" x1={scaleX(ms, span)} x2={scaleX(ms, span)} y1={PRICE_TOP} y2={PRICE_TOP + PRICE_H} />
        <text className="viz-axis" x={scaleX(ms, span)} y={AXIS_Y} textAnchor="middle">{tickLabel(ms)}</text>
      </g>)}
      {[low, Math.round((low + high) / 2), high].map(c => <text key={c} className="viz-axis" x={LEFT - 6} y={y(c) + 3} textAnchor="end">{c}¢</text>)}
      {timeline.fair_cents != null && <g>
        <line className="timeline-fair" x1={LEFT} x2={W - RIGHT} y1={y(timeline.fair_cents)} y2={y(timeline.fair_cents)} />
        <text className="timeline-note" x={W - RIGHT} y={y(timeline.fair_cents) - 4} textAnchor="end">Pinnacle fair {timeline.fair_cents}¢</text>
      </g>}
      {timeline.entry_price_cents != null && <g>
        <line className="timeline-entry" x1={LEFT} x2={W - RIGHT} y1={y(timeline.entry_price_cents)} y2={y(timeline.entry_price_cents)} />
        <text className="timeline-note" x={W - RIGHT} y={y(timeline.entry_price_cents) + 12} textAnchor="end">Entry limit {timeline.entry_price_cents}¢</text>
      </g>}
      {timeline.quotes.length > 0 && <>
        <path className="timeline-ask" d={steps("ask")} />
        <path className="timeline-bid" d={steps("bid")} />
      </>}
      {timeline.stages.map((s, i) => {
        const row = i % LABEL_ROWS, px = x(s.time);
        return <g key={`${s.label}-${i}`}>
          <line className={`timeline-stage${s.cross_clock ? " cross-clock" : ""}`} x1={px} x2={px} y1={8 + row * ROW + 4} y2={PRICE_TOP + PRICE_H} />
          <text className="timeline-label" x={px} y={8 + row * ROW} textAnchor={px > W - 120 ? "end" : px < LEFT + 60 ? "start" : "middle"}>{s.label}</text>
        </g>;
      })}
      {timeline.markers.map((m, i) => m.price != null && <path key={i} className="timeline-marker"
        d={`M${x(m.time)},${y(m.price) - 5} l5,5 l-5,5 l-5,-5 Z`}><title>{m.label}</title></path>)}
    </svg>
    <div className="timeline-key" aria-hidden="true">
      <span><i className="swatch ask" />Kalshi ask</span><span><i className="swatch bid" />Kalshi bid</span>
      <span><i className="swatch fair" />Pinnacle fair value</span><span><i className="swatch marker" />Book milestone</span>
    </div>
    <div className="table-wrap"><table aria-label="Signal events">
      <thead><tr><th>Since first event</th><th>Event</th></tr></thead>
      <tbody>{rows.map((r, i) => <tr key={i}><td>{offsetLabel((r.time - t0) * 1000)}</td>
        <td>{r.label}{"cross_clock" in r && r.cross_clock ? " (Pinnacle's clock; includes clock offset)" : ""}{"price" in r && r.price != null ? ` at ${r.price}¢` : ""}</td></tr>)}</tbody>
    </table></div>
  </div>;
}
