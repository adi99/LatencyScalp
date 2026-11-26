// Shared charts. One look everywhere: thin marks with rounded data ends,
// hairline grid, a readout on hover and keyboard focus, and the values also
// reachable without hovering (the page's tables, or a "Show table" view).
// Profit is blue and loss is red: a diverging pair, not the status colours.
import { useEffect, useId, useRef, useState, type CSSProperties } from "react";

// gap: do not join this point to the previous one (missing days stay visible as breaks).
export type Datum = { key: string; label: string; value: number; detail?: string; gap?: boolean };
type Readout = { x: number; y: number; title: string; value: string; detail?: string };

const PLOT = { left: 52, right: 12, top: 14, bottom: 30 };

/** A per-chart id prefix that is safe inside url(#…). */
function useGradientId() {
  return `viz${useId().replace(/[^a-zA-Z0-9_-]/g, "")}`;
}
/** Stagger index for entrance animations (a CSS custom property). */
const order = (i: number, extra: CSSProperties = {}) => ({ ...extra, "--i": i }) as CSSProperties;

export const usd = (value: number) =>
  new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" }).format(value);
const compactUsd = (value: number) =>
  Math.abs(value) >= 10000
    ? new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", notation: "compact" }).format(value)
    : new Intl.NumberFormat("en-US", { style: "currency", currency: "USD", maximumFractionDigits: Math.abs(value) < 10 ? 2 : 0 }).format(value);

/** Clean axis ticks spanning [min, max], always including zero. */
export function niceTicks(min: number, max: number, count = 4): number[] {
  const low = Math.min(0, min), high = Math.max(0, max);
  const span = high - low || Math.abs(high) || 1;
  const raw = span / count, magnitude = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * magnitude).find((s) => s >= raw) ?? raw;
  const ticks = [];
  for (let t = Math.floor(low / step) * step; t <= Math.ceil(high / step) * step + step / 2; t += step) {
    ticks.push(Math.round(t / step) * step);
  }
  return ticks;
}

/** Clean ticks spanning [min, max] without forcing zero in, for levels such as account equity. */
export function rangeTicks(min: number, max: number, count = 4): number[] {
  const pad = (max - min) * 0.1 || Math.abs(max) * 0.01 || 1;
  const low = min - pad, high = max + pad;
  const raw = (high - low) / count, magnitude = 10 ** Math.floor(Math.log10(raw));
  const step = [1, 2, 2.5, 5, 10].map((m) => m * magnitude).find((s) => s >= raw) ?? raw;
  const ticks = [];
  for (let t = Math.floor(low / step) * step; t <= Math.ceil(high / step) * step + step / 2; t += step) {
    ticks.push(Number((Math.round(t / step) * step).toFixed(10)));
  }
  return ticks;
}

/** A bar path with a 4px rounded data end and a square end at the baseline. */
function barPath(x: number, width: number, base: number, end: number): string {
  const r = Math.min(4, width / 2, Math.abs(base - end));
  if (end <= base) {
    return `M${x},${base}V${end + r}Q${x},${end} ${x + r},${end}H${x + width - r}Q${x + width},${end} ${x + width},${end + r}V${base}Z`;
  }
  return `M${x},${base}V${end - r}Q${x},${end} ${x + r},${end}H${x + width - r}Q${x + width},${end} ${x + width},${end - r}V${base}Z`;
}

function useWidth(fallback = 640) {
  const ref = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(fallback);
  useEffect(() => {
    const element = ref.current;
    if (!element || typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(([entry]) => {
      if (entry.contentRect.width > 0) setWidth(Math.round(entry.contentRect.width));
    });
    observer.observe(element);
    return () => observer.disconnect();
  }, []);
  return [ref, width] as const;
}

function Tooltip({ readout }: { readout: Readout | null }) {
  if (!readout) return null;
  return (
    // Clamped in CSS as well: right after a resize the measured width can lag a frame.
    <div className="viz-tooltip" role="status" style={{ left: `max(0px, min(${readout.x}px, calc(100% - 150px)))`, top: readout.y }}>
      <strong>{readout.value}</strong>
      <span>{readout.title}</span>
      {readout.detail && <small>{readout.detail}</small>}
    </div>
  );
}

/** Columns over an ordered axis (days, exits), on one baseline at zero. */
export function ColumnChart({ data, label, height = 200, format = usd, axisFormat = compactUsd }: {
  data: Datum[]; label: string; height?: number; format?: (value: number) => string;
  axisFormat?: (value: number) => string;
}) {
  const [ref, width] = useWidth();
  const gid = useGradientId();
  const [active, setActive] = useState<number | null>(null);
  const values = data.length ? data.map((d) => d.value) : [0];
  const ticks = niceTicks(Math.min(...values), Math.max(...values));
  const low = ticks[0], high = ticks[ticks.length - 1];
  const plotWidth = Math.max(40, width - PLOT.left - PLOT.right), plotHeight = height - PLOT.top - PLOT.bottom;
  const y = (value: number) => PLOT.top + ((high - value) / (high - low || 1)) * plotHeight;
  const band = plotWidth / Math.max(1, data.length);
  // Capped at 24px; touching bars keep a 2px surface gap.
  const barWidth = Math.max(1, Math.min(24, band - 2));
  const every = Math.max(1, Math.ceil(data.length / Math.max(2, Math.floor(plotWidth / 90))));
  const point = active == null ? null : data[active];
  const readout: Readout | null = point && active != null ? {
    x: Math.min(width - 150, Math.max(0, PLOT.left + active * band + band / 2 - 70)),
    y: Math.max(0, Math.min(y(point.value), y(0)) - 62),
    title: point.label, value: format(point.value), detail: point.detail,
  } : null;
  return (
    <div className="viz" ref={ref}>
      <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={label}>
        <defs>
          <linearGradient id={`${gid}-up`} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" className="viz-stop-up-a" />
            <stop offset="100%" className="viz-stop-up-b" />
          </linearGradient>
          <linearGradient id={`${gid}-down`} x1="0" y1="1" x2="0" y2="0">
            <stop offset="0%" className="viz-stop-down-a" />
            <stop offset="100%" className="viz-stop-down-b" />
          </linearGradient>
        </defs>
        {ticks.map((tick) => (
          <g key={tick}>
            <line className={tick === 0 ? "viz-baseline" : "viz-grid"} x1={PLOT.left} x2={width - PLOT.right} y1={y(tick)} y2={y(tick)} />
            <text className="viz-axis" x={PLOT.left - 8} y={y(tick) + 4} textAnchor="end">{axisFormat(tick)}</text>
          </g>
        ))}
        {data.map((d, i) => {
          const x = PLOT.left + i * band + (band - barWidth) / 2;
          return (
            <g key={d.key}>
              {d.value !== 0 && (
                <path className={`viz-bar ${d.value >= 0 ? "viz-up" : "viz-down"} ${active === i ? "viz-active" : ""}`}
                  style={order(i, { fill: `url(#${gid}-${d.value >= 0 ? "up" : "down"})` })}
                  d={barPath(x, barWidth, y(0), y(d.value))} />
              )}
              {i % every === 0 && (
                <text className="viz-axis" x={PLOT.left + i * band + band / 2} y={height - 10} textAnchor="middle">{d.label}</text>
              )}
              {/* The whole band is the hit target, not only the painted bar. */}
              <rect className="viz-hit" x={PLOT.left + i * band} y={PLOT.top} width={band} height={plotHeight}
                tabIndex={0} aria-label={`${d.label}: ${format(d.value)}${d.detail ? `, ${d.detail}` : ""}`}
                onPointerEnter={() => setActive(i)} onPointerLeave={() => setActive(null)}
                onFocus={() => setActive(i)} onBlur={() => setActive(null)} />
            </g>
          );
        })}
      </svg>
      <Tooltip readout={readout} />
    </div>
  );
}

/** A single series over time with a crosshair readout; zero stays on the axis. */
export function LineChart({ data, label, height = 200, format = usd, markers = [], zero = true }: {
  data: Datum[]; label: string; height?: number; format?: (value: number) => string;
  // false: scale to the data's range (a level such as equity), not from zero.
  zero?: boolean;
  // Points to flag (e.g. deposits), drawn as triangles on the line.
  markers?: { index: number; label: string; tone?: "up" | "down" }[];
}) {
  const [ref, width] = useWidth();
  const gid = useGradientId();
  const [active, setActive] = useState<number | null>(null);
  const values = data.length ? data.map((d) => d.value) : [0];
  const ticks = (zero ? niceTicks : rangeTicks)(Math.min(...values), Math.max(...values));
  const low = ticks[0], high = ticks[ticks.length - 1];
  const floor = zero ? 0 : low;
  // Room on the right for the end label.
  const plotWidth = Math.max(40, width - PLOT.left - PLOT.right - 60), plotHeight = height - PLOT.top - PLOT.bottom;
  const x = (i: number) => PLOT.left + (data.length < 2 ? plotWidth / 2 : (i / (data.length - 1)) * plotWidth);
  const y = (value: number) => PLOT.top + ((high - value) / (high - low || 1)) * plotHeight;
  const line = data.map((d, i) => `${i && !d.gap ? "L" : "M"}${x(i)},${y(d.value)}`).join("");
  // A shaded area would bridge gaps, so it is drawn only for an unbroken series.
  const area = data.length && !data.some((d) => d.gap) ? `${line}L${x(data.length - 1)},${y(floor)}L${x(0)},${y(floor)}Z` : "";
  const last = data.length - 1;
  const every = Math.max(1, Math.ceil(data.length / Math.max(2, Math.floor(plotWidth / 90))));
  const nearest = (clientX: number, left: number) =>
    Math.max(0, Math.min(last, Math.round(((clientX - left - PLOT.left) / plotWidth) * last)));
  const point = active == null ? null : data[active];
  const readout: Readout | null = point && active != null ? {
    x: Math.min(width - 150, Math.max(0, x(active) - 70)), y: Math.max(0, y(point.value) - 66),
    title: point.label, value: format(point.value), detail: point.detail,
  } : null;
  return (
    <div className="viz" ref={ref}>
      <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} role="img" aria-label={label} tabIndex={0}
        onPointerMove={(e) => setActive(nearest(e.clientX, e.currentTarget.getBoundingClientRect().left))}
        onPointerLeave={() => setActive(null)} onFocus={() => setActive(last)} onBlur={() => setActive(null)}
        onKeyDown={(e) => {
          if (e.key === "ArrowLeft") setActive((i) => Math.max(0, (i ?? last) - 1));
          if (e.key === "ArrowRight") setActive((i) => Math.min(last, (i ?? last) + 1));
        }}>
        <defs>
          <linearGradient id={`${gid}-area`} x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" className="viz-stop-area-a" />
            <stop offset="100%" className="viz-stop-area-b" />
          </linearGradient>
          <linearGradient id={`${gid}-line`} x1="0" y1="0" x2="1" y2="0">
            <stop offset="0%" className="viz-stop-line-a" />
            <stop offset="100%" className="viz-stop-line-b" />
          </linearGradient>
        </defs>
        {ticks.map((tick) => (
          <g key={tick}>
            <line className={tick === 0 ? "viz-baseline" : "viz-grid"} x1={PLOT.left} x2={PLOT.left + plotWidth} y1={y(tick)} y2={y(tick)} />
            <text className="viz-axis" x={PLOT.left - 8} y={y(tick) + 4} textAnchor="end">{compactUsd(tick)}</text>
          </g>
        ))}
        {data.map((d, i) => i % every === 0 && (
          <text key={d.key} className="viz-axis" x={x(i)} y={height - 10} textAnchor="middle">{d.label}</text>
        ))}
        <path className="viz-area" d={area} style={{ fill: `url(#${gid}-area)` }} />
        {/* A soft copy of the line breathes behind it while the series is live. */}
        <path className="viz-line-glow" d={line} pathLength={1} aria-hidden="true" />
        <path className="viz-line" d={line} pathLength={1} style={{ stroke: `url(#${gid}-line)` }} />
        {markers.filter((m) => m.index >= 0 && m.index <= last).map((m) => (
          <path key={`marker-${m.index}`} className={`viz-marker ${m.tone === "down" ? "viz-marker-down" : "viz-marker-up"}`}
            d={m.tone === "down"
              ? `M${x(m.index) - 6},${y(data[m.index].value) - 16} h12 l-6,9 Z`
              : `M${x(m.index) - 6},${y(data[m.index].value) - 7} h12 l-6,-9 Z`}>
            <title>{m.label}</title>
          </path>
        ))}
        {active != null && <line className="viz-crosshair" x1={x(active)} x2={x(active)} y1={PLOT.top} y2={PLOT.top + plotHeight} />}
        {data.length > 0 && (
          <>
            {active == null && <circle className="viz-pulse" cx={x(last)} cy={y(data[last].value)} r={4} aria-hidden="true" />}
            <circle className="viz-dot" cx={x(active ?? last)} cy={y(data[active ?? last].value)} r={4} />
            <text className="viz-end-label" x={x(last) + 10} y={y(data[last].value) + 4}>{format(data[last].value)}</text>
          </>
        )}
      </svg>
      <Tooltip readout={readout} />
    </div>
  );
}

/** Horizontal bars for named categories, on one baseline at zero. HTML, so labels wrap on narrow screens. */
export function BarList({ data, label, format = usd, single = false }: {
  data: Datum[]; label: string; format?: (value: number) => string;
  // One measure that is never negative (counts): one hue, bars from the left.
  single?: boolean;
}) {
  const [active, setActive] = useState<string | null>(null);
  const low = Math.min(0, ...data.map((d) => d.value)), high = Math.max(0, ...data.map((d) => d.value));
  const span = high - low || 1;
  const zero = (-low / span) * 100;
  return (
    <div className="viz-bars" role="list" aria-label={label}>
      {data.map((d, i) => {
        const size = (Math.abs(d.value) / span) * 100;
        const left = d.value >= 0 ? zero : zero - size;
        const value = format(d.value);
        return (
          <div key={d.key} className={`viz-bar-row ${active === d.key ? "viz-active" : ""}`} role="listitem" tabIndex={0} style={order(i)}
            aria-label={`${d.label}: ${value}${d.detail ? `, ${d.detail}` : ""}`} title={d.detail}
            onPointerEnter={() => setActive(d.key)} onPointerLeave={() => setActive(null)}
            onFocus={() => setActive(d.key)} onBlur={() => setActive(null)}>
            <span className="viz-bar-label">{d.label}</span>
            <span className="viz-bar-track">
              {!single && low < 0 && <i className="viz-zero" style={{ left: `${zero}%` }} />}
              {d.value !== 0 && (
                <i className={`viz-hbar ${single ? "viz-one" : d.value >= 0 ? "viz-up" : "viz-down"}`}
                  style={{ left: `${left}%`, width: `${Math.max(size, 0.5)}%` }} />
              )}
            </span>
            <span className="viz-bar-value">{value}</span>
          </div>
        );
      })}
    </div>
  );
}

/**
 * Shares of a whole (counts, never negative) as a donut that rotates into place.
 * The largest slices are drawn; the rest are folded into "Other". The legend
 * carries every value, so nothing needs hovering.
 */
export function DonutChart({ data, label, format = (n: number) => n.toLocaleString(), total: totalLabel = "Total", slices = 6 }: {
  data: Datum[]; label: string; format?: (value: number) => string; total?: string; slices?: number;
}) {
  const [active, setActive] = useState<string | null>(null);
  const positive = data.filter((d) => d.value > 0).sort((a, b) => b.value - a.value);
  const shown = positive.length > slices
    ? [...positive.slice(0, slices - 1), {
        key: "__other", label: "Other", value: positive.slice(slices - 1).reduce((sum, d) => sum + d.value, 0),
        detail: `${positive.length - slices + 1} more`,
      }]
    : positive;
  const total = shown.reduce((sum, d) => sum + d.value, 0);
  const radius = 70, circumference = 2 * Math.PI * radius;
  // A hairline gap between slices, unless there is only one.
  const gap = shown.length > 1 ? 3 : 0;
  let offset = 0;
  const focus = shown.find((d) => d.key === active);
  return (
    <div className="viz-donut">
      <div className="viz-donut-ring">
        <svg viewBox="0 0 180 180" role="img" aria-label={label}>
          <circle className="viz-donut-track" cx="90" cy="90" r={radius} />
          <g className="viz-donut-spin">
            {shown.map((d, i) => {
              const length = (d.value / (total || 1)) * circumference;
              const dash = Math.max(0.5, length - gap);
              const slice = (
                <circle key={d.key} cx="90" cy="90" r={radius}
                  className={`viz-donut-slice viz-cat-${i % 6} ${active === d.key ? "viz-active" : ""} ${active && active !== d.key ? "viz-dim" : ""}`}
                  strokeDasharray={`${dash} ${circumference - dash}`} strokeDashoffset={-offset}
                  style={order(i, { "--dash": `${dash}px`, "--circ": `${circumference}px` } as CSSProperties)}
                  onPointerEnter={() => setActive(d.key)} onPointerLeave={() => setActive(null)} />
              );
              offset += length;
              return slice;
            })}
          </g>
        </svg>
        <div className="viz-donut-center" aria-hidden="true" key={focus?.key ?? "total"}>
          <strong>{format(focus ? focus.value : total)}</strong>
          <span>{focus ? `${Math.round((focus.value / (total || 1)) * 100)}% · ${focus.label}` : totalLabel}</span>
        </div>
      </div>
      <ul className="viz-donut-legend">
        {shown.map((d, i) => (
          <li key={d.key} tabIndex={0} className={active === d.key ? "viz-active" : ""} style={order(i)}
            aria-label={`${d.label}: ${format(d.value)}, ${Math.round((d.value / (total || 1)) * 100)}%${d.detail ? `, ${d.detail}` : ""}`}
            onPointerEnter={() => setActive(d.key)} onPointerLeave={() => setActive(null)}
            onFocus={() => setActive(d.key)} onBlur={() => setActive(null)}>
            <i className={`viz-swatch viz-cat-${i % 6}`} />
            <span>{d.label}</span>
            <strong>{Math.round((d.value / (total || 1)) * 100)}%</strong>
          </li>
        ))}
      </ul>
    </div>
  );
}

/** The same numbers as a plain table: the chart's accessible twin. */
export function ChartTable({ data, columns, format = usd }: {
  data: Datum[]; columns: [string, string]; format?: (value: number) => string;
}) {
  return (
    <details className="viz-table">
      <summary>Show table</summary>
      <div className="table-wrap">
        <table>
          <thead><tr><th>{columns[0]}</th><th>{columns[1]}</th></tr></thead>
          <tbody>
            {data.map((d) => (
              <tr key={d.key}><td>{d.label}</td><td>{format(d.value)}{d.detail ? ` · ${d.detail}` : ""}</td></tr>
            ))}
          </tbody>
        </table>
      </div>
    </details>
  );
}

/** Blue for profit, red for loss: a two-entry key, since sign is the only encoding. */
export function PnlKey() {
  return (
    <div className="viz-key" aria-hidden="true">
      <span><i className="viz-swatch viz-up" />Profit</span>
      <span><i className="viz-swatch viz-down" />Loss</span>
    </div>
  );
}
