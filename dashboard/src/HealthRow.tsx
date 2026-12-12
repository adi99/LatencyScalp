import type { HealthStage, Snapshot } from "./types";

const STATUS: Record<HealthStage["status"], string> = { ok: "Healthy", warn: "Degraded", down: "Down", idle: "Idle" };

export const formatRate = (stage: HealthStage) =>
  stage.rate.value == null ? "Measuring…" : `${new Intl.NumberFormat("en-US", { maximumFractionDigits: stage.rate.value < 10 ? 1 : 0 }).format(stage.rate.value)} ${stage.rate.unit}`;
export const formatLatency = (ms: number | null) =>
  ms == null ? "—" : ms < 1000 ? `${ms < 10 ? ms.toFixed(1) : Math.round(ms)} ms` : ms < 60000 ? `${(ms / 1000).toFixed(1)} s` : `${Math.round(ms / 60000)} min`;

/**
 * Pipeline health in data-flow order: Pinnodds stream → matching and pricing →
 * Kalshi order books → orders. Each row shows rate, errors and latency (RED).
 */
export function HealthRow({ snapshot, fresh }: { snapshot: Snapshot | null; fresh: boolean }) {
  const online = !!snapshot?.engine_online;
  const rows = online ? snapshot?.health_row : null;
  const worst = rows?.find(r => r.status === "down") ?? rows?.find(r => r.status === "warn");
  return <section className="panel pipeline-health" aria-label="Pipeline health">
    <div className="panel-heading">
      <div>
        <h2>Pipeline health</h2>
        <p className="health-engine">
          <strong>{online ? (snapshot?.trading_mode ?? "unknown").replaceAll("_", " ") : "Engine offline"}</strong>
          {online && <span>{snapshot?.ready ? "Ready for entries" : "Not ready for entries"}</span>}
          <span>{snapshot?.ledger_available ? "Ledger available" : "Ledger unavailable"}</span>
          {online && !fresh && <span>Updates delayed</span>}
        </p>
      </div>
      {worst ? <span className={`badge ${worst.status === "down" ? "red" : "amber"}`}>{worst.label}: {STATUS[worst.status].toLowerCase()}</span>
        : rows?.length ? <span className="badge green">All stages healthy</span> : null}
    </div>
    {!online ? <p className="health-empty">Stage health appears while the engine runs.</p>
      : !rows ? <p className="health-empty">This engine does not report stage health. Restart it on the current version.</p>
      : <ol className="health-stages">{rows.map((stage, i) => <li key={stage.key} className={`health-stage ${stage.status}`}>
        <div className="health-name">
          <span className={`health-dot ${stage.status}`} aria-hidden="true" />
          <div><strong>{stage.label}</strong><small>{STATUS[stage.status]}{stage.note ? ` · ${stage.note}` : ""}</small></div>
        </div>
        <dl className="health-metrics">
          <div><dt>Rate</dt><dd>{formatRate(stage)}</dd></div>
          <div><dt>Errors</dt><dd><span className={stage.errors.value ? "negative" : ""}>{stage.errors.value == null ? "—" : stage.errors.value}</span><small>{stage.errors.label}</small></dd></div>
          <div><dt>{stage.activity ? "Age" : "Latency"}</dt><dd>{formatLatency(stage.latency.value_ms)}<small>{stage.latency.label}</small></dd></div>
        </dl>
        {stage.activity && <details className="health-activity">
          <summary>Stream activity</summary>
          <dl>
            <div><dt>Last stream traffic</dt><dd>{formatLatency(stage.activity.stream_age_ms)}</dd></div>
            <div><dt>Last raw odds item</dt><dd>{formatLatency(stage.activity.odds_age_ms)}</dd></div>
            {stage.activity.counts.map(item => <div key={item.label}>
              <dt>{item.label}</dt><dd>{item.value == null ? "—" : item.value.toLocaleString("en-US")}</dd>
            </div>)}
          </dl>
          <p>Counts cover roughly the last minute. Normalization and filtering counts can include backfill and are not one-to-one with raw odds items.</p>
        </details>}
        {i < rows.length - 1 && <span className="health-arrow" aria-hidden="true">→</span>}
      </li>)}</ol>}
  </section>;
}
