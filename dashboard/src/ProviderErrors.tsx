import React from "react";
import { AlertTriangle, ExternalLink } from "lucide-react";
import type { ProviderError } from "./types";

const PROVIDERS: Record<ProviderError["provider"], string> = {
  pinnodds: "Pinnodds",
  sportsmeld: "SportsMeld",
  kalshi: "Kalshi",
  polymarket: "Polymarket",
};

const WHERE: Record<string, string> = {
  stream: "Live odds stream",
  websocket: "Kalshi market-data connection",
  websocket_command: "Kalshi subscription",
  order: "Order placement",
  account: "Polymarket account",
  geoblock: "Region check",
  create_order_v2: "Order placement",
  cancel_order_v2: "Order cancel",
  get_markets: "Market list",
  get_market: "Market details",
  get_events: "Event list",
  get_series: "Series fees",
  get_order: "Order status",
  get_orders: "Order status",
  get_order_group: "Order group",
  trigger_order_group: "Order group",
  get_order_queue_positions: "Queue position",
  get_fills: "Fills",
  get_positions: "Positions",
  get_balance: "Balance",
  get_exchange_status: "Exchange status",
  get_exchange_schedule: "Exchange schedule",
  get_account_api_limits: "Rate-limit tier",
  get_account_endpoint_costs: "Rate-limit costs",
  get_user_data_timestamp: "Account sync",
  snapshot: "Odds snapshot",
  health: "Feed health check",
  upstream: "Feed health",
  volleyball_board: "Volleyball board",
  "/api/match-events": "Game matching",
  "/api/match": "Name matching",
  "/api/feedback": "Feedback",
};

function codeLabel(error: ProviderError) {
  const parts = [];
  if (error.status != null) parts.push(`HTTP ${error.status}`);
  if (error.code) parts.push(error.code);
  return parts.join(" · ") || "no response";
}

function age(at?: number) {
  if (!at) return null;
  const seconds = Math.max(0, Date.now() / 1000 - at);
  if (seconds < 60) return `${Math.round(seconds)}s ago`;
  if (seconds < 3600) return `${Math.round(seconds / 60)} min ago`;
  return `${Math.round(seconds / 3600)} h ago`;
}

/** One provider failure: what happened, why, and what to do. */
export function ProviderErrorCard({ error }: { error: ProviderError }) {
  const where = error.where ? WHERE[error.where] || error.where : null;
  const when = age(error.at);
  return (
    <div className="provider-error" role="alert">
      <div className="provider-error-head">
        <AlertTriangle size={15} aria-hidden="true" />
        <strong>{error.title}</strong>
        <code>{codeLabel(error)}</code>
      </div>
      {(where || when) && (
        <p className="provider-error-meta">
          {[where, when].filter(Boolean).join(" · ")}
        </p>
      )}
      <dl>
        <dt>Cause</dt>
        <dd>{error.cause}</dd>
        <dt>What to do</dt>
        <dd>{error.action}</dd>
        {error.detail && (
          <>
            <dt>Provider said</dt>
            <dd className="provider-error-detail">{error.detail}</dd>
          </>
        )}
      </dl>
      <a href={error.docs} target="_blank" rel="noreferrer">
        {PROVIDERS[error.provider] || error.provider} error reference
        <ExternalLink size={12} aria-hidden="true" />
      </a>
    </div>
  );
}

/** Every current provider failure, newest first; nothing when all is well. */
export function ProviderErrors({ errors }: { errors?: ProviderError[] }) {
  if (!errors?.length) return null;
  return (
    <section className="panel provider-errors" aria-label="Provider problems">
      <div className="panel-heading">
        <h2>Provider problems</h2>
      </div>
      {errors.map((error) => (
        <ProviderErrorCard
          key={`${error.provider}:${error.where}:${error.status}:${error.code}`}
          error={error}
        />
      ))}
    </section>
  );
}
