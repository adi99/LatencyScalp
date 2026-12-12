export type Position = {
  game_id?: string | null;
  game_id_source?: string;
  outcome?: string | null;
  exit_state?: string;
  urgent_exit_status?: {
    reason: string;
    remaining: number;
    duration_seconds: number;
    blocked_seconds: number;
    blocked_reason?: string | null;
  } | null;
  uncertain_orders?: number | null;
  id: string;
  venue: string;
  market: string;
  ticker: string;
  side: string;
  sport: string;
  mode: string;
  quantity: string;
  cost: string;
  entry_price: string;
  pinnodds_drop_pct?: number | null;
  entry_fees: string | null;
  entry_time: string | null;
  target: number | null;
  target_verified_until?: number;
  bid: number | null;
  unrealized_pnl: string | null;
  quote_status: string;
  pending_exit: boolean;
  exit_token?: string;
};
export type Order = {
  id: string;
  // Hidden from the Orders table by the operator; still in the ledger.
  hidden?: boolean;
  venue: string;
  market: string;
  exchange_id: string | null;
  ticker: string;
  side: string;
  sport: string;
  mode: string;
  action: string;
  time: string;
  price: string;
  quantity: string;
  filled_quantity: string;
  fees: string;
  status: string;
};
export type Trade = {
  id: string;
  venue: string;
  market: string;
  ticker: string;
  side: string;
  sport: string;
  mode: string;
  time: string;
  quantity: string;
  exit_price: string;
  pinnodds_drop_pct?: number | null;
  entry_cost: string | null;
  entry_fees: string | null;
  exit_fees: string;
  net_pnl: string | null;
  entry_time: string | null;
  reason: string;
  status: string;
  accounting_available: boolean;
};
export type Page<T> = {
  items: T[];
  total: number;
  hidden_total?: number;
  ledger?: Snapshot['ledger'];
  limit: number;
  offset: number;
};
export type Snapshot = {
  // complete is false while the dashboard is still reading older reconciliation runs.
  bankroll_history?: {start: string; end: string; points: BankrollPoint[]; complete?: boolean};
  pnl_scopes?: Record<string, {exit_count: number; accounted_exits: number; realized_exit_pnl: string | null; recent_exits: Trade[]}>;
  daily_accounting_count?: number | null;
  // Stable API key for the spendable live cash figure.
  account_equity?: {value: string; mode: string; as_of: string | null; reconciliation_status: string};
  uncertain_order_count?: number | null;
  venue_exposure?: {venue: string; open_cost: string; reserved_principal: string; available_cash: string | null; cash_observed_at: number | null}[];
  readiness?: import('./Readiness').Evidence[];
  sequence: number;
  observed_at: number;
  ledger_available: boolean;
  engine_online: boolean;
  engine_observed_at?: number;
  process_instance?: string;
  mode: string;
  trading_mode: string;
  // Which ledger every view reads: shadow paper trading has its own.
  ledger?: "live" | "shadow";
  ready: boolean;
  positions: Position[];
  positions_total: number | null;
  exposure?: string;
  daily_pnl?: string | null;
  accounting_day?: string;
  accounting_at?: string | null;
  orders: Page<Order>;
  trades: Page<Trade>;
  feeds: Record<string, boolean | number | null>;
  alerts?: string[];
  provider_errors?: ProviderError[];
  // Recently evaluated markets priced against their current Kalshi books; null/absent when the engine is offline.
  live_edges?: LiveEdges | null;
  // Cumulative realized P&L per accounting day (last 90 days) of the ledger shown.
  realized_history?: RealizedPoint[];
  paper_account?: {starting_balance: number} | null;
  // Pipeline health, one row per stage in data-flow order (rate, errors, latency).
  health_row?: HealthStage[] | null;
  error?: string;
};

export type LiveEdgeStatus = "entry" | "near" | "far" | "wide" | "stale" | "no_quote";

export type LiveEdge = {
  ticker: string;
  title: string | null;
  team: string | null;
  sport: string | null;
  fair_cents: number;
  bid_cents: number | null;
  ask_cents: number | null;
  spread_cents: number | null;
  gap_cents: number | null;
  net_edge_cents: number | null;
  to_threshold_cents: number | null;
  pinnacle_age_seconds: number | null;
  book_age_seconds: number | null;
  status: LiveEdgeStatus;
  last_decision: string | null;
  last_reason: string | null;
  evaluated_at: number;
};

export type LiveEdges = {
  markets: LiveEdge[];
  min_edge_cents: number | null;
  max_spread_cents: number | null;
  max_reference_age_seconds: number | null;
};

export type BankrollPoint = {venue: string; mode: string; day: string; as_of: string; cash: string; holdings: string; equity: string;
  // Since the previous observation: cash moved by recorded fills, the rest of the cash change, and whether that rest is material.
  trading_cash?: string; external_flow?: string; flow?: boolean};
export type HealthStage = {
  key: string; label: string; status: "ok" | "warn" | "down" | "idle";
  rate: {value: number | null; unit: string}; errors: {value: number | null; label: string};
  latency: {value_ms: number | null; label: string}; note: string | null;
  activity?: {
    counts: {label: string; value: number | null}[];
    stream_age_ms: number | null;
    odds_age_ms: number | null;
  };
};
export type RealizedPoint = {day: string; net_realized_pnl: string; cumulative: string};

/** A Pinnodds, SportsMeld or Kalshi failure with its documented cause (src/utils/provider_errors.py). */
export type ProviderError = {
  provider: "pinnodds" | "sportsmeld" | "kalshi";
  status: number | null;
  code: string | null;
  title: string;
  cause: string;
  action: string;
  detail?: string | null;
  docs: string;
  where?: string | null;
  at?: number;
};
