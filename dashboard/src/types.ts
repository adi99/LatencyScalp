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
    held_to_resolution: boolean;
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
  entry_fees: string | null;
  entry_time: string | null;
  target: number | null;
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
  // Hidden from Trade history by the operator; still in the ledger.
  hidden?: boolean;
  venue: string;
  market: string;
  ticker: string;
  side: string;
  sport: string;
  mode: string;
  time: string;
  quantity: string;
  exit_price: string;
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
  limit: number;
  offset: number;
};
export type Snapshot = {
  // complete is false while the dashboard is still reading older reconciliation runs.
  bankroll_history?: {start: string; end: string; points: BankrollPoint[]; complete?: boolean};
  pnl_scopes?: Record<string, {exit_count: number; accounted_exits: number; realized_exit_pnl: string | null; recent_exits: Trade[]}>;
  daily_accounting_count?: number | null;
  account_equity?: {value: string; mode: string; venues: string; as_of: string | null; reconciliation_status: string};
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
  trading_venues?: string;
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
  error?: string;
};

export type BankrollPoint = {venue: string; mode: string; day: string; as_of: string; cash: string; holdings: string; equity: string};

/** A Pinnodds, SportsMeld, Kalshi or Polymarket failure with its documented cause (src/utils/provider_errors.py). */
export type ProviderError = {
  provider: "pinnodds" | "sportsmeld" | "kalshi" | "polymarket";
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
