import React, { useEffect, useLayoutEffect, useState, useRef, useCallback } from "react";
import "@fontsource-variable/geist";
import "@fontsource-variable/geist-mono";
import { modeLabel } from "./modes";
import { apiFetch, clearSessionKey, setSessionKey, streamProtocols } from "./session";
import { ChangePassword, PasswordConfirmation } from "./Account";
import { createRoot } from "react-dom/client";
import {
  Activity,
  ArrowUpRight,
  BarChart3,
  ChevronLeft,
  ChevronRight,
  Clock3,
  Heart,
  LayoutDashboard,
  ListOrdered,
  KeyRound,
  LockKeyhole,
  LogOut,
  Monitor,
  Moon,
  RefreshCw,
  Search,
  ShieldCheck,
  Sun,
  Wallet,
  X,
} from "lucide-react";
import { THEME_LABEL, applyTheme, nextTheme, saveTheme, storedTheme, type Theme } from "./theme";
import type { Position, Order, Trade, Snapshot, Page } from "./types";
import "./styles.css";
import "./neon-tokens.css";
import "./neon.css";
import { Product } from "./Product";
import { Operations } from "./Operations";
import { Analytics } from "./Analytics";
import { ProviderErrors } from "./ProviderErrors";
import { Readiness } from "./Readiness";
import { OperationalStatus } from "./OperationalStatus";
import { Opportunities } from "./Opportunities";
import { LiveEdge } from "./LiveEdge";
import { HealthRow } from "./HealthRow";
import { FirstRunSetup } from "./FirstRunSetup";
import { ForgotPassword } from "./ForgotPassword";
import { SupportCard, SupportDialog } from "./Support";
import { MatchReview } from "./MatchReview";
import { Alerts } from "./Alerts";
import { Exposure } from "./Exposure";
import { PnlSummary, scopeLabel } from "./PnlSummary";
import { Bankroll } from "./Bankroll";
import { Incidents } from "./Incidents";
import { Deployment } from "./Deployment";
import { TradeRemoval } from "./TradeRemoval";
import { ColumnChart, PnlKey } from "./Charts";
const cash = (v: unknown) =>
  v == null
    ? "—"
    : new Intl.NumberFormat("en-US", {
        style: "currency",
        currency: "USD",
      }).format(Number(v));
const cents = (v: unknown) =>
  v == null ? "—" : `${Number(v).toFixed(2).replace(/\.00$/, "")}¢`;
const dropPercent = (value: unknown) =>
  typeof value === "number" && Number.isFinite(value) ? `${value.toFixed(2)}%` : "—";
const num = (v: unknown) =>
  v == null
    ? "—"
    : new Intl.NumberFormat("en-US", { maximumFractionDigits: 2 }).format(
        Number(v),
      );
const date = (v: string | null) =>
  v
    ? new Date(v).toLocaleString([], {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      })
    : "—";
const human = (s: string) => String(s ?? "Unknown").replaceAll("_", " ");
// Four sections, each holding one or more of the original pages (their keys
// are unchanged, so links such as "Open Settings" keep working).
const SECTIONS = [
  { name: "Home", icon: LayoutDashboard, views: [["Overview", "Overview"]] },
  { name: "Trades", icon: ListOrdered, views: [
    ["Active positions", "Positions"], ["Live edge", "Live edge"], ["Orders", "Orders"], ["Trade history", "History"], ["Opportunities", "Signals"],
  ] },
  { name: "Analytics", icon: BarChart3, views: [["Analytics", "Performance"], ["Incidents", "Incidents"]] },
  { name: "Setup", icon: ShieldCheck, views: [
    ["Settings", "Settings"], ["Connections", "Connections"], ["Alerts", "Alerts"], ["Match review", "Match review"],
    ["Activity log", "Activity log"], ["Deployment", "Deployment"],
  ] },
] as const;
type Section = (typeof SECTIONS)[number];
// A short glowing line under each section title.
const SECTION_SUBLABEL: Record<string, string> = {
  Home: "Mission control",
  Trades: "Positions, orders and signals",
  Analytics: "Performance intelligence",
  Setup: "Configuration and connections",
};
// Every view in sidebar order: a move to a later view slides in from the right.
const VIEW_ORDER: string[] = SECTIONS.flatMap((section) => section.views.map(([key]) => key as string));
/** Segmented view switcher with an indicator that glides to the active view. */
function Subnav({ section, views, tab, count, navigate }: {
  section: string;
  views: readonly (readonly [string, string])[];
  tab: string;
  count?: number;
  navigate: (page: string) => void;
}) {
  const ref = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    const group = ref.current;
    if (!group) return;
    const place = () => {
      const active = group.querySelector<HTMLElement>("button.active");
      group.style.setProperty("--ind-x", `${active ? active.offsetLeft : 0}px`);
      group.style.setProperty("--ind-w", `${active ? active.offsetWidth : 0}px`);
      group.style.setProperty("--ind-y", `${active ? active.offsetTop : 0}px`);
      group.style.setProperty("--ind-h", `${active ? active.offsetHeight : 0}px`);
    };
    place();
    if (typeof ResizeObserver === "undefined") return;
    const observer = new ResizeObserver(place);
    observer.observe(group);
    return () => observer.disconnect();
  }, [tab, views.length, count]);
  return (
    <div className="subnav" role="group" aria-label={`${section} views`} ref={ref}>
      <span className="subnav-indicator" aria-hidden="true" />
      {views.map(([key, label]) => (
        <button
          key={key}
          className={tab === key ? "active" : ""}
          aria-pressed={tab === key}
          onClick={() => navigate(key)}
        >
          {label}
          {key === "Active positions" && !!count && (
            <span className="view-count" aria-hidden="true">{count}</span>
          )}
        </button>
      ))}
    </div>
  );
}
// Readiness links name a section; it opens on that section's first view.
const PAGE_ALIASES: Record<string, string> = {
  Home: "Overview", Trades: "Active positions", Setup: "Settings",
};
const sectionOf = (page: string): Section =>
  SECTIONS.find((section) => section.views.some(([key]) => key === page)) ?? SECTIONS[0];
applyTheme(storedTheme()); // before the first render, so the page never flashes the other theme
const THEME_ICON: Record<Theme, typeof Sun> = { system: Monitor, light: Sun, dark: Moon };
const VPS_KEY = "latencyscalp.showDeployment";
function storedShowVps() {
  try {
    return localStorage.getItem(VPS_KEY) === "1";
  } catch {
    return false;
  }
}
function Badge({
  children,
  tone = "neutral",
}: {
  children: React.ReactNode;
  tone?: string;
}) {
  return <span className={`badge ${tone}`}>{children}</span>;
}
function Money({ value }: { value: unknown }) {
  return (
    <span
      className={`numeric ${value == null ? "" : Number(value) >= 0 ? "positive" : "negative"}`}
    >
      {cash(value)}
    </span>
  );
}
function Empty({
  title = "No records yet",
  text = "Confirmed activity will appear here when it becomes available.",
}: {
  title?: string;
  text?: string;
}) {
  return (
    <div className="empty">
      <Activity size={28} />
      <h3>{title}</h3>
      <p>{text}</p>
    </div>
  );
}
function Market({
  ticker,
  sport,
  market,
}: {
  ticker: string;
  sport: string;
  market?: string;
}) {
  return (
    <div className="market">
      <span className="market-icon">{sport.slice(0, 1)}</span>
      <div>
        <strong title={ticker}>{market || ticker}</strong>
        <small>
          {sport} · Kalshi
        </small>
      </div>
    </div>
  );
}
function Stat({
  label,
  value,
  sub,
  icon,
}: {
  label: string;
  value: React.ReactNode;
  sub: string;
  icon: React.ReactNode;
}) {
  return (
    <section className="stat-card">
      <div>
        <span>{label}</span>
        {icon}
      </div>
      <strong>{value}</strong>
      <small>{sub}</small>
    </section>
  );
}
function ExitChart({ trades }: { trades: Trade[] }) {
  // Oldest on the left, whatever order the snapshot lists them in.
  const rows = trades
    .filter((t) => t.net_pnl != null)
    .sort((a, b) => (a.time ? Date.parse(a.time) : 0) - (b.time ? Date.parse(b.time) : 0));
  if (!rows.length)
    return (
      <Empty
        title="Waiting for realized exits"
        text="Results appear when exit cost and fee accounting is available."
      />
    );
  return (
    <div className="exit-chart">
      <PnlKey />
      <ColumnChart
        height={190}
        label="Net profit or loss per recent exit fill, oldest first"
        data={rows.map((r) => ({
          key: r.id,
          label: r.time
            ? new Date(r.time).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })
            : "—",
          value: Number(r.net_pnl),
          detail: `${r.market || r.ticker} · ${human(r.reason)}`,
        }))}
      />
    </div>
  );
}
function Positions({
  rows,
  select,
  now,
  exit,
  canExit = false,
  evidenceFresh = false,
}: {
  rows: Position[];
  select: (r: Position) => void;
  now: number;
  exit?: (r: Position) => void;
  canExit?: boolean;
  evidenceFresh?: boolean;
}) {
  return rows.length ? (
    <div className="table-wrap">
      <table>
        <thead>
          <tr>
            {[
              "Market",
              "Side / size",
              "Entry → bid",
              "Pinnodds drop",
              "Target",
              "Unrealized",
              "Time held",
              "Status",
              "",
            ].map((t, i) => (
              <th key={i}>{t}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((p) => (
            <tr key={p.id}>
              <td>
                <Market ticker={p.ticker} sport={p.sport} market={p.market} />
                {p.outcome && <small>Recorded outcome: {p.outcome}</small>}
              </td>
              <td>
                <Badge>{p.side.toUpperCase()}</Badge>
                <span className="cell-gap numeric">{num(p.quantity)}</span>
              </td>
              <td className="numeric">
                {cents(p.entry_price)} <span className="muted">→</span>{" "}
                {cents(p.bid)}
              </td>
              <td className="numeric">{dropPercent(p.pinnodds_drop_pct)}</td>
              <td>
                {cents(p.target)}
                {p.target != null && <small>{
                  p.target_verified_until == null ? "Saved target"
                    : evidenceFresh && p.target_verified_until * 1000 > now ? "Verified" : "Last verified"
                }</small>}
              </td>
              <td>
                <Money value={p.unrealized_pnl} />
              </td>
              <td className="numeric">
                {p.entry_time
                  ? `${Math.max(0, Math.floor((now - new Date(p.entry_time).getTime()) / 1000))}s`
                  : "—"}
              </td>
              <td>
                <Badge
                  tone={
                    p.pending_exit
                      ? "amber"
                      : p.quote_status === "Fresh"
                        ? "green"
                        : "neutral"
                  }
                >
                  {evidenceFresh ? p.exit_state || "Exit state unavailable" : "Exit state unavailable / stale"}
                </Badge>
                {(!evidenceFresh || p.quote_status !== "Fresh") && <small>No fresh quote</small>}
                {!!p.uncertain_orders && <small>{p.uncertain_orders} uncertain order(s)</small>}
                {evidenceFresh && p.urgent_exit_status && <small role="status">
                  Exit required: {p.urgent_exit_status.remaining} remaining ({p.urgent_exit_status.reason}),
                  {" "}{Math.floor(p.urgent_exit_status.duration_seconds)}s outstanding.
                  {p.urgent_exit_status.blocked_reason && <> Blocked {Math.floor(p.urgent_exit_status.blocked_seconds)}s: {p.urgent_exit_status.blocked_reason}.</>}
                </small>}
              </td>
              <td>
                {exit && (
                  <button
                    className="exit-position"
                    disabled={
                      !canExit ||
                      !p.exit_token ||
                      p.pending_exit ||
                      p.side !== "yes"
                    }
                    onClick={() => exit(p)}
                    title={
                      !canExit
                        ? "A connected production engine is required"
                        : !p.exit_token
                          ? "The engine has not reported this position as exitable"
                          : p.pending_exit
                            ? "An exit is already being managed"
                            : "Request exit at available bid depth"
                    }
                  >
                    Exit
                  </button>
                )}
                <button
                  className="row-open"
                  aria-label={`Details for ${p.ticker}`}
                  onClick={() => select(p)}
                >
                  <ArrowUpRight size={16} />
                </button>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  ) : (
    <Empty
      title="No open positions"
      text="Filled positions appear here. Pending orders are listed separately."
    />
  );
}
export function App() {
  const [auth, setAuth] = useState(false),
    [setupRequired, setSetupRequired] = useState(false),
    [hosted, setHosted] = useState(false),
    [checking, setChecking] = useState(true),
    [username, setUsername] = useState(""),
    [password, setPassword] = useState(""),
    [error, setError] = useState(""),
    [changingPassword, setChangingPassword] = useState(false);
  const [supportOpen, setSupportOpen] = useState(false);
  const [logoutBusy, setLogoutBusy] = useState(false);
  const [logoutError, setLogoutError] = useState("");
  const [s, setSnapshot] = useState<Snapshot | null>(null),
    [tab, setTab] = useState("Overview"),
    [connection, setConnection] = useState("Connecting"),
    [now, setNow] = useState(Date.now());
  const [search, setSearch] = useState(""),
    [overviewMode, setOverviewMode] = useState("all"),
    [mode, setMode] = useState("all"),
    [offset, setOffset] = useState(0),
    [loadedPage, setPage] = useState<Page<Order | Trade> | null>(null),
    [loadedFor, setLoadedFor] = useState(""),
    [pageError, setPageError] = useState(""),
    [selectedRecords, setSelectedRecords] = useState<Set<string>>(new Set()),
    [showHidden, setShowHidden] = useState(false),
    [recordsBusy, setRecordsBusy] = useState(false),
    [recordsMessage, setRecordsMessage] = useState("");
  const [tradeRemoval, setTradeRemoval] = useState<{
    ids: string[] | null; ledger: "live" | "shadow"; search: string; mode: string;
  } | null>(null);
  const [selected, setSelected] = useState<Order | Trade | Position | null>(
      null,
    ),
    [refresh, setRefresh] = useState(0);
  const seq = useRef(0);
  const settingsDirty = useRef(false);
  const onSettingsDirty = useCallback((dirty: boolean) => { settingsDirty.current = dirty; }, []);
  const canLeaveSettings = () => !settingsDirty.current || window.confirm(
    "Discard unsaved settings and leave this screen?",
  );
  const [theme, setTheme] = useState(storedTheme);
  const ThemeIcon = THEME_ICON[theme];
  const [showVps, setShowVpsState] = useState(storedShowVps);
  const setShowVps = (value: boolean) => {
    setShowVpsState(value);
    try {
      localStorage.setItem(VPS_KEY, value ? "1" : "0");
    } catch {
      // A per-browser convenience only; the page works without it.
    }
  };
  const navigate = (requested: string) => {
    const next = PAGE_ALIASES[requested] ?? requested;
    if (next === tab || !canLeaveSettings()) return;
    if (next === "Deployment") setShowVps(true);
    setTab(next);
    setSearch("");
    setMode("all");
  };
  // Which way the next view slides: decided once per change of view.
  const viewOrder = VIEW_ORDER.indexOf(tab);
  const lastViewOrder = useRef(viewOrder);
  const slide = useRef<"forward" | "back">("forward");
  if (lastViewOrder.current !== viewOrder) {
    slide.current = viewOrder > lastViewOrder.current ? "forward" : "back";
    lastViewOrder.current = viewOrder;
  }
  const [exitRequest, setExitRequest] = useState<{
    position: Position;
    id: string;
    instance: string;
    mode: string;
  } | null>(null);
  const [exitBusy, setExitBusy] = useState(false);
  const [exitMessage, setExitMessage] = useState("");
  const openExit = (position: Position) => {
    setExitMessage("");
    setExitRequest({
      position,
      id: crypto.randomUUID(),
      instance: s?.process_instance || "",
      mode: s?.mode || "unknown",
    });
  };
  async function submitExit() {
    if (!exitRequest) return;
    setExitBusy(true);
    setExitMessage("Requesting exit…");
    try {
      const { position, id, instance, mode } = exitRequest;
      const response = await apiFetch("/api/positions/exit", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          id,
          ticker: position.ticker,
          side: position.side,
          mode,
          instance,
          position_token: position.exit_token,
        }),
      });
      if (!response.ok) throw Error(await response.text());
      const result = await response.json();
      setExitMessage(result.message);
      setExitRequest(null);
    } catch (e) {
      setExitMessage(
        (e as Error).message +
          " If delivery was interrupted, retry this same request; inspect the position before creating another.",
      );
    } finally {
      setExitBusy(false);
    }
  }
  const searchRef = useRef<HTMLInputElement>(null);
  const pageKey = `${tab}:${search}:${mode}:${offset}:${showHidden}`;
  // Order history is an operational record. Only exit fills can be removed from Trade History.
  async function changeRecords(verb: "hide" | "restore", ids: string[] | null) {
    const noun = "order";
    const count = ids ? ids.length : verb === "hide" ? page?.total ?? 0 : page?.hidden_total ?? 0;
    const what = `${ids ? count + " selected" : `all ${count} matching`} ${noun}${count === 1 ? "" : "s"}`;
    const question = verb === "hide"
      ? `Remove ${what} from this list? They stay in the trading ledger, P&L and analytics, and can be restored with Show hidden.`
      : `Restore ${what} to this list?`;
    if (!window.confirm(question)) return;
    setRecordsBusy(true);
    setRecordsMessage("");
    try {
      const r = await apiFetch(`/api/records/orders/${verb}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(ids ? { ids, ledger: page?.ledger } : { all: true, search, mode, ledger: page?.ledger }),
      });
      if (!r.ok) throw Error((await r.text()) || "Nothing was changed.");
      const result = await r.json();
      const changed = verb === "hide" ? result.hidden : result.restored;
      setRecordsMessage(`${verb === "hide" ? "Removed" : "Restored"} ${changed} ${noun}${changed === 1 ? "" : "s"}.`);
      setSelectedRecords(new Set());
      setRefresh((v) => v + 1);
    } catch (e) {
      setRecordsMessage((e as Error).message);
    } finally {
      setRecordsBusy(false);
    }
  }
  const page = loadedFor === pageKey ? loadedPage : null;
  const selectedRows = page?.items.filter(row => selectedRecords.has(row.id)) ?? [];
  const selectedOrders = tab === "Orders" ? selectedRows as Order[] : [];
  const visibleOrderIds = selectedOrders.filter(order => !order.hidden).map(order => order.id);
  const hiddenOrderIds = selectedOrders.filter(order => order.hidden).map(order => order.id);
  function chooseTradeRemoval(ids: string[] | null) {
    if (!page?.ledger) return;
    setRecordsMessage("");
    setTradeRemoval({ids, ledger: page.ledger, search, mode});
  }
  async function removeTrades(download: boolean) {
    if (!tradeRemoval) return;
    const {ids, ledger, search, mode} = tradeRemoval;
    const response = await apiFetch("/api/records/trades/delete", {
      method: "POST", headers: {"Content-Type": "application/json"},
      body: JSON.stringify({ledger, search, mode, pdf: download, ...(ids ? {ids} : {all: true})}),
    });
    if (!response.ok) throw Error(response.status === 428 ? "Password confirmation is required." : await response.text());
    const hasPdf = response.headers.get("Content-Type") === "application/pdf";
    const deleted = hasPdf ? Number(response.headers.get("X-Deleted-Count")) : (await response.json()).deleted;
    if (hasPdf) {
      const url = URL.createObjectURL(await response.blob());
      const link = document.createElement("a");
      link.href = url;
      link.download = "latencyscalp-removed-trades.pdf";
      document.body.appendChild(link);
      link.click();
      link.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    }
    setTradeRemoval(null);
    setSelected(null);
    setSelectedRecords(new Set());
    setLoadedFor("");
    setOffset(0);
    setRecordsMessage(`Deleted ${deleted} ${deleted === 1 ? "trade" : "trades"}.${hasPdf ? " PDF download started." : ""}`);
    setRefresh(value => value + 1);
  }
  const receive = (v: Snapshot) => {
    if (v.sequence >= seq.current) {
      seq.current = v.sequence;
      setSnapshot(v);
    }
  };
  useEffect(() => {
    apiFetch("/api/snapshot")
      .then(async (r) => {
        if (r.ok) {
          receive(await r.json());
          setAuth(true);
          return;
        }
        // Hosted installs create the first admin login here; local ones answer 404.
        const setup = await apiFetch("/api/session/setup");
        setHosted(setup.ok);
        if (setup.ok) setSetupRequired(!!(await setup.json()).setup_required);
      })
      .catch(() => {})
      .finally(() => setChecking(false));
    const timer = setInterval(() => setNow(Date.now()), 1000);
    return () => clearInterval(timer);
  }, []);
  useEffect(() => {
    if (!auth) return;
    let stopped = false,
      ws: WebSocket,
      timer: ReturnType<typeof setTimeout>;
    const connect = () => {
      if (stopped) return;
      setConnection("Connecting");
      ws = new WebSocket(
        `${location.protocol === "https:" ? "wss:" : "ws:"}//${location.host}/api/stream`,
        streamProtocols(),
      );
      ws.onopen = () => {
        seq.current = 0;
        setConnection("Live");
      };
      ws.onmessage = (e) => {
        try {
          receive(JSON.parse(e.data));
        } catch {
          setConnection("Invalid update");
        }
      };
      ws.onclose = () => {
        if (!stopped) {
          setConnection("Reconnecting");
          apiFetch("/api/snapshot")
            .then((r) => {
              if (r.status === 401) setAuth(false);
            })
            .catch(() => {});
          timer = setTimeout(connect, 2500);
        }
      };
      ws.onerror = () => ws.close();
    };
    connect();
    return () => {
      stopped = true;
      clearTimeout(timer);
      ws?.close();
    };
  }, [auth, refresh]);
  useEffect(() => {
    setOffset(0);
    setPage(null);
    setPageError("");
    setSelectedRecords(new Set());
    setRecordsMessage("");
  }, [tab, search, mode, showHidden]);
  useEffect(() => {
    if (!auth || !["Orders", "Trade history"].includes(tab)) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const loadPage = () => {
      void apiFetch(
        `/api/${tab === "Orders" ? "orders" : "trades"}?limit=25&offset=${offset}&search=${encodeURIComponent(search)}&mode=${mode}${tab === "Orders" && showHidden ? "&hidden=show" : ""}`,
        { signal: controller.signal },
      )
        .then(async (r) => {
          if (r.status === 401) {
            setAuth(false);
            return;
          }
          if (!r.ok)
            throw Error(
              "History unavailable. Retry when the ledger is connected.",
            );
          const result = await r.json();
          if (controller.signal.aborted) return;
          setPage(result);
          setLoadedFor(pageKey);
          setPageError("");
        })
        .catch((e) => {
          if (!controller.signal.aborted && e.name !== "AbortError") setPageError(e.message);
        })
        .finally(() => {
          if (!controller.signal.aborted) timer = setTimeout(loadPage, 2000);
        });
    };
    timer = setTimeout(loadPage, 180);
    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  }, [tab, search, mode, offset, auth, refresh, showHidden]);
  useEffect(() => {
    const fn = (e: KeyboardEvent) => {
      if (e.key === "Escape") setSelected(null);
      if (e.key === "/" && !(e.target instanceof HTMLInputElement)) {
        e.preventDefault();
        searchRef.current?.focus();
      }
    };
    window.addEventListener("keydown", fn);
    return () => window.removeEventListener("keydown", fn);
  }, []);
  async function login(e: React.FormEvent) {
    e.preventDefault();
    setError("");
    try {
      const r = await apiFetch("/api/session", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ username, password }),
      });
      if (!r.ok)
        throw Error(
          r.status === 429
            ? "Too many attempts. Wait one minute."
            : r.status === 503
              ? "No admin account yet. In a terminal on this computer run: python -m src.dashboard.admin setup"
              : "Wrong username or password.",
        );
      setSessionKey((await r.json()).key);
      setPassword("");
      seq.current = 0;
      setAuth(true);
    } catch (e) {
      setError((e as Error).message);
    }
  }
  if (!auth && setupRequired)
    return <FirstRunSetup onDone={(key) => {
      setSessionKey(key);
      seq.current = 0;
      setSetupRequired(false);
      setAuth(true);
    }} />;
  if (!auth)
    return (
      <div className="login-shell">
        <div className="login-brand">
          <Activity /> LatencyScalp
        </div>
        <form onSubmit={login} className="login-card">
          <span className="eyebrow">TRADING OBSERVATORY</span>
          <h1>
            A clear view of
            <br />
            every execution.
          </h1>
          <p>
            Connect to your local monitoring service.
            <br />
            Your trading engine runs independently.
          </p>
          <label htmlFor="username">Username</label>
          <input
            id="username"
            autoComplete="username"
            value={username}
            onChange={(e) => setUsername(e.target.value)}
            required
          />
          <label htmlFor="password">Password</label>
          <input
            id="password"
            type="password"
            autoComplete="current-password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            required
          />
          <button className="primary" disabled={checking}>
            {checking ? "Connecting…" : "Sign in"}
            <ArrowUpRight size={17} />
          </button>
          {error && (
            <p role="alert" className="negative">
              {error}
            </p>
          )}
          <ForgotPassword hosted={hosted} />
          <small>
            <LockKeyhole size={13} /> Admin only · Stays signed in until you
            sign out
          </small>
        </form>
        <footer>
          LOCAL TRADING DESK <span>01 / LOCAL WORKSPACE</span>
        </footer>
      </div>
    );
  const fresh =
    connection === "Live" && !!s?.observed_at && now / 1000 - s.observed_at < 7;
  const positions = (s?.positions || []).filter(
    (p) =>
      (mode === "all" || p.mode === mode) &&
      `${p.ticker} ${p.market} ${p.sport}`
        .toLowerCase()
        .includes(search.toLowerCase()),
  );
  const overviewPositions = (s?.positions || []).filter(p => overviewMode === "all" || p.mode === overviewMode);
  const section = sectionOf(tab);
  const views = section.views.filter(([key]) => key !== "Deployment" || showVps || tab === "Deployment");
  const viewLabel = views.find(([key]) => key === tab)?.[1] ?? tab;
  const canExit = !!s?.engine_online && s?.mode === "live" && connection === "Live";
  const readinessIssues = (s?.readiness || []).some((row) => row.state !== "healthy");
  return (
    <div className="app-shell">
      <aside className="sidebar">
        <a className="brand" href="/" aria-label="LatencyScalp home">
          <span className="brand-symbol">
            <Activity size={20} />
          </span>
          <span className="rail-label" aria-hidden="true">LatencyScalp</span>
        </a>
        <nav>
          {SECTIONS.map(({ name, icon: Icon, views: [[first]] }) => (
            <button
              key={name}
              className={section.name === name ? "active" : ""}
              aria-current={section.name === name ? "page" : undefined}
              onClick={() => navigate(first)}
            >
              <Icon size={20} strokeWidth={1.8} />
              <span className="rail-label">{name}</span>
              {name === "Trades" && !!s?.positions_total && (
                <span className="nav-count" aria-hidden="true">{s.positions_total}</span>
              )}
            </button>
          ))}
        </nav>
        <div className="sidebar-bottom">
          <button className="support-link" aria-label="Support LatencyScalp" onClick={() => setSupportOpen(true)}>
            <Heart size={18} strokeWidth={1.8} />
            <span className="rail-label" aria-hidden="true">Support</span>
          </button>
          <button
            aria-label={`${THEME_LABEL[theme]}. Switch to ${THEME_LABEL[nextTheme(theme)].toLowerCase()}`}
            onClick={() => {
              const next = nextTheme(theme);
              saveTheme(next);
              setTheme(next);
            }}
          >
            <ThemeIcon size={18} strokeWidth={1.8} />
            <span className="rail-label" aria-hidden="true">{THEME_LABEL[theme]}</span>
          </button>
          <button onClick={() => setChangingPassword(true)}>
            <KeyRound size={18} strokeWidth={1.8} />
            <span className="rail-label">Change password</span>
          </button>
          <button
            disabled={logoutBusy}
            onClick={async () => {
              if (!canLeaveSettings()) return;
              setLogoutBusy(true);
              setLogoutError("");
              try {
                const response = await apiFetch("/api/session", { method: "DELETE" });
                if (!response.ok) throw new Error("Logout was not confirmed.");
                clearSessionKey();
                setAuth(false);
                setSnapshot(null);
              } catch {
                setLogoutError("Logout was not confirmed. Your session may still be active. Try again.");
              } finally {
                setLogoutBusy(false);
              }
            }}
          >
            <LogOut size={18} strokeWidth={1.8} />
            <span className="rail-label">{logoutBusy ? "Ending session…" : "End session"}</span>
          </button>
          {logoutError && <p role="alert" className="negative rail-alert">{logoutError}</p>}
          <small aria-hidden="true">v0.4</small>
        </div>
      </aside>
      <main>
        <header className="topbar">
          <div className="breadcrumb">
            {section.name}
            {views.length > 1 && (
              <>
                {" "}
                <span>/</span> <strong>{viewLabel}</strong>
              </>
            )}
          </div>
          <div className="top-actions">
            <span className={`connection ${fresh ? "connected" : ""}`}>
              <i />
              {fresh
                ? "Live updates"
                : connection === "Live"
                  ? "Updates delayed"
                  : connection}
            </span>
            <span className="top-divider" />
            <span className="avatar">LS</span>
          </div>
        </header>
        <OperationalStatus snapshot={s} connected={fresh} navigate={navigate} />
        <div className="content">
          {!fresh && (
            <div className="notice">
              <Clock3 size={16} />
              Updates are delayed. Displayed data may be stale.
              <button onClick={() => setRefresh((v) => v + 1)}>
                Reconnect
              </button>
            </div>
          )}
          {s?.error && <div className="notice warning">{s.error}</div>}
          <div className="page-heading">
            <div className="page-title">
              <div className="page-title-text" key={section.name}>
                <h1>{section.name}</h1>
                <span className="page-sublabel">{SECTION_SUBLABEL[section.name]}</span>
              </div>
              {views.length > 1 && (
                <Subnav section={section.name} views={views} tab={tab} count={s?.positions_total ?? undefined} navigate={navigate} />
              )}
            </div>
            <div className="heading-actions">
              {section.name === "Setup" && (
                <label className="record-toggle" title="Show the VPS deployment page">
                  <input
                    type="checkbox"
                    checked={showVps}
                    onChange={(e) => {
                      setShowVps(e.target.checked);
                      if (!e.target.checked && tab === "Deployment") navigate("Settings");
                    }}
                  />
                  I use a VPS
                </label>
              )}
              {s?.engine_online && (
                <Badge tone="neutral">KALSHI</Badge>
              )}
              <Badge tone={s?.mode === "live" ? "green" : "neutral"}>
                {modeLabel(s?.mode).toUpperCase()}
              </Badge>
              <button
                className="icon-button"
                aria-label="Refresh live connection"
                onClick={() => setRefresh((v) => v + 1)}
              >
                <RefreshCw size={17} />
              </button>
            </div>
          </div>
          <div className="view-stage" key={tab} data-slide={slide.current}>
          {tab === "Deployment" ? (
            <Deployment />
          ) : tab === "Incidents" ? (
            <Incidents />
          ) : tab === "Opportunities" ? (
            <Opportunities />
          ) : tab === "Match review" ? (
            <MatchReview />
          ) : tab === "Alerts" ? (
            <Alerts />
          ) : tab === "Live edge" ? (
            <LiveEdge snapshot={s} fresh={fresh} />
          ) : tab === "Activity log" ? (
            <Operations section="history" />
          ) : tab === "Analytics" ? (
            <Analytics />
          ) : ["Connections", "Settings"].includes(tab) ? (
            <Product key={tab} page={tab} onDirtyChange={onSettingsDirty} />
          ) : tab === "Overview" ? (
            <>
              {!!s?.alerts?.length && (
                <div className="notice warning">
                  {s.alerts.map(human).join(" · ")}{" "}
                  <button className="link-button" onClick={() => navigate("Alerts")}>What to do</button>
                </div>
              )}
              <ProviderErrors errors={s?.provider_errors} />
              <PnlSummary snapshot={s} scope={overviewMode} onScope={setOverviewMode} fresh={fresh} />
              <Operations section="controls" />
              <div className="stats-grid compact-stats">
                <Stat
                  label="Capital deployed"
                  icon={<Wallet size={18} />}
                  value={cash(s?.ledger_available ? overviewPositions.reduce((total, p) => total + Number(p.cost), 0) : null)}
                  sub={`${scopeLabel(overviewMode)} · Remaining cost, excludes fees`}
                />
                <Stat
                  label="Active positions"
                  icon={<ListOrdered size={18} />}
                  value={num(s?.ledger_available ? overviewPositions.length : null)}
                  sub={scopeLabel(overviewMode)}
                />
              </div>
              <HealthRow snapshot={s} fresh={fresh} />
              <SupportCard snapshot={s} />
              <div className="overview-middle single">
                <section className="panel performance">
                  <div className="panel-heading">
                    <div>
                      <h2>Recent exit results</h2>
                      <p>{scopeLabel(overviewMode)} · Latest 25 executed exit fills</p>
                    </div>
                    <Badge>USD</Badge>
                  </div>
                  <ExitChart trades={s?.pnl_scopes?.[overviewMode]?.recent_exits || []} />
                  <div className="chart-foot">
                    <small>
                      Partial exits included · missing cost basis excluded · every fill in Trades → History
                    </small>
                  </div>
                </section>
              </div>
              <section className="panel">
                <div className="panel-heading">
                  <div className="inline-title">
                    <h2>Active positions</h2>
                    <Badge>{s?.ledger_available ? overviewPositions.length : "—"}</Badge>
                  </div>
                  <button
                    className="text-button"
                    onClick={() => navigate("Active positions")}
                  >
                    View all positions
                    <ArrowUpRight size={15} />
                  </button>
                </div>
                {exitMessage && !exitRequest && (
                  <div className="notice" role="status">
                    {exitMessage}
                  </div>
                )}
                <Positions
                  rows={overviewPositions.slice(0, 5)}
                  evidenceFresh={fresh && !!s?.engine_online}
                  select={setSelected}
                  now={now}
                  exit={openExit}
                  canExit={canExit}
                />
              </section>
              <Bankroll snapshot={s} scope={overviewMode} />
              {/* Shown here only when a check needs attention; the status bar always offers it. */}
              {readinessIssues && <Readiness rows={s?.readiness} onNavigate={navigate} />}
            </>
          ) : (
            <section className="panel list-panel">
              <div className="filters">
                <div className="search">
                  <Search size={17} />
                  <input
                    ref={searchRef}
                    aria-label="Search markets"
                    placeholder={
                      tab === "Active positions"
                        ? "Search market or sport…"
                        : "Search market or ticker…"
                    }
                    value={search}
                    onChange={(e) => setSearch(e.target.value)}
                  />
                  <kbd>/</kbd>
                </div>
                <select
                  aria-label="Filter operating mode"
                  value={mode}
                  onChange={(e) => setMode(e.target.value)}
                >
                  {["all", "live", "shadow", "replay", "unknown"].map(
                    (v) => (
                      <option value={v} key={v}>
                        {v === "all" ? "All modes" : modeLabel(v)}
                      </option>
                    ),
                  )}
                </select>
                <span className="results">
                  {tab === "Active positions"
                    ? positions.length
                    : (page?.total ?? "—")}{" "}
                  results
                </span>
              </div>
              {tab === "Active positions" ? (
                <>
                  {exitMessage && !exitRequest && (
                    <div className="notice" role="status">
                      {exitMessage}
                    </div>
                  )}
                  <Exposure snapshot={s} rows={positions} fresh={fresh} renderPositions={holdings => <Positions
                    rows={holdings}
                    evidenceFresh={fresh && !!s?.engine_online}
                    select={setSelected}
                    now={now}
                    exit={openExit}
                    canExit={canExit}
                  />} />
                </>
              ) : null}
              {tab === "Orders" && (
                <div className="record-actions">
                  <button
                    className="danger-button"
                    disabled={recordsBusy || !visibleOrderIds.length}
                    onClick={() => changeRecords("hide", visibleOrderIds)}
                  >
                    Remove selected ({visibleOrderIds.length})
                  </button>
                  <button disabled={recordsBusy || !page?.total || showHidden} onClick={() => changeRecords("hide", null)}>
                    Remove all
                  </button>
                  <label className="record-toggle">
                    <input type="checkbox" checked={showHidden} onChange={(e) => setShowHidden(e.target.checked)} />
                    Show hidden ({page?.hidden_total ?? 0})
                  </label>
                  {showHidden && (
                    <>
                      <button
                        disabled={recordsBusy || !hiddenOrderIds.length}
                        onClick={() => changeRecords("restore", hiddenOrderIds)}
                      >
                        Restore selected
                      </button>
                      <button disabled={recordsBusy || !page?.hidden_total} onClick={() => changeRecords("restore", null)}>
                        Restore all
                      </button>
                    </>
                  )}
                  <span className="product-help">Removing only hides records here; the ledger, P&amp;L and analytics keep them.</span>
                  {recordsMessage && <span role="status">{recordsMessage}</span>}
                </div>
              )}
              {tab === "Trade history" && (
                <div className="record-actions">
                  <button className="danger-button" disabled={!page?.ledger || !selectedRows.length}
                    onClick={() => chooseTradeRemoval(selectedRows.map(row => row.id))}>
                    Remove selected ({selectedRows.length})
                  </button>
                  <button disabled={!page?.ledger || !page.total} onClick={() => chooseTradeRemoval(null)}>Remove all</button>
                  {recordsMessage && <span role="status">{recordsMessage}</span>}
                </div>
              )}
              {tab === "Active positions" ? null : pageError ? (
                <div className="empty" role="alert">
                  <p>{pageError}</p>
                  <button onClick={() => setRefresh((v) => v + 1)}>
                    Retry
                  </button>
                </div>
              ) : !page ? (
                <Empty
                  title="Loading history…"
                  text="Reading committed records from the ledger."
                />
              ) : !page.items.length ? (
                <Empty
                  title="No matching records"
                  text={
                    tab === "Orders" && !showHidden && page.hidden_total
                      ? "Every matching record is hidden. Turn on Show hidden to see or restore them."
                      : "Try another ticker or mode, or wait for confirmed activity."
                  }
                />
              ) : (
                <div className="table-wrap">
                  <table>
                    <thead>
                      <tr>
                        <th className="select-cell">
                          <input
                            type="checkbox"
                            aria-label="Select all records on this page"
                            disabled={recordsBusy}
                            checked={page.items.length > 0 && page.items.every((r) => selectedRecords.has(r.id))}
                            onChange={(e) =>
                              setSelectedRecords(e.target.checked ? new Set(page.items.map((r) => r.id)) : new Set())
                            }
                          />
                        </th>
                        {(tab === "Orders"
                          ? [
                              "Market / time",
                              "Action",
                              "Limit",
                              "Filled / requested",
                              "Fees",
                              "Status",
                              "",
                            ]
                          : [
                              "Market / time",
                              "Contracts",
                              "Exit price",
                              "Pinnodds drop",
                              "Fees¹",
                              "Net P&L",
                              "Exit reason",
                              "",
                            ]
                        ).map((t, i) => (
                          <th key={i}>{t}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {page.items.map((row) => {
                        const order = row as Order,
                          trade = row as Trade,
                          hidden = tab === "Orders" && order.hidden;
                        return (
                          <tr key={row.id} className={hidden ? "hidden-record" : undefined}>
                            <td className="select-cell">
                              <input
                                type="checkbox"
                                aria-label={`Select record ${row.id}`}
                                disabled={recordsBusy}
                                checked={selectedRecords.has(row.id)}
                                onChange={() =>
                                  setSelectedRecords((set) => {
                                    const next = new Set(set);
                                    if (next.has(row.id)) next.delete(row.id);
                                    else next.add(row.id);
                                    return next;
                                  })
                                }
                              />
                            </td>
                            <td>
                              <Market ticker={row.ticker} sport={row.sport} market={row.market} />
                              <small className="row-time">
                                {date(row.time)} · {modeLabel(row.mode)}
                                {tab === "Trade history"
                                  ? ` · ${trade.status}`
                                  : ""}
                                {hidden ? " · Hidden" : ""}
                              </small>
                            </td>
                            {tab === "Orders" ? (
                              <>
                                <td>
                                  {order.action.toUpperCase()}{" "}
                                  {order.side.toUpperCase()}
                                </td>
                                <td>{cents(order.price)}</td>
                                <td className="numeric">
                                  {num(order.filled_quantity)}{" "}
                                  <span className="muted">
                                    / {num(order.quantity)}
                                  </span>
                                </td>
                                <td>{cash(order.fees)}</td>
                                <td>
                                  <Badge
                                    tone={
                                      order.status === "filled"
                                        ? "green"
                                        : order.status === "pending"
                                          ? "amber"
                                          : "neutral"
                                    }
                                  >
                                    {human(order.status)}
                                  </Badge>
                                </td>
                              </>
                            ) : (
                              <>
                                <td>{num(trade.quantity)}</td>
                                <td>{cents(trade.exit_price)}</td>
                                <td className="numeric">{dropPercent(trade.pinnodds_drop_pct)}</td>
                                <td>
                                  {trade.entry_fees == null
                                    ? "—"
                                    : cash(
                                        Number(trade.entry_fees) +
                                          Number(trade.exit_fees),
                                      )}
                                </td>
                                <td>
                                  <Money value={trade.net_pnl} />
                                </td>
                                <td>
                                  <Badge>{human(trade.reason)}</Badge>
                                </td>
                              </>
                            )}
                            <td>
                              <button
                                className="row-open"
                                aria-label={`Details for record ${row.id}`}
                                onClick={() => setSelected(row)}
                              >
                                <ArrowUpRight size={16} />
                              </button>
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}
              {tab !== "Active positions" && (
                <div className="pagination">
                  <small>
                    {tab === "Trade history"
                      ? "One row per executed exit fill. Pinnodds drop is the contract-weighted entry odds drop. ¹ Entry allocation + exit fee. — means unavailable."
                      : "Order acceptance does not imply a fill."}
                  </small>
                  <div>
                    <span>
                      {page?.total
                        ? `${offset + 1}–${Math.min(offset + 25, page.total)} of ${page.total}`
                        : "0 records"}
                    </span>
                    <button
                      aria-label="Previous page"
                      disabled={offset === 0}
                      onClick={() => setOffset((v) => Math.max(0, v - 25))}
                    >
                      <ChevronLeft size={16} />
                    </button>
                    <button
                      aria-label="Next page"
                      disabled={!page || offset + 25 >= page.total}
                      onClick={() => setOffset((v) => v + 25)}
                    >
                      <ChevronRight size={16} />
                    </button>
                  </div>
                </div>
              )}
            </section>
          )}
          </div>
          <footer className="page-footer">
            <span>
              <ShieldCheck size={13} />
              Local trading desk · USD · times shown in your timezone
            </span>
            <span>
              Updated{" "}
              {s?.observed_at
                ? new Date(s.observed_at * 1000).toLocaleTimeString()
                : "—"}
            </span>
          </footer>
        </div>
      </main>
      {tradeRemoval && <TradeRemoval count={tradeRemoval.ids?.length ?? null} close={() => setTradeRemoval(null)} remove={removeTrades} />}
      <PasswordConfirmation />
      {supportOpen && <SupportDialog onClose={() => setSupportOpen(false)} />}
      {changingPassword && (
        <ChangePassword
          onClose={() => setChangingPassword(false)}
          onChanged={() => {
            setChangingPassword(false);
            clearSessionKey();
            setSnapshot(null);
            setError("Password changed. Sign in with the new password.");
            setAuth(false);
          }}
        />
      )}
      {exitRequest && (
        <div className="modal-backdrop">
          <section
            className="detail-modal"
            role="dialog"
            aria-modal="true"
            aria-labelledby="exit-title"
          >
            <h2 id="exit-title">Exit position</h2>
            <p>
              <strong>{exitRequest.position.market || exitRequest.position.ticker}</strong> ·{" "}
              {exitRequest.position.side.toUpperCase()} ·{" "}
              {num(exitRequest.position.quantity)} contracts
            </p>
            <p>
              Production account — this submits real sell orders.{" "}
              Request an exit at available bids. Partial fills remain monitored;
              the final price and completion time are not guaranteed.
            </p>
            {exitMessage && (
              <div className="notice" role="status">
                {exitMessage}
              </div>
            )}
            <div className="product-actions">
              <button disabled={exitBusy} onClick={() => setExitRequest(null)}>
                Cancel
              </button>
              <button
                className="danger-button"
                disabled={exitBusy}
                onClick={submitExit}
              >
                {exitBusy ? "Requesting…" : "Confirm exit"}
              </button>
            </div>
          </section>
        </div>
      )}
      {selected && (
        <div className="modal-backdrop" onClick={() => setSelected(null)}>
          <section
            className="detail-modal"
            role="dialog"
            aria-modal="true"
            aria-label="Record details"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="panel-heading">
              <h2>Record details</h2>
              <button
                autoFocus
                className="icon-button"
                aria-label="Close details"
                onClick={() => setSelected(null)}
              >
                <X size={18} />
              </button>
            </div>
            <Market ticker={selected.ticker} sport={selected.sport} market={selected.market} />
            <dl>
              {Object.entries(selected)
                .filter(([k]) => !["exit_token", "target_verified_until", "position_id"].includes(k))
                .map(([k, v]) => (
                  <React.Fragment key={k}>
                    <dt>{k === "pinnodds_drop_pct" ? "Pinnodds drop" : human(k)}</dt>
                    <dd>
                      {v == null
                        ? "Unavailable"
                        : k === "pinnodds_drop_pct"
                          ? dropPercent(v)
                          : typeof v === "boolean"
                          ? v
                            ? "Yes"
                            : "No"
                          : String(v)}
                    </dd>
                  </React.Fragment>
                ))}
            </dl>
          </section>
        </div>
      )}
    </div>
  );
}
const root = document.getElementById("root");
if (root) createRoot(root).render(<App />);
