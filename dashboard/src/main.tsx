import React, { useEffect, useState, useRef, useCallback } from "react";
import { modeLabel } from "./modes";
import { apiFetch, clearSessionKey, setSessionKey, streamProtocols } from "./session";
import { ChangePassword, PasswordConfirmation } from "./Account";
import { createRoot } from "react-dom/client";
import {
  Activity,
  ArrowUpRight,
  BarChart3,
  Check,
  ChevronLeft,
  ChevronRight,
  Clock3,
  History,
  LayoutDashboard,
  ListOrdered,
  KeyRound,
  LockKeyhole,
  LogOut,
  Radio,
  RefreshCw,
  Search,
  ShieldCheck,
  Wallet,
  X,
} from "lucide-react";
import type { Position, Order, Trade, Snapshot, Page } from "./types";
import "./styles.css";
import { Product } from "./Product";
import { Operations } from "./Operations";
import { Analytics } from "./Analytics";
import { ProviderErrors } from "./ProviderErrors";
import { Readiness } from "./Readiness";
import { OperationalStatus } from "./OperationalStatus";
import { Opportunities } from "./Opportunities";
import { Exposure } from "./Exposure";
import { PnlSummary, scopeLabel } from "./PnlSummary";
import { Bankroll } from "./Bankroll";
import { Incidents } from "./Incidents";
import { Deployment } from "./Deployment";
const cash = (v: unknown) =>
  v == null
    ? "—"
    : new Intl.NumberFormat("en-US", {
        style: "currency",
        currency: "USD",
      }).format(Number(v));
const cents = (v: unknown) =>
  v == null ? "—" : `${Number(v).toFixed(2).replace(/\.00$/, "")}¢`;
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
  venue = "kalshi",
  market,
}: {
  ticker: string;
  sport: string;
  venue?: string;
  market?: string;
}) {
  return (
    <div className="market">
      <span className="market-icon">{sport.slice(0, 1)}</span>
      <div>
        <strong title={ticker}>{market || ticker}</strong>
        <small>
          {sport} · {venue === "polymarket" ? "Polymarket" : "Kalshi"}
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
function Health({ label, good }: { label: string; good: boolean }) {
  return (
    <div className="health-row">
      <span>{label}</span>
      <span className={good ? "positive" : "muted"}>
        {good && <Check size={13} />} {good ? "Connected" : "Unavailable"}
      </span>
    </div>
  );
}
function ExitChart({ trades }: { trades: Trade[] }) {
  const rows = trades
    .filter((t) => t.net_pnl != null)
    .slice(0, 20)
    .reverse();
  if (!rows.length)
    return (
      <Empty
        title="Waiting for realized exits"
        text="Results appear when exit cost and fee accounting is available."
      />
    );
  const max = Math.max(1, ...rows.map((t) => Math.abs(Number(t.net_pnl))));
  return (
    <div className="chart">
      <div className="chart-labels">
        <span>{cash(max)}</span>
        <span>$0</span>
        <span>{cash(-max)}</span>
      </div>
      <svg
        viewBox="0 0 720 180"
        role="img"
        aria-label="Net profit or loss per recent exit fill"
      >
        {[10, 90, 170].map((y) => (
          <line
            key={y}
            x1="0"
            y1={y}
            x2="720"
            y2={y}
            className={y === 90 ? "baseline" : "gridline"}
          />
        ))}
        {rows.map((r, i) => {
          const h = (Math.abs(Number(r.net_pnl)) / max) * 72,
            w = 720 / rows.length;
          return (
            <rect
              key={r.id}
              x={i * w + 6}
              y={Number(r.net_pnl) >= 0 ? 90 - h : 90}
              width={Math.max(2, w - 12)}
              height={Math.max(1, h)}
              rx="3"
              className={Number(r.net_pnl) >= 0 ? "bar-up" : "bar-down"}
            >
              <title>
                {r.market || r.ticker}: {cash(r.net_pnl)}
              </title>
            </rect>
          );
        })}
      </svg>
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
                <Market ticker={p.ticker} sport={p.sport} venue={p.venue} market={p.market} />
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
              <td>{cents(p.target)}</td>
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
                  {p.urgent_exit_status.held_to_resolution && <> Below venue minimum; held to resolution.</>}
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
                          ? "Update the engine to enable position exits"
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
    [checking, setChecking] = useState(true),
    [username, setUsername] = useState(""),
    [password, setPassword] = useState(""),
    [error, setError] = useState(""),
    [changingPassword, setChangingPassword] = useState(false);
  const [logoutBusy, setLogoutBusy] = useState(false);
  const [logoutError, setLogoutError] = useState("");
  const [s, setSnapshot] = useState<Snapshot | null>(null),
    [tab, setTab] = useState("Overview"),
    [connection, setConnection] = useState("Connecting"),
    [now, setNow] = useState(Date.now());
  const [search, setSearch] = useState(""),
    [overviewMode, setOverviewMode] = useState("all"),
    [mode, setMode] = useState("all"),
    [venue, setVenue] = useState("all"),
    [offset, setOffset] = useState(0),
    [loadedPage, setPage] = useState<Page<Order | Trade> | null>(null),
    [loadedFor, setLoadedFor] = useState(""),
    [pageError, setPageError] = useState(""),
    [selectedRecords, setSelectedRecords] = useState<Set<string>>(new Set()),
    [showHidden, setShowHidden] = useState(false),
    [recordsBusy, setRecordsBusy] = useState(false),
    [recordsMessage, setRecordsMessage] = useState("");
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
  const navigate = (next: string) => {
    if (next === tab || !canLeaveSettings()) return;
    setTab(next);
    setSearch("");
    setMode("all");
    setVenue("all");
  };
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
  const pageKey = `${tab}:${search}:${mode}:${venue}:${offset}:${showHidden}`;
  const recordKind = tab === "Orders" ? "orders" : "trades";
  // Hiding changes only these two lists; the ledger, P&L and analytics keep every record.
  async function changeRecords(verb: "hide" | "restore", ids: string[] | null) {
    const noun = tab === "Orders" ? "order" : "trade";
    const count = ids ? ids.length : verb === "hide" ? page?.total ?? 0 : page?.hidden_total ?? 0;
    const what = ids ? `${count} selected ${noun}${count === 1 ? "" : "s"}` : `all ${noun}s`;
    const question = verb === "hide"
      ? `Remove ${what} from this list? They stay in the trading ledger, P&L and analytics, and can be restored with Show hidden.`
      : `Restore ${what} to this list?`;
    if (!window.confirm(question)) return;
    setRecordsBusy(true);
    setRecordsMessage("");
    try {
      const r = await apiFetch(`/api/records/${recordKind}/${verb}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(ids ? { ids } : { all: true }),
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
        }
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
  }, [tab, search, mode, venue, showHidden]);
  useEffect(() => {
    if (!auth || !["Orders", "Trade history"].includes(tab)) return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    const loadPage = () => {
      void apiFetch(
        `/api/${tab === "Orders" ? "orders" : "trades"}?limit=25&offset=${offset}&search=${encodeURIComponent(search)}&mode=${mode}&venue=${venue}${showHidden ? "&hidden=show" : ""}`,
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
  }, [tab, search, mode, venue, offset, auth, refresh, showHidden]);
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
      (venue === "all" || p.venue === venue) &&
      `${p.ticker} ${p.market} ${p.sport}`
        .toLowerCase()
        .includes(search.toLowerCase()),
  );
  const overviewPositions = (s?.positions || []).filter(p => overviewMode === "all" || p.mode === overviewMode);
  const nav = [
    ["Overview", LayoutDashboard],
    ["Active positions", Activity],
    ["Orders", ListOrdered],
    ["Trade history", History],
    ["Connections", LockKeyhole],
    ["Settings", ShieldCheck],
    ["Operations", Activity],
    ["Analytics", BarChart3],
    ["Opportunities", Radio],
    ["Incidents", ShieldCheck],
    ["Deployment", ShieldCheck],
  ] as const;
  const titles: Record<string, string> = {
    Overview: "Your trading desk, at a glance.",
    Operations: "Service supervision and an auditable record of every command.",
    Analytics: "Recorded performance, timing and verification evidence.",
    Opportunities: "Follow recorded signals from source alert to fills and exits.",
    Incidents: "Observed problems, their current effect and recovery evidence.",
    Deployment: "Private VPS access, reviewed releases and persistent deployment jobs.",
    Connections: "Secure credentials for your local engine.",
    Settings: "Sports, strategy and engine controls.",
    "Active positions": "Every open position. One clear view.",
    Orders: "From submission to confirmed execution.",
    "Trade history": "The record behind every realized result.",
  };
  return (
    <div className="app-shell">
      <aside className="sidebar">
        <a className="brand" href="/" aria-label="LatencyScalp home">
          <span className="brand-symbol">
            <Activity size={22} />
          </span>
          Latency<span>Scalp</span>
        </a>
        <div className="workspace">
          <span className="workspace-icon">L</span>
          <div>
            <strong>Local workspace</strong>
            <small>Single trading engine</small>
          </div>
          <ShieldCheck size={15} />
        </div>
        <span className="nav-label">MONITOR</span>
        <nav>
          {nav.map(([label, Icon]) => (
            <button
              title={label}
              key={label}
              className={tab === label ? "active" : ""}
              onClick={() => navigate(label)}
            >
              <Icon size={18} />
              {label}
              {label === "Active positions" && (
                <span className="nav-count">{s?.positions_total ?? "—"}</span>
              )}
            </button>
          ))}
        </nav>
        <div className="sidebar-bottom">
          <div className="readonly">
            <ShieldCheck size={17} />
            <div>
              <strong>Local controls</strong>
              <p>Trading stays with your engine.</p>
            </div>
          </div>
          <button onClick={() => setChangingPassword(true)}>
            <KeyRound size={16} />
            Change password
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
            <LogOut size={16} />
            {logoutBusy ? "Ending session…" : "End session"}
          </button>
          {logoutError && <p role="alert" className="negative">{logoutError}</p>}
          <small>
            LATENCYSCALP <span>DESK v0.4</span>
          </small>
        </div>
      </aside>
      <main>
        <header className="topbar">
          <div className="breadcrumb">
            Workspace <span>/</span>
            <strong>{tab}</strong>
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
            <div>
              <span className="eyebrow">EXECUTION INTELLIGENCE</span>
              <h1>{tab}</h1>
              <p>{titles[tab]}</p>
            </div>
            <div className="heading-actions">
              {s?.engine_online && (
                <Badge tone="neutral">
                  {s.trading_venues === "both"
                    ? "KALSHI + POLYMARKET"
                    : (s.trading_venues || "kalshi").toUpperCase()}
                </Badge>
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
          {tab === "Deployment" ? (
            <Deployment />
          ) : tab === "Incidents" ? (
            <Incidents />
          ) : tab === "Opportunities" ? (
            <Opportunities />
          ) : tab === "Operations" ? (
            <Operations />
          ) : tab === "Analytics" ? (
            <Analytics />
          ) : ["Connections", "Settings"].includes(tab) ? (
            <Product key={tab} page={tab} onDirtyChange={onSettingsDirty} />
          ) : tab === "Overview" ? (
            <>
              <PnlSummary snapshot={s} scope={overviewMode} onScope={setOverviewMode} fresh={fresh} />
              <Bankroll snapshot={s} scope={overviewMode} />
              <div className="stats-grid">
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
              <div className="overview-middle">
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
                    <span>
                      <i className="legend-dot" />
                      Realized exit P&L
                    </span>
                    <small>
                      Partial exits included · missing cost basis excluded
                    </small>
                  </div>
                </section>
                <section className="panel engine">
                  <div className="panel-heading">
                    <h2>Engine health</h2>
                    <Radio size={17} />
                  </div>
                  <div className="engine-state">
                    <span className={`pulse ${s?.engine_online ? "on" : ""}`} />
                    <div>
                      <strong>
                        {s?.engine_online
                          ? human(s.trading_mode)
                          : "Engine offline"}
                      </strong>
                      <small>
                        {s?.ready
                          ? "Ready for entries"
                          : "Not ready for entries"}
                      </small>
                    </div>
                  </div>
                  <Health
                    label="Kalshi exchange"
                    good={s?.feeds?.kalshi_connected === true}
                  />
                  <Health
                    label="Pinnodds signal feed"
                    good={s?.feeds?.pinnodds_connected === true}
                  />
                  <Health
                    label="Order books"
                    good={s?.feeds?.books_synchronized === true}
                  />
                  <Health
                    label="Trading ledger"
                    good={s?.ledger_available === true}
                  />
                  <div className="engine-note">
                    <Clock3 size={14} />
                    Signal age
                    <strong>
                      {s?.feeds?.pinnodds_age_seconds == null
                        ? "—"
                        : `${Number(s.feeds.pinnodds_age_seconds).toFixed(1)}s`}
                    </strong>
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
                <Positions
                  rows={overviewPositions.slice(0, 5)}
                  evidenceFresh={fresh && !!s?.engine_online}
                  select={setSelected}
                  now={now}
                />
              </section>
              {!!s?.alerts?.length && (
                <div className="notice warning">
                  {s.alerts.map(human).join(" · ")}
                </div>
              )}
              <ProviderErrors errors={s?.provider_errors} />
              <Readiness rows={s?.readiness} onNavigate={navigate} />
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
                <select
                  aria-label="Filter venue"
                  value={venue}
                  onChange={(e) => setVenue(e.target.value)}
                >
                  <option value="all">All venues</option>
                  <option value="kalshi">Kalshi</option>
                  <option value="polymarket">Polymarket</option>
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
                    canExit={
                      !!s?.engine_online &&
                      s?.mode === "live" &&
                      connection === "Live"
                    }
                  />} />
                </>
              ) : null}
              {tab !== "Active positions" && (
                <div className="record-actions">
                  <button
                    className="danger-button"
                    disabled={recordsBusy || !page?.items.some((r) => selectedRecords.has(r.id) && !r.hidden)}
                    onClick={() => changeRecords("hide", (page?.items || []).filter((r) => selectedRecords.has(r.id) && !r.hidden).map((r) => r.id))}
                  >
                    Remove selected ({(page?.items || []).filter((r) => selectedRecords.has(r.id) && !r.hidden).length})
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
                        disabled={recordsBusy || !page?.items.some((r) => selectedRecords.has(r.id) && r.hidden)}
                        onClick={() => changeRecords("restore", (page?.items || []).filter((r) => selectedRecords.has(r.id) && r.hidden).map((r) => r.id))}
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
                    !showHidden && page.hidden_total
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
                          trade = row as Trade;
                        return (
                          <tr key={row.id} className={row.hidden ? "hidden-record" : undefined}>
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
                              <Market ticker={row.ticker} sport={row.sport} venue={row.venue} market={row.market} />
                              <small className="row-time">
                                {date(row.time)} · {modeLabel(row.mode)}
                                {tab === "Trade history"
                                  ? ` · ${trade.status}`
                                  : ""}
                                {row.hidden ? " · Hidden" : ""}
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
                      ? "One row per executed exit fill. ¹ Entry allocation + exit fee; — means unavailable."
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
      <PasswordConfirmation />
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
            <Market ticker={selected.ticker} sport={selected.sport} venue={selected.venue} market={selected.market} />
            <dl>
              {Object.entries(selected)
                .filter(([k]) => k !== "exit_token")
                .map(([k, v]) => (
                  <React.Fragment key={k}>
                    <dt>{human(k)}</dt>
                    <dd>
                      {v == null
                        ? "Unavailable"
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
