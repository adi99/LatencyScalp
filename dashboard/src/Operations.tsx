import React, { useEffect, useRef, useState } from "react";
import { apiFetch } from "./session";

type Command = {
  id: string;
  action: string;
  state: string;
  message: string;
  created_at: string;
  mode: string;
  actor: string;
};
type Status = {
  supervisor_online: boolean;
  engine_online: boolean;
  mode: string;
  trading_mode: string;
  positions: number | null;
  orders: number | null;
  commands: Command[];
  reasons: string[];
  revision?: string | null;
  process?: { state: string; exit_code?: number | null; ended_at?: string;
    shutdown_reason?: string; error_details?: string; startup_errors?: string[] };
  shutdown_requested?: boolean;
  emergency_exit_requested?: boolean;
};
type Audit = {
  id: number;
  time: string;
  actor: string;
  action: string;
  outcome: string;
  revision?: string;
  command_id?: string;
};
type Request = {
  id: string;
  action: string;
  mode: string;
  revision: string;
  confirmation?: string;
};
const human = (value: string) => value.replaceAll("_", " ");
const VENUE_NAMES: Record<string, string> = {
  kalshi: "Kalshi",
  polymarket: "Polymarket",
  both: "Kalshi + Polymarket",
};
const stamp = (value: string) => new Date(value).toLocaleString();

export function Operations() {
  const [status, setStatus] = useState<Status | null>(null),
    [audit, setAudit] = useState<Audit[]>([]);
  const [offset, setOffset] = useState(0),
    [total, setTotal] = useState(0),
    [mode, setMode] = useState("shadow"),
    [venues, setVenues] = useState("kalshi");
  // Polymarket has no demo exchange, so demo starts need Kalshi alone.
  const demoAllowed = venues === "kalshi";
  const [confirmLive, setConfirmLive] = useState(false),
    [message, setMessage] = useState("");
  const cancelLive = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    if (!confirmLive) return;
    // Focus the safe choice; Escape cancels.
    cancelLive.current?.focus();
    const close = (e: KeyboardEvent) => {
      if (e.key === "Escape") setConfirmLive(false);
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [confirmLive]);
  const [busy, setBusy] = useState(false),
    [retry, setRetry] = useState<Request | null>(null);
  async function load() {
    const [stateResponse, auditResponse] = await Promise.all([
      apiFetch("/api/operations"),
      apiFetch(`/api/activity?offset=${offset}`),
    ]);
    if (!stateResponse.ok || !auditResponse.ok)
      throw Error("Operation history is unavailable. Check your session.");
    const state = await stateResponse.json();
    const history = await auditResponse.json();
    const settings = await apiFetch("/api/settings");
    if (settings.ok) {
      const saved = String((await settings.json()).values?.TRADING_VENUES || "kalshi");
      setVenues(saved);
      if (saved !== "kalshi") setMode((m) => (m === "demo" ? "shadow" : m));
    }
    setStatus(state);
    setAudit(history.items);
    setTotal(history.total);
  }
  useEffect(() => {
    let alive = true;
    const update = () =>
      load().catch((e) => {
        if (alive) {
          setMessage(e.message);
          setStatus(null);
        }
      });
    update();
    const timer = setInterval(update, 3000);
    return () => {
      alive = false;
      clearInterval(timer);
    };
  }, [offset]);
  async function send(request: Request) {
    setBusy(true);
    setRetry(request);
    setMessage("Sending command…");
    try {
      const response = await apiFetch("/api/commands", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(request),
      });
      if (!response.ok) throw Error(await response.text());
      const command = await response.json();
      setMessage(
        `Command ${command.id}: ${human(command.state)}. Follow its status below.`,
      );
      setRetry(null);
      await load();
    } catch (e) {
      setMessage(
        (e as Error).message +
          " Retry uses the same command ID; an interrupted request may still be running.",
      );
    } finally {
      setBusy(false);
    }
  }
  async function issue(action: string) {
    if (
      action === "emergency_exit" &&
      !window.confirm(
        "Request immediate exits at available bids and shut down? Fills are not guaranteed; unresolved exposure will remain monitored.",
      )
    )
      return;
    if (
      action === "shutdown" &&
      !window.confirm(
        "Stop new entries and request safe shutdown? The engine stays connected while exposure remains.",
      )
    )
      return;
    setBusy(true);
    try {
      // Only start and resume are checked against the saved configuration.
      // Other commands record the engine's loaded revision, so an emergency
      // exit never waits on reading settings.
      let revision = status?.revision ?? "";
      if (action === "start" || action === "resume") {
        const response = await apiFetch("/api/settings");
        if (!response.ok) throw Error("Cannot read configuration revision");
        revision = (await response.json()).revision;
      }
      await send({
        id: crypto.randomUUID(),
        action,
        mode: action === "start" ? mode : status?.mode || "unknown",
        revision,
        // Sent only after the operator confirms the production dialog; the
        // supervisor still refuses a live start without it.
        ...(action === "start" && mode === "live"
          ? { confirmation: "START LIVE" }
          : {}),
      });
    } catch (e) {
      setMessage((e as Error).message);
    } finally {
      setBusy(false);
    }
  }
  const active = status?.commands.some((c) =>
    ["requested", "running"].includes(c.state),
  );
  return (
    <div className="product">
      <section className="product-card">
        <div className="product-card-heading">
          <h2>Trading service</h2>
          <span className="badge">
            {status?.supervisor_online
              ? "Supervisor connected"
              : "Supervisor unavailable"}
          </span>
        </div>
        <p>
          The engine runs independently of this dashboard. Starts are always
          paused. A shutdown request remains in progress until the engine
          confirms its safe exit.
        </p>
        <div className="operation-facts">
          <span>
            Engine{" "}
            <strong>
              {status?.engine_online
                ? human(status.trading_mode)
                : "Not reachable"}
            </strong>
          </span>
          <span>
            Open positions <strong>{status?.positions ?? "Unknown"}</strong>
          </span>
          <span>
            Pending orders <strong>{status?.orders ?? "Unknown"}</strong>
          </span>
          <span>
            Venues for next start <strong>{VENUE_NAMES[venues] || venues}</strong>
          </span>
        </div>
        {!!status?.reasons.length && (
          <p>{status.reasons.map(human).join(", ")}</p>
        )}
        {!status?.engine_online && status?.process &&
          ["failed", "stopped"].includes(status.process.state) && (
          <div className="notice warning" role="status">
            <strong>{status.process.state === "failed" ? "Engine failed" : "Engine stopped"}</strong>
            <p>{status.process.shutdown_reason || status.process.startup_errors?.join("; ") || "No shutdown reason was recorded by this engine version."}</p>
            <p>Exit code: {status.process.exit_code ?? "Unknown"}
              {status.process.ended_at && ` · ${stamp(status.process.ended_at)}`}</p>
            {status.process.error_details && (
              <details><summary>Error details</summary>
                <pre style={{ whiteSpace: "pre-wrap", overflowWrap: "anywhere" }}>{status.process.error_details}</pre>
              </details>
            )}
          </div>
        )}
        {(status?.shutdown_requested || status?.emergency_exit_requested) && (
          <div className="notice warning">
            Resolving exposure. Keep the engine and exchange connectivity
            running.
          </div>
        )}
        <div className="product-grid">
          <label>
            Mode for next start
            <select
              value={mode}
              disabled={busy}
              onChange={(e) => setMode(e.target.value)}
            >
              {["shadow", "demo", "live"].map((m) => (
                <option key={m} value={m} disabled={m === "demo" && !demoAllowed}>
                  {m === "live"
                    ? "Production (real money)"
                    : m === "demo"
                      ? demoAllowed
                        ? "Kalshi demo exchange"
                        : "Kalshi demo exchange (Kalshi only)"
                      : "Shadow (no orders)"}
                </option>
              ))}
            </select>
          </label>
        </div>
        <p className="product-help">
          Venues come from Settings &rarr; Trading venues.
          {!demoAllowed &&
            " Demo needs the Kalshi-only venue choice: Polymarket has no demo exchange."}
        </p>
        <div className="product-actions">
          <button
            className="primary"
            disabled={
              busy ||
              !!retry ||
              !status?.supervisor_online ||
              !!status?.engine_online ||
              !!active
            }
            onClick={() =>
              mode === "live" ? setConfirmLive(true) : issue("start")
            }
          >
            Start engine paused
          </button>
          <button
            disabled={busy || !!retry || !status?.engine_online || !!active}
            onClick={() => issue("pause")}
          >
            Pause entries
          </button>
          <button
            disabled={busy || !!retry || !status?.engine_online || !!active}
            onClick={() => issue("resume")}
          >
            Resume entries
          </button>
          <button
            disabled={busy || !!retry || !status?.engine_online || !!active}
            onClick={() => issue("shutdown")}
          >
            Safe shutdown
          </button>
          <button
            className="danger-button"
            disabled={busy || !status?.engine_online}
            onClick={() => issue("emergency_exit")}
          >
            Emergency exit & shutdown
          </button>
        </div>
        {retry && (
          <div className="product-actions">
            <button disabled={busy} onClick={() => send(retry)}>
              Retry command {retry.id.slice(0, 8)}
            </button>
            <button
              disabled={busy}
              onClick={() => {
                setRetry(null);
                setMessage(
                  "Inspect the command history before issuing another action.",
                );
              }}
            >
              Inspect before another action
            </button>
          </div>
        )}
        {message && <p role="status">{message}</p>}
      </section>
      {confirmLive && (
        <div
          className="modal-backdrop centered"
          onClick={() => setConfirmLive(false)}
        >
          <section
            className="confirm-modal"
            role="alertdialog"
            aria-modal="true"
            aria-labelledby="live-title"
            aria-describedby="live-description"
            onClick={(e) => e.stopPropagation()}
          >
            <h2 id="live-title">Start production with real money?</h2>
            <div id="live-description">
              <p>
                The engine will trade with real money on{" "}
                <strong>
                  {venues === "both"
                    ? "your Kalshi production account and your Polymarket wallet"
                    : venues === "polymarket"
                      ? "your Polymarket wallet"
                      : "your Kalshi production account"}
                </strong>
                . Orders placed after you resume use real money and can lose it.
              </p>
              <ul>
                <li>It starts with new entries paused.</li>
                <li>Trading begins only when you press Resume entries.</li>
                <li>Saved settings and credentials apply to this start.</li>
              </ul>
            </div>
            <div className="product-actions">
              <button ref={cancelLive} onClick={() => setConfirmLive(false)}>
                Cancel
              </button>
              <button
                className="danger-button"
                disabled={busy}
                onClick={() => {
                  setConfirmLive(false);
                  issue("start");
                }}
              >
                Start production
              </button>
            </div>
          </section>
        </div>
      )}
      <section className="product-card">
        <h2>Command history</h2>
        <p>
          Requests are durable and idempotent. “Needs attention” means the
          outcome is uncertain; it does not mean exposure is closed.
        </p>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                {[
                  "Requested",
                  "Action / mode",
                  "Status",
                  "Result",
                  "Command ID",
                ].map((h) => (
                  <th key={h}>{h}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {status?.commands.map((c) => (
                <tr key={c.id}>
                  <td>{stamp(c.created_at)}</td>
                  <td>
                    {human(c.action)}
                    <small>{c.mode}</small>
                  </td>
                  <td>
                    <span className="badge">{human(c.state)}</span>
                  </td>
                  <td>{c.message}</td>
                  <td>
                    <code>{c.id.slice(0, 8)}</code>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        {!status?.commands.length && <p>No commands recorded.</p>}
      </section>
      <section className="product-card">
        <h2>Audit history</h2>
        <p>
          Local sessions, configuration changes and operator commands.
          Credential values are never included.
        </p>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                {["Time", "Actor", "Action", "Outcome", "Configuration"].map(
                  (h) => (
                    <th key={h}>{h}</th>
                  ),
                )}
              </tr>
            </thead>
            <tbody>
              {audit.map((row) => (
                <tr key={row.id}>
                  <td>{stamp(row.time)}</td>
                  <td>{row.actor}</td>
                  <td>{row.action}</td>
                  <td>{human(row.outcome)}</td>
                  <td>{row.revision?.slice(0, 8) || "—"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="product-actions">
          <button
            disabled={!offset}
            onClick={() => setOffset(Math.max(0, offset - 50))}
          >
            Previous
          </button>
          <span>
            {total ? offset + 1 : 0}–{Math.min(total, offset + 50)} of {total}
          </span>
          <button
            disabled={offset + 50 >= total}
            onClick={() => setOffset(offset + 50)}
          >
            Next
          </button>
        </div>
      </section>
    </div>
  );
}
