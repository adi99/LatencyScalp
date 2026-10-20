import React, { useEffect, useRef, useState } from "react";
import { modeLabel } from "./modes";
import { apiFetch } from "./session";
import { RestartChecklist, type RestartEvidence } from "./SettingsReview";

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
  latency_gate?: { ready: boolean; reasons: string[]; captured_at?: number; baseline_run_id?: string };
  // Stage of the engine the supervisor launched; null when it cannot tell.
  deployment_stage?: string | null;
  supervisor_online: boolean;
  alert_delivery?: {configured: boolean; pending: number; error: string | null};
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
type LiveConfirmation = { revision: string; venues: string };
const human = (value: string) => value.replaceAll("_", " ");
const VENUE_NAMES: Record<string, string> = {
  kalshi: "Kalshi",
  polymarket: "Polymarket",
  both: "Kalshi + Polymarket",
};
const stamp = (value: string) => new Date(value).toLocaleString();

export function Operations() {
  const [restart, setRestart] = useState<RestartEvidence>();
  const [status, setStatus] = useState<Status | null>(null),
    [audit, setAudit] = useState<Audit[]>([]);
  const [offset, setOffset] = useState(0),
    [total, setTotal] = useState(0),
    [mode, setMode] = useState("shadow"),
    [venues, setVenues] = useState("kalshi");
  const [confirmLive, setConfirmLive] = useState<LiveConfirmation | null>(null),
    [liveWarning, setLiveWarning] = useState(""),
    [message, setMessage] = useState("");
  const cancelLive = useRef<HTMLButtonElement>(null);
  const [busy, setBusy] = useState(false),
    [retry, setRetry] = useState<Request | null>(null);
  useEffect(() => {
    if (!confirmLive || busy) return;
    // Focus the safe choice; Escape cancels.
    cancelLive.current?.focus();
    const close = (e: KeyboardEvent) => {
      if (e.key === "Escape") setConfirmLive(null);
    };
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [confirmLive, busy]);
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
      const settingsData = await settings.json();
      setRestart(settingsData.engine_online ? settingsData.restart : undefined);
      const saved = String(settingsData.values?.TRADING_VENUES || "kalshi");
      setVenues(saved);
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
        command.state === "sent_to_engine"
          ? command.message
          : `Command ${command.id}: ${human(command.state)}. Follow its status below.`,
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
  async function liveSettings(): Promise<LiveConfirmation> {
    const response = await apiFetch("/api/settings");
    if (!response.ok) throw Error("Cannot read configuration for confirmation");
    const settings = await response.json();
    if (!settings.revision) throw Error("Configuration revision is unavailable");
    return { revision: settings.revision, venues: String(settings.values?.TRADING_VENUES || "kalshi") };
  }
  async function prepareLiveStart() {
    setBusy(true);
    setLiveWarning("");
    try {
      setConfirmLive(await liveSettings());
    } catch (e) {
      setMessage((e as Error).message);
    } finally {
      setBusy(false);
    }
  }
  async function issue(action: string, confirmed?: LiveConfirmation) {
    if (
      action === "emergency_exit" &&
      !window.confirm(
        `EMERGENCY EXIT & SHUTDOWN\nMode: ${modeLabel(status?.mode)}. Affected engine positions: ${status?.positions ?? "Unknown"}. Open orders: ${status?.orders ?? "Unknown"}.\nThese are the last reported counts; exposure may have changed. Request immediate exits at available bids and shut down? Fills are not guaranteed; unresolved exposure will remain monitored.`,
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
      if (action === "start" && mode === "live") {
        if (!confirmed) throw Error("Review the production confirmation first");
        const current = await liveSettings();
        if (current.revision !== confirmed.revision || current.venues !== confirmed.venues) {
          setConfirmLive(current);
          setLiveWarning("Saved settings changed. Review the updated configuration and confirm again.");
          return;
        }
        revision = confirmed.revision;
        setConfirmLive(null);
      } else if (action === "start" || action === "resume") {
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
  const startBlockers = [
    ...(busy ? ["A request is in progress."] : []),
    ...(retry ? ["Resolve the interrupted request using Retry or Inspect before another action."] : []),
    ...(!status?.supervisor_online ? ["The supervisor is unavailable. Restore the local supervisor before starting an engine."] : []),
    ...(status?.engine_online ? ["An engine is already running. The mode selector applies to the next start; it does not switch the running engine."] : []),
    ...(active ? ["A supervised command is still queued or running. Check Command history."] : []),
  ];
  const engineControlsReason = busy ? "A request is in progress."
    : retry ? "Resolve the interrupted request first."
    : !status?.engine_online ? "No reachable engine: Pause, Resume and Safe shutdown require a running engine."
    : !status.supervisor_online ? "Supervisor unavailable; supervised controls cannot be delivered. Emergency exit remains available directly."
    : active ? "A command is queued or running; wait for its outcome." : "";
  // A tiny-stage live engine collects the baseline, so only full production needs it.
  const gateBlocksResume = status?.mode === "live" && !status.latency_gate?.ready
    && status.deployment_stage !== "tiny_production";
  return (
    <div className="product">
      <RestartChecklist evidence={restart} />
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
        <p>Critical webhook: {status?.alert_delivery?.configured ? 'Configured' : 'Not configured'} · Pending: {status?.alert_delivery?.pending ?? 'unknown'} {status?.alert_delivery?.error}</p>
        <div className="product-grid">
          <label>
            Mode for next start
            <select
              value={mode}
              disabled={busy}
              onChange={(e) => setMode(e.target.value)}
            >
              {["shadow", "live"].map((m) => (
                <option key={m} value={m}>
                  {m === "live"
                    ? "Production (real money)"
                    : "Paper trading (simulated fills, no real orders)"}
                </option>
              ))}
            </select>
          </label>
        </div>
        <p className="product-help">
          Venues come from Settings &rarr; Trading venues.
          {mode === "live" && status?.latency_gate && !status.latency_gate.ready &&
            " No valid latency baseline: live starts at the tiny stage (PRODUCTION_ALLOCATION_FRACTION, 1% by default) so it can collect one. Capture it below, then restart for full production."}
        </p>
        {!!startBlockers.length && <section className="notice warning" aria-label="Why Start is disabled">
          <strong>Start engine paused is unavailable</strong>
          <ul>{startBlockers.map((reason, i) => <li key={i}>{reason}</li>)}</ul>
        </section>}
        {engineControlsReason && <p role="status">{engineControlsReason}</p>}
        {!status?.engine_online && <p className="product-help">Emergency exit is unavailable because no engine is reachable. This does not confirm that venue exposure is zero.</p>}
        <div className="product-actions">
          <button
            className="primary"
            disabled={startBlockers.length > 0}
            title={startBlockers.join(' ')}
            onClick={() =>
              mode === "live" ? prepareLiveStart() : issue("start")
            }
          >
            Start engine paused
          </button>
          <button
            disabled={busy || !!retry || !status?.supervisor_online || !status?.engine_online || !!active}
            title={engineControlsReason}
            onClick={() => issue("pause")}
          >
            Pause entries
          </button>
          <button
            disabled={busy || !!retry || !status?.supervisor_online || !status?.engine_online || !!active || gateBlocksResume}
            title={engineControlsReason || (gateBlocksResume ? 'Full-production Resume requires a passing measured latency baseline.' : '')}
            onClick={() => issue("resume")}
          >
            Resume entries
          </button>
          <button
            disabled={busy || !!retry || !status?.supervisor_online || !status?.engine_online || !!active}
            title={engineControlsReason}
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
          onClick={() => !busy && setConfirmLive(null)}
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
            {liveWarning && <p role="alert">{liveWarning}</p>}
            <div id="live-description">
              <p>
                The engine will trade with real money on{" "}
                <strong>
                  {confirmLive.venues === "both"
                    ? "your Kalshi production account and your Polymarket wallet"
                    : confirmLive.venues === "polymarket"
                      ? "your Polymarket wallet"
                      : "your Kalshi production account"}
                </strong>
                . Orders placed after you resume use real money and can lose it.
              </p>
              <ul>
                <li>It starts with new entries paused.</li>
                <li>Trading begins only when you press Resume entries.</li>
                <li>Starting does not require a latency baseline; Production Resume still does.</li>
                <li>Saved settings and credentials apply to this start.</li>
              </ul>
            </div>
            <div className="product-actions">
              <button ref={cancelLive} disabled={busy} onClick={() => setConfirmLive(null)}>
                Cancel
              </button>
              <button
                className="danger-button"
                disabled={busy}
                onClick={() => {
                  issue("start", confirmLive);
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
                    <small>{modeLabel(c.mode)}</small>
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
