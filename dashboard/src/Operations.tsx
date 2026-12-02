import { useEffect, useRef, useState } from "react";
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
  alert_delivery?: {configured: boolean; channels?: string[]; pending: number; error: string | null};
  engine_online: boolean;
  mode: string;
  instance?: string | null;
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
  instance?: string;
  confirmation?: string;
};
type LiveConfirmation = { revision: string };
const human = (value: string) => value.replaceAll("_", " ");
const stamp = (value: string) => new Date(value).toLocaleString();
// The supervisor is still acting on these, so they cannot be removed.
const inProgress = (c: Command) => c.state === "requested" || c.state === "running";
const CHANNEL_NAMES: Record<string, string> = { webhook: "Webhook", telegram: "Telegram", ntfy: "ntfy" };
/** The alert channels the supervisor delivers to, e.g. "Telegram, ntfy". */
export function alertChannels(delivery?: { configured: boolean; channels?: string[] }) {
  if (!delivery) return "unknown";
  const names = (delivery.channels ?? (delivery.configured ? ["webhook"] : [])).map((c) => CHANNEL_NAMES[c] ?? c);
  return names.length ? names.join(", ") : "No channel set up (Setup → Connections)";
}
type HistoryKind = "commands" | "audit";

function toggle<T>(set: Set<T>, value: T) {
  const next = new Set(set);
  if (next.has(value)) next.delete(value);
  else next.add(value);
  return next;
}

// "controls" is the engine card on Home; "history" is Setup's activity log.
export function Operations({ section = "all" }: { section?: "all" | "controls" | "history" }) {
  const showControls = section !== "history", showHistory = section !== "controls";
  const [restart, setRestart] = useState<RestartEvidence>();
  const [status, setStatus] = useState<Status | null>(null),
    [audit, setAudit] = useState<Audit[]>([]);
  const [offset, setOffset] = useState(0),
    [total, setTotal] = useState(0),
    [mode, setMode] = useState("shadow");
  const [confirmLive, setConfirmLive] = useState<LiveConfirmation | null>(null),
    [liveWarning, setLiveWarning] = useState(""),
    [message, setMessage] = useState("");
  const cancelLive = useRef<HTMLButtonElement>(null);
  const [busy, setBusy] = useState(false),
    [retry, setRetry] = useState<Request | null>(null);
  const [selectedCommands, setSelectedCommands] = useState<Set<string>>(new Set()),
    [selectedAudit, setSelectedAudit] = useState<Set<number>>(new Set()),
    [historyBusy, setHistoryBusy] = useState(false),
    [historyMessage, setHistoryMessage] = useState<Record<HistoryKind, string>>({ commands: "", audit: "" });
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
  async function removeHistory(kind: HistoryKind, ids: (string | number)[] | null) {
    const what = kind === "commands" ? "command" : "audit";
    const count = ids ? ids.length : kind === "commands" ? removableCommands.length : total;
    const question = ids
      ? `Remove ${count} selected ${what} record${count === 1 ? "" : "s"}? This cannot be undone.`
      : `Remove all ${count} ${what} record${count === 1 ? "" : "s"}? This cannot be undone.` +
        (kind === "commands" ? " Queued or running commands are kept." : "");
    if (!count || !window.confirm(question)) return;
    setHistoryBusy(true);
    setHistoryMessage((m) => ({ ...m, [kind]: "" }));
    try {
      const response = await apiFetch(`/api/history/${kind}/remove`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(ids ? { ids } : { all: true }),
      });
      if (response.status === 428) throw Error("Not removed: the password was not confirmed.");
      if (!response.ok) throw Error((await response.text()) || "Not removed.");
      const result = await response.json();
      setHistoryMessage((m) => ({
        ...m,
        [kind]:
          `Removed ${result.removed} record${result.removed === 1 ? "" : "s"}.` +
          (result.kept ? ` ${result.kept} queued or running command${result.kept === 1 ? " was" : "s were"} kept.` : ""),
      }));
      if (kind === "commands") setSelectedCommands(new Set());
      else setSelectedAudit(new Set());
      if (kind === "audit") setOffset(0);
      await load();
    } catch (e) {
      setHistoryMessage((m) => ({ ...m, [kind]: (e as Error).message }));
    } finally {
      setHistoryBusy(false);
    }
  }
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
      if (response.status === 409 && request.action === "emergency_exit") {
        setRetry(null);
        setMessage(await response.text());
        return;
      }
      if (!response.ok) throw Error(await response.text());
      const command = await response.json();
      setMessage(
        command.state === "sent_to_engine"
          ? command.message
          : `Command ${command.id}: ${human(command.state)}. Follow its status in ${showHistory ? "Command history below" : "Setup → Activity log"}.`,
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
  // The supervisor measures and saves the baseline itself; nothing from the
  // browser is accepted as evidence, and no order is placed.
  async function captureBaseline(source: "engine" | "recorded") {
    setBusy(true);
    setMessage(source === "engine"
      ? "Capturing the running engine's measurements…"
      : "Rebuilding the baseline from the last recorded live run…");
    try {
      const response = await apiFetch("/api/latency-baseline", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ source }),
      });
      if (!response.ok) throw Error((await response.text()) || "The baseline was not captured.");
      const result = await response.json();
      setMessage(result.ready
        ? "Measured latency baseline saved. Full-production Resume is allowed while it stays valid."
        : `Baseline not saved: ${(result.reasons || []).join("; ") || "no reason was given"}.`);
      await load();
    } catch (e) {
      setMessage((e as Error).message);
    } finally {
      setBusy(false);
    }
  }
  async function liveSettings(): Promise<LiveConfirmation> {
    const response = await apiFetch("/api/settings");
    if (!response.ok) throw Error("Cannot read configuration for confirmation");
    const settings = await response.json();
    if (!settings.revision) throw Error("Configuration revision is unavailable");
    return { revision: settings.revision };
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
    const emergencyInstance = action === "emergency_exit" ? status?.instance : undefined;
    if (action === "emergency_exit" && !emergencyInstance) {
      setMessage("The engine identity is unavailable. Refresh status before confirming emergency exit.");
      return;
    }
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
        if (current.revision !== confirmed.revision) {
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
        ...(emergencyInstance ? { instance: emergencyInstance } : {}),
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
    ...(active ? ["A supervised command is still queued or running. Check Setup → Activity log."] : []),
  ];
  const engineControlsReason = busy ? "A request is in progress."
    : retry ? "Resolve the interrupted request first."
    : !status?.engine_online ? "No reachable engine: Pause, Resume and Safe shutdown require a running engine."
    : !status.supervisor_online ? "Supervisor unavailable; supervised controls cannot be delivered. Emergency exit remains available directly."
    : active ? "A command is queued or running; wait for its outcome." : "";
  const commands = status?.commands || [];
  const removableCommands = commands.filter((c) => !inProgress(c));
  const allCommandsSelected =
    removableCommands.length > 0 && removableCommands.every((c) => selectedCommands.has(c.id));
  const allAuditSelected = audit.length > 0 && audit.every((row) => selectedAudit.has(row.id));
  // A tiny-stage live engine collects the baseline, so only full production needs it.
  const gateBlocksResume = status?.mode === "live" && !status.latency_gate?.ready
    && status.deployment_stage !== "tiny_production";
  return (
    <div className="product">
      {showControls && <>
      {/* On Home the checklist would repeat Setup → Settings, where restarts are prepared. */}
      {section === "all" && <RestartChecklist evidence={restart} />}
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
        </div>
        {!!status?.reasons.length && (
          <p>{status.reasons.map(human).join(", ")}</p>
        )}
        {!status?.engine_online && status?.process &&
          ["failed", "stopped"].includes(status.process.state) && (
          <div className="notice warning" role="status">
            <strong>{status.process.state === "failed" ? "Engine failed" : "Engine stopped"}</strong>
            <p>{status.process.shutdown_reason || status.process.startup_errors?.join("; ") || "No shutdown reason was recorded."}</p>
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
        <p>Alerts: {alertChannels(status?.alert_delivery)} · Pending: {status?.alert_delivery?.pending ?? 'unknown'} {status?.alert_delivery?.error}</p>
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
          {mode === "live" && status?.latency_gate && !status.latency_gate.ready &&
            " No valid latency baseline: live starts at the tiny stage (PRODUCTION_ALLOCATION_FRACTION, 1% by default) so it can collect one. Capture it under Live latency gate below, then restart for full production."}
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
            disabled={busy || !status?.engine_online || !status.instance}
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
        <section className="latency-gate" aria-label="Live latency gate">
          <h3>
            Live latency gate:{" "}
            {!status?.latency_gate ? "Unknown" : status.latency_gate.ready ? "Ready" : "Blocked"}
          </h3>
          <p>
            {!status?.latency_gate
              ? "The supervisor has not reported latency readiness."
              : status.latency_gate.ready
                ? `Baseline from run ${status.latency_gate.baseline_run_id ?? "unknown"}` +
                  (status.latency_gate.captured_at
                    ? `, captured ${new Date(status.latency_gate.captured_at * 1000).toLocaleString()}.`
                    : ".")
                : status.latency_gate.reasons.join("; ")}
          </p>
          <div className="product-actions">
            <button
              disabled={busy || !!retry || !status?.engine_online || status?.mode !== "live"}
              title={status?.engine_online && status.mode === "live"
                ? "Measure the running live engine"
                : "Needs a running live engine (a tiny-stage live run counts)"}
              onClick={() => captureBaseline("engine")}
            >
              Capture measured baseline
            </button>
            <button
              disabled={busy || !!retry || !status?.supervisor_online || !!status?.engine_online}
              title={status?.engine_online
                ? "Stop the engine first, or capture from the running engine"
                : "Rebuild the baseline from the newest recorded live run"}
              onClick={() => captureBaseline("recorded")}
            >
              Capture from last recorded run
            </button>
          </div>
          <details className="fine-print">
            <summary>What a baseline needs</summary>
            <small>
              Full-production live Resume needs a baseline measured on this machine: at least 20
              signals and 20 fill samples with reconciled orders, 20 fully closed positions with
              positive net results after both fees, and current clock evidence in
              data/clock-sync.json. Paper trading cannot qualify; collect it from a tiny-stage live
              run. It is tied to the saved settings and expires after 24 hours. Paper trading and
              tiny-stage Resume never need it.
            </small>
          </details>
        </section>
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
                <strong>your Kalshi production account</strong>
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
      </>}
      {showHistory && <>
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
                <th className="select-cell">
                  <input
                    type="checkbox"
                    aria-label="Select all removable commands"
                    checked={allCommandsSelected}
                    disabled={!removableCommands.length || historyBusy}
                    onChange={() =>
                      setSelectedCommands(
                        allCommandsSelected ? new Set() : new Set(removableCommands.map((c) => c.id)),
                      )
                    }
                  />
                </th>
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
              {commands.map((c) => (
                <tr key={c.id}>
                  <td className="select-cell">
                    <input
                      type="checkbox"
                      aria-label={`Select command ${c.id.slice(0, 8)}`}
                      title={inProgress(c) ? "Queued or running commands cannot be removed" : undefined}
                      disabled={inProgress(c) || historyBusy}
                      checked={selectedCommands.has(c.id)}
                      onChange={() => setSelectedCommands((set) => toggle(set, c.id))}
                    />
                  </td>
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
        {!commands.length && <p>No commands recorded.</p>}
        <div className="product-actions">
          <button
            className="danger-button"
            disabled={historyBusy || !selectedCommands.size}
            onClick={() => removeHistory("commands", [...selectedCommands])}
          >
            Remove selected ({selectedCommands.size})
          </button>
          <button
            disabled={historyBusy || !removableCommands.length}
            onClick={() => removeHistory("commands", null)}
          >
            Remove all
          </button>
          <span className="product-help">Queued or running commands are kept.</span>
        </div>
        {historyMessage.commands && <p role="status">{historyMessage.commands}</p>}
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
                <th className="select-cell">
                  <input
                    type="checkbox"
                    aria-label="Select all audit records on this page"
                    checked={allAuditSelected}
                    disabled={!audit.length || historyBusy}
                    onChange={() =>
                      setSelectedAudit(allAuditSelected ? new Set() : new Set(audit.map((row) => row.id)))
                    }
                  />
                </th>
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
                  <td className="select-cell">
                    <input
                      type="checkbox"
                      aria-label={`Select audit record ${row.id}`}
                      disabled={historyBusy}
                      checked={selectedAudit.has(row.id)}
                      onChange={() => setSelectedAudit((set) => toggle(set, row.id))}
                    />
                  </td>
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
            className="danger-button"
            disabled={historyBusy || !selectedAudit.size}
            onClick={() => removeHistory("audit", [...selectedAudit])}
          >
            Remove selected ({selectedAudit.size})
          </button>
          <button disabled={historyBusy || !total} onClick={() => removeHistory("audit", null)}>
            Remove all ({total})
          </button>
          <span className="product-help">The removal itself is recorded.</span>
        </div>
        {historyMessage.audit && <p role="status">{historyMessage.audit}</p>}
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
      </>}
    </div>
  );
}
