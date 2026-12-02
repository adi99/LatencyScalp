import { useEffect, useRef, useState } from "react";
import { modeLabel } from "./modes";
import { apiFetch } from "./session";
import type { Snapshot } from "./types";
import { Readiness, type Evidence } from "./Readiness";

export type OperatingEvidence = {
  supervisor_online: boolean; engine_online: boolean; ready?: boolean;
  mode?: string; trading_mode?: string; revision?: string; instance?: string | null;
  shutdown_requested?: boolean; emergency_exit_requested?: boolean;
  positions?: number | null; orders?: number | null;
  process?: {state?: string; lock_held?: boolean; exit_code?: number | null};
  commands?: {id: string; action: string; state: string}[];
  latency_gate?: {ready: boolean; reasons: string[]};
};
type Settings = {revision: string; applied_revision?: string | null; engine_online: boolean;
  invalid_overrides?: string[]};
type CommandRequest = {id: string; action: string; mode: string; revision: string; instance?: string};
type EmergencyConfirmation = {request: CommandRequest; positions?: number | null; orders?: number | null};

export function engineLabel(status: OperatingEvidence | null, fresh: boolean): string {
  if (!fresh || !status?.supervisor_online) return "Needs attention";
  const starting = status.commands?.some(c => c.action === "start" && ["requested", "running"].includes(c.state));
  if (status.engine_online) {
    if (status.shutdown_requested || status.emergency_exit_requested || status.trading_mode === "exit_only") return "Draining";
    if (status.trading_mode === "paused") return "Paused";
    if (status.ready && status.trading_mode === "active") return "Trading";
    return starting ? "Starting" : "Needs attention";
  }
  if (starting) return "Starting";
  if (status.process?.state === "stopped" && status.process.exit_code === 0 && !status.process.lock_held) return "Stopped";
  return "Needs attention";
}

const revisionName = (value?: string | null) => value === "" ? "Environment defaults" : value ?? "Unknown";

export function OperationalStatus({snapshot, connected, navigate}: {
  snapshot: Snapshot | null; connected: boolean; navigate: (tab: string) => void;
}) {
  const [status, setStatus] = useState<OperatingEvidence | null>(null);
  const [settings, setSettings] = useState<Settings | null>(null);
  const [received, setReceived] = useState(0), [now, setNow] = useState(Date.now());
  const [lastEngine, setLastEngine] = useState<number | null>(null);
  const [expanded, setExpanded] = useState(false), [confirm, setConfirm] = useState<EmergencyConfirmation | null>(null);
  const [busy, setBusy] = useState(false), [message, setMessage] = useState("");
  const [retry, setRetry] = useState<CommandRequest | null>(null);
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    if (snapshot?.engine_observed_at) setLastEngine(snapshot.engine_observed_at * 1000);
  }, [snapshot?.engine_observed_at]);
  useEffect(() => {
    let disposed = false;
    let timer: ReturnType<typeof setTimeout>;
    async function poll() {
      const results = await Promise.allSettled(["/api/operations", "/api/settings"].map(async url => {
        const response = await apiFetch(url);
        if (!response.ok) throw Error("Status unavailable");
        return response.json();
      }));
      if (disposed) return;
      setStatus(results[0].status === "fulfilled" ? results[0].value : null);
      setSettings(results[1].status === "fulfilled" ? results[1].value : null);
      setReceived(Date.now());
      timer = setTimeout(poll, 3000);
    }
    void poll();
    const clock = setInterval(() => setNow(Date.now()), 1000);
    return () => { disposed = true; clearTimeout(timer); clearInterval(clock); };
  }, []);
  useEffect(() => {
    if (confirm) dialog.current?.showModal();
    else if (dialog.current?.open) dialog.current.close();
  }, [confirm]);
  const fresh = received > 0 && now - received < 10000;
  const engineFresh = connected && !!snapshot?.engine_online && lastEngine !== null && now - lastEngine < 10000;
  const current = fresh && status?.engine_online && engineFresh;
  const state = engineLabel(status ? {...status, ready: status.ready && snapshot?.ready} : null, fresh && (!status?.engine_online || engineFresh));
  const configKnown = fresh && settings && settings.engine_online && settings.applied_revision != null;
  const mismatch = !!configKnown && settings!.revision !== settings!.applied_revision;
  const config = !configKnown ? "Unknown" : mismatch ? "Restart required" : "Saved settings loaded";
  const mode = fresh ? status?.mode : undefined;
  const rows: Evidence[] = [...(snapshot?.readiness || [])];
  const add = (code: string, detail: string, action: string) => rows.unshift({code, state: "blocked", detail, action,
    evidence_at: null, observed_at: received / 1000});
  if (!configKnown) rows.unshift({code: "configuration", state: "unknown", detail: "Saved and loaded revisions could not be compared.",
    action: "Open Settings to inspect saved and loaded revisions; restore engine status if unavailable.", evidence_at: null, observed_at: received / 1000});
  if (!snapshot?.readiness?.length) rows.push({code: "engine", state: "unknown", detail: "No detailed readiness evidence received.",
    action: "Check Home and wait for current engine readiness evidence.", evidence_at: null, observed_at: received / 1000});
  if (mismatch) add("configuration", `Saved settings are not loaded; Resume requires a matching revision. Running revision: ${revisionName(settings?.applied_revision)}. Saved revision: ${revisionName(settings?.revision)}. Setting-by-setting changes are unavailable. The running strategy retains its loaded settings.`,
    "Resolve open exposure, then use a controlled shutdown and restart to load saved settings. Review Settings before restarting.");
  if (settings?.invalid_overrides?.length) add("configuration_invalid", `Invalid settings: ${settings.invalid_overrides.join(", ")}`, "Replace or reset invalid overrides in Settings before starting.");
  if (fresh && status?.latency_gate && !status.latency_gate.ready) add("latency_gate", `Full-production live Resume blocked: ${status.latency_gate.reasons.join("; ")}`,
    "Open Home to review the measured baseline and clock evidence. Paper trading and tiny-stage live runs do not require this gate.");
  if (!engineFresh) add("engine_evidence", "Current engine state is unavailable or stale. A dashboard connection does not confirm engine health.", "Check Home and restore engine status before relying on displayed state. Do not assume the engine stopped.");
  for (const error of snapshot?.provider_errors || []) add(`provider_${error.provider}_${error.code}`, `${error.provider}: ${error.title}. ${error.cause}`, error.action);
  const blockers = rows.filter(row => row.state !== "healthy").length;
  function confirmEmergencyExit() {
    if (!status?.instance || !status.mode) return;
    setConfirm({request: {id: crypto.randomUUID(), action: "emergency_exit", mode: status.mode,
      revision: status.revision || "", instance: status.instance}, positions: status.positions, orders: status.orders});
  }
  async function send(action: string, previous = retry) {
    const request = previous || {id: crypto.randomUUID(), action, mode: status?.mode || "unknown", revision: status?.revision || ""};
    setBusy(true); setRetry(request); setMessage("Sending command…"); setConfirm(null);
    try {
      const response = await apiFetch("/api/commands", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(request)});
      if (response.status === 409 && action === "emergency_exit") {
        setRetry(null);
        setMessage(await response.text());
        return;
      }
      if (!response.ok) throw Error(await response.text());
      const result = await response.json();
      setMessage(result.state === "sent_to_engine" ? result.message : `Command ${result.id}: ${result.state}. Check Setup → Activity log for completion; acknowledgement does not confirm fills.`);
      setRetry(null);
    } catch (error) { setMessage(`${(error as Error).message} Outcome uncertain. Retry the same command ID or inspect Setup → Activity log.`); }
    finally { setBusy(false); }
  }
  return <section className="operational-shell" aria-label="Operational status">
    <div className="operational-bar">
      <div><small>Mode {current ? "" : "(unconfirmed)"}</small><strong className={mode === "live" ? "live-mode" : ""}>{modeLabel(mode)}</strong></div>
      <div><small>Engine</small><strong>{state}</strong></div>
      <div><small>Engine data age</small><strong>{lastEngine === null ? "Never received" : `${Math.max(0, Math.floor((now - lastEngine) / 1000))}s ago${engineFresh ? "" : " · stale"}`}</strong></div>
      <div><small>Ledger</small><strong>{snapshot?.ledger === "shadow" ? "Paper ledger" : snapshot?.ledger === "live" ? "Live ledger" : "Unavailable"}</strong></div>
      <div><small>Configuration</small><strong>{config}</strong></div>
      <div className="operational-actions">
        <button disabled={busy || !!retry || !fresh || !status?.supervisor_online} onClick={() => void send("pause", null)}>Pause entries</button>
        {/* Without the supervisor, the dashboard sends emergency exit to a reachable engine directly. */}
        <button className="danger" disabled={busy || !!retry || !fresh || !status?.engine_online || !status.instance} onClick={confirmEmergencyExit}>Emergency exit…</button>
      </div>
    </div>
    <div className="operational-summary">
      <span>Dashboard: {connected ? "connected" : "delayed / disconnected"} · Engine readiness: {engineFresh ? snapshot?.ready ? "checks passed" : "checks blocked" : "unknown"} · Entries: {state === "Trading" ? "enabled; per-order checks apply" : state === "Paused" || state === "Draining" ? "paused / blocked" : "not confirmed"}</span>
      <button aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>{expanded ? "Hide readiness" : `Review readiness (${blockers})`}</button>
    </div>
    {message && <p role="status">{message} {retry && <button disabled={busy} onClick={() => void send(retry.action)}>Retry same command</button>} <button onClick={() => navigate("Home")}>Open Home</button></p>}
    {expanded && <div className="operational-readiness"><Readiness rows={rows} onNavigate={navigate} /></div>}
    <dialog ref={dialog} className="emergency-dialog" aria-labelledby="emergency-title" onCancel={() => setConfirm(null)}>
      <h2 id="emergency-title">Emergency exit all positions and shut down</h2>
      <p>Mode: {modeLabel(confirm?.request.mode)}. Venue: Kalshi.</p>
      <p>Affected engine holdings: {confirm?.positions ?? "Unknown"}. Open orders: {confirm?.orders ?? "Unknown"}.</p>
      <p>Last recorded open cost (ledger, all modes): {snapshot?.ledger_available && snapshot.exposure != null ? `$${snapshot.exposure}` : "Unavailable"}. Engine evidence: {engineFresh ? "fresh" : "stale or unavailable"}.</p>
      <p>This blocks entries, requests sales at available bids and shuts down after resolution. Partial fills and losses are possible; acceptance does not mean positions are closed.</p>
      <div className="product-actions"><button autoFocus onClick={() => setConfirm(null)}>Cancel</button><button className="danger" disabled={busy || !confirm} onClick={() => confirm && void send("emergency_exit", confirm.request)}>Confirm emergency exit & shutdown</button></div>
    </dialog>
  </section>;
}
