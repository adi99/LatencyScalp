// @vitest-environment jsdom
import React from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { engineLabel, type OperatingEvidence, OperationalStatus } from "../src/OperationalStatus";
import type { HealthStage, Snapshot } from "../src/types";
import { FeedLatency } from "../src/FeedLatency";
import { formatLatency, HealthRow } from "../src/HealthRow";
import { Readiness } from "../src/Readiness";
import { modeLabel } from "../src/modes";
import { Operations } from "../src/Operations";

describe("Operational status", () => {
  const active: OperatingEvidence = {supervisor_online: true, engine_online: true, ready: true, mode: "live", instance: "engine-1", trading_mode: "active", revision: "old", positions: 2, orders: 1, commands: []};
  it("distinguishes confirmed state from missing, stale and crashed process evidence", () => {
    expect(engineLabel(active, true)).toBe("Trading");
    expect(engineLabel(active, false)).toBe("Needs attention");
    expect(engineLabel({...active, ready: false}, true)).toBe("Needs attention");
    expect(engineLabel({...active, trading_mode: "paused", ready: false}, true)).toBe("Paused");
    expect(engineLabel({...active, shutdown_requested: true}, true)).toBe("Draining");
    expect(engineLabel({...active, engine_online: false, commands: [{id: "1", action: "start", state: "running"}]}, true)).toBe("Starting");
    expect(engineLabel({...active, engine_online: false, process: {state: "stopped", exit_code: 0, lock_held: false}}, true)).toBe("Stopped");
    expect(engineLabel({...active, engine_online: false, process: {state: "failed", exit_code: 1}}, true)).toBe("Needs attention");
  });
  let requests: any[];
  let failCommand: boolean;
  let evidence: OperatingEvidence;
  beforeEach(() => {
    vi.useFakeTimers(); requests = []; failCommand = false; evidence = active;
    HTMLDialogElement.prototype.showModal = function() { this.setAttribute("open", ""); };
    HTMLDialogElement.prototype.close = function() { this.removeAttribute("open"); };
    vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => {
      if (url === "/api/operations") return new Response(JSON.stringify(evidence));
      if (url === "/api/settings") return new Response(JSON.stringify({revision: "new", applied_revision: "old", engine_online: true}));
      if (url === "/api/commands") {
        requests.push(JSON.parse(String(init?.body)));
        if (failCommand) throw Error("Connection lost");
        return new Response(JSON.stringify({id: "command", state: "requested"}));
      }
      throw Error(url);
    }));
  });
  afterEach(() => { cleanup(); vi.useRealTimers(); vi.unstubAllGlobals(); vi.restoreAllMocks(); });
  async function mount() {
    const snapshot = {engine_online: true, engine_observed_at: Date.now() / 1000, mode: "live", ready: true, ledger_available: true, exposure: "42.50", readiness: []} as unknown as Snapshot;
    render(<OperationalStatus snapshot={snapshot} connected={true} navigate={vi.fn()} />);
    await act(async () => {});
  }
  it("shows revision mismatch without falsely claiming saving settings paused trading", async () => {
    await mount();
    expect(screen.getByText("Restart required")).toBeTruthy();
    expect(screen.getByText(/Entries: enabled/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", {name: /Review readiness/}));
    expect(screen.getByText(/Running revision: old. Saved revision: new/)).toBeTruthy();
    expect(screen.getByRole("button", {name: "Open Settings"})).toBeTruthy();
  });
  it("requires exposure confirmation for emergency exit and preserves command ID after uncertainty", async () => {
    await mount();
    fireEvent.click(screen.getByRole("button", {name: "Emergency exit…"}));
    expect(screen.getByRole("dialog").textContent).toContain("Affected engine holdings: 2. Open orders: 1.");
    expect(requests).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", {name: "Cancel"}));
    expect(requests).toHaveLength(0);
    fireEvent.click(screen.getByRole("button", {name: "Emergency exit…"}));
    failCommand = true;
    fireEvent.click(screen.getByRole("button", {name: "Confirm emergency exit & shutdown"}));
    await act(async () => {});
    failCommand = false;
    fireEvent.click(screen.getByRole("button", {name: "Retry same command"}));
    await act(async () => {});
    expect(requests[0].action).toBe("emergency_exit");
    expect(requests[0].instance).toBe("engine-1");
    expect(requests[1]).toEqual(requests[0]);
  });
  it("keeps the emergency target shown at confirmation when the engine changes", async () => {
    evidence = {...active, mode: "shadow", instance: "paper-engine"};
    await mount();
    fireEvent.click(screen.getByRole("button", {name: "Emergency exit…"}));
    evidence = {...active, instance: "replacement-live-engine"};
    await act(async () => { await vi.advanceTimersByTimeAsync(3000); });
    fireEvent.click(screen.getByRole("button", {name: "Confirm emergency exit & shutdown"}));
    await act(async () => {});
    expect(requests[0]).toMatchObject({action: "emergency_exit", mode: "shadow", instance: "paper-engine"});
  });
  it("keeps Pause available without an emergency confirmation and ages engine evidence independently", async () => {
    await mount();
    fireEvent.click(screen.getByRole("button", {name: "Pause entries"}));
    await act(async () => {});
    expect(requests[0].action).toBe("pause");
    await act(async () => { await vi.advanceTimersByTimeAsync(11000); });
    expect(screen.getByText("Needs attention")).toBeTruthy();
    expect(screen.getByText("11s ago · stale")).toBeTruthy();
    expect(screen.getByText(/Engine readiness: unknown/)).toBeTruthy();
  });
  it("offers only emergency exit, sent directly, while the supervisor is down but the engine is reachable", async () => {
    vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => {
      if (url === "/api/operations") return new Response(JSON.stringify({...active, supervisor_online: false}));
      if (url === "/api/settings") return new Response(JSON.stringify({revision: "old", applied_revision: "old", engine_online: true}));
      if (url === "/api/commands") {
        requests.push(JSON.parse(String(init?.body)));
        return new Response(JSON.stringify({id: "command", state: "sent_to_engine", message: "Supervisor unavailable: emergency exit was sent directly to the engine."}));
      }
      throw Error(url);
    }));
    await mount();
    expect((screen.getByRole("button", {name: "Pause entries"}) as HTMLButtonElement).disabled).toBe(true);
    fireEvent.click(screen.getByRole("button", {name: "Emergency exit…"}));
    fireEvent.click(screen.getByRole("button", {name: "Confirm emergency exit & shutdown"}));
    await act(async () => {});
    expect(requests[0].action).toBe("emergency_exit");
    expect(screen.getByText(/sent directly to the engine/)).toBeTruthy();
  });
  it("labels the paper ledger while shadow mode is selected", async () => {
    const snapshot = {engine_online: true, engine_observed_at: Date.now() / 1000, mode: "shadow", ledger: "shadow",
      ready: true, readiness: []} as unknown as Snapshot;
    render(<OperationalStatus snapshot={snapshot} connected={true} navigate={vi.fn()} />);
    await act(async () => {});
    expect(screen.getByText("Paper ledger")).toBeTruthy();
  });
});

describe("Feed latency", () => {
  afterEach(() => {
    cleanup();
    vi.unstubAllGlobals();
  });

  const report = {
    ledger: "shadow", sample_count: 0, window_hours: 24, sample_limit: 500,
    median_websocket_lead_ms: null, websocket_first_count: 0, recent: [],
  };

  it("distinguishes an active observer waiting for a match from a lost connection", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json(report)));
    const view = render(<FeedLatency engineOnline observer={{ state: "connected" }} />);
    expect(await screen.findByText("Waiting for matched drops.")).toBeTruthy();
    view.rerender(<FeedLatency engineOnline observer={{ state: "stopped", reason: "Another consumer took the WebSocket slot." }} />);
    expect(await screen.findByText(/Another consumer took the WebSocket slot/)).toBeTruthy();
    expect(screen.getByText("No matched drops in this window.")).toBeTruthy();
    view.rerender(<FeedLatency engineOnline={false} observer={{ state: "connected" }} />);
    expect(screen.getByText("Observer offline")).toBeTruthy();
    expect(screen.queryByText("Connected", { exact: true })).toBeNull();
  });

  it("shows the signed lead and both arrival quotes from the active ledger", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({
      ...report, sample_count: 4, median_websocket_lead_ms: -12, websocket_first_count: 1,
      recent: [{
        id: 1, event_id: "42", outcome: "away", from_price: 2.2, to_price: 2.1, websocket_lead_ms: 84,
        websocket: { kalshi_quotes: { "ABC:yes": { bid: 50, ask: 52 } } },
        sse: { wall_time: 1780000000, teams: { home: "Home Team", away: "Away Team" }, kalshi_quotes: { "ABC:yes": null } },
      }],
    })));
    render(<FeedLatency engineOnline observer={{ state: "connected" }} />);
    const table = await screen.findByRole("table", { name: "Recent Pinnodds feed comparisons" });
    expect(screen.getByText("SSE first by 12.0 ms")).toBeTruthy();
    expect(screen.getByText("25.0% (1 of 4)")).toBeTruthy();
    expect(within(table).getByText(/Away Team at Home Team/)).toBeTruthy();
    expect(within(table).getByText("WebSocket first by 84.0 ms")).toBeTruthy();
    expect(within(table).getByText("50¢ bid · 52¢ ask")).toBeTruthy();
    expect(within(table).getByText("Unavailable")).toBeTruthy();
  });

  it("shows Betfair timing for filled entries even with no Pinnodds WebSocket pairs", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => Response.json({
      ...report, betfair: {
        sample_count: 6, at_alert_count: 1, later_count: 3, not_usable_count: 1, unknown_count: 1,
        later_kalshi_gone_count: 1, later_kalshi_unknown_count: 1, median_later_delay_ms: 80,
        recent: [{client_order_id: "order", ticker: "ABC", result: "later", delay_ms: 80,
          limit_cents: 45, kalshi_ask_cents: 46, kalshi_price_available: false}],
      },
    })));
    render(<FeedLatency engineOnline observer={{ state: "disabled" }} />);
    const section = await screen.findByRole("region", { name: "Betfair timing on filled entries" });
    expect(within(section).getByText(/5 of 6 entries measured/)).toBeTruthy();
    expect(within(section).getByText("60.0% (3 of 5)")).toBeTruthy();
    expect(within(section).getByText("50.0% (1 of 2)")).toBeTruthy();
    expect(within(section).getByText("46¢ · Price gone")).toBeTruthy();
  });
});

describe("Health row", () => {
  afterEach(cleanup);

  const stage = (over: Partial<HealthStage>): HealthStage => ({
    key: "pinnodds", label: "Pinnodds odds stream", status: "ok", rate: { value: 42, unit: "alerts/min" },
    errors: { value: 0, label: "dropped (1 min)" }, latency: { value_ms: 1800, label: "since last alert" }, note: null, ...over,
  });

  describe("health row", () => {
    it("formats latency across ranges", () => {
      expect([null, 4.25, 180, 1800, 95000].map(formatLatency)).toEqual(["—", "4.3 ms", "180 ms", "1.8 s", "2 min"]);
    });

    it("shows each stage in order with rate, errors and latency, and names the worst one", () => {
      const rows = [stage({}), stage({ key: "matching", label: "Matching and pricing", rate: { value: null, unit: "lookups/min" } }),
        stage({ key: "kalshi", label: "Kalshi order books", status: "warn", errors: { value: 3, label: "sequence gaps (1 min)" }, note: "Book updates were missed or are queuing" }),
        stage({ key: "orders", label: "Orders", status: "idle", note: "Entries are paused or blocked" })];
      render(<HealthRow snapshot={{ engine_online: true, ready: false, trading_mode: "paused", ledger_available: true, health_row: rows } as unknown as Snapshot} fresh />);
      const panel = screen.getByRole("region", { name: "Pipeline health" });
      const items = within(panel).getAllByRole("listitem");
      expect(items.map(i => within(i).getByText(/stream|pricing|books|Orders/, { selector: "strong" }).textContent))
        .toEqual(["Pinnodds odds stream", "Matching and pricing", "Kalshi order books", "Orders"]);
      expect(within(items[0]).getByText("42 alerts/min")).toBeTruthy();
      expect(within(items[1]).getByText("Measuring…")).toBeTruthy();
      expect(within(items[2]).getByText(/Degraded · Book updates were missed/)).toBeTruthy();
      expect(within(panel).getByText("Kalshi order books: degraded")).toBeTruthy();
      expect(within(panel).getByText("paused", { selector: "strong" })).toBeTruthy();
      expect(within(panel).getByText("Not ready for entries")).toBeTruthy();
      expect(within(panel).getByText("Ledger available")).toBeTruthy();
    });

    it("explains an offline or older engine", () => {
      render(<HealthRow snapshot={{ engine_online: false } as Snapshot} fresh />);
      expect(screen.getByText(/appears while the engine runs/)).toBeTruthy();
      cleanup();
      render(<HealthRow snapshot={{ engine_online: true, health_row: null } as unknown as Snapshot} fresh />);
      expect(screen.getByText(/does not report stage health/)).toBeTruthy();
    });

    it("shows raw odds separately from keep-alives and strategy alerts", () => {
      const rows = [stage({
        rate: { value: 0, unit: "strategy alerts/min" },
        latency: { value_ms: null, label: "since last strategy alert" },
        activity: {
          counts: [{ label: "Raw odds items", value: 0 }, { label: "Keep-alive comments", value: 6 }],
          stream_age_ms: 1300,
          odds_age_ms: null,
        },
      })];
      render(<HealthRow snapshot={{ engine_online: true, health_row: rows } as Snapshot} fresh />);
      expect(screen.getByText("0 strategy alerts/min")).toBeTruthy();
      const activity = screen.getByText("Stream activity").closest("details")!;
      expect(within(activity).getByText("Last stream traffic").nextElementSibling?.textContent).toBe("1.3 s");
      expect(within(activity).getByText("Last raw odds item").nextElementSibling?.textContent).toBe("—");
      expect(within(activity).getByText("Raw odds items").nextElementSibling?.textContent).toBe("0");
      expect(within(activity).getByText("Keep-alive comments").nextElementSibling?.textContent).toBe("6");
    });
  });
});

describe("Readiness", () => {
  afterEach(cleanup);

  it('prioritizes blockers and routes recovery actions without hiding unknown evidence', () => {
    const navigate = vi.fn();
    const row = (code: string, state: string) => ({code, state, observed_at: 250, evidence_at: null,
      detail: code + ' evidence', action: 'Review evidence'});
    render(<Readiness onNavigate={navigate} rows={[row('cash_kalshi', 'healthy'), row('books_kalshi', 'unknown'),
      row('configuration', 'blocked'), row('reconciliation', 'blocked')]} />);
    const headings = screen.getAllByRole('heading', {level: 3}).map(h => h.textContent);
    expect(headings.slice(0, 3)).toEqual(['Saved configuration', 'Account reconciliation', 'Order-book freshness']);
    expect(screen.getByText('books kalshi · unknown')).toBeTruthy();
    fireEvent.click(screen.getByRole('button', {name: 'Open Settings'}));
    expect(navigate).toHaveBeenCalledWith('Settings');
    expect(screen.getByText('Passed checks (1)')).toBeTruthy();
  });

  it('shows failed attempts separately from successful health evidence and recovery', () => {
    render(<Readiness rows={[{code: 'upstream_health', state: 'expired', evidence_at: 100,
      last_attempted_at: 200, observed_at: 250, detail: 'Evidence expired', action: 'Restore /health checks'}]} />);
    expect(screen.getByText(/upstream health · expired/)).toBeTruthy();
    expect(screen.getByText(/Last successful check/).textContent).toContain('Last attempt');
    expect(screen.getByText(/Restore \/health checks/)).toBeTruthy();
  });
});

describe("Trading modes", () => {
  afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

  it("names shadow mode paper trading everywhere it is shown", () => {
    expect(modeLabel("shadow")).toBe("Paper trading");
    expect([modeLabel("live"), modeLabel("replay"), modeLabel(null), modeLabel("custom")]).toEqual(["Live", "Replay", "Unknown", "Custom"]);
  });

  it("offers paper trading as the start mode, still sent to the engine as shadow", async () => {
    vi.stubGlobal("fetch", vi.fn(async (url: string) => new Response(JSON.stringify(
      url === "/api/operations" ? {supervisor_online: true, engine_online: false, commands: [], reasons: [], mode: "shadow",
                                   latency_gate: {ready: true, reasons: []}}
      : url.startsWith("/api/activity") ? {items: [], total: 0}
      : {revision: "r", values: {}}))));
    render(<Operations />);
    await act(async () => {});
    const option = screen.getByRole("option", {name: "Paper trading (simulated fills, no real orders)"}) as HTMLOptionElement;
    expect(option.value).toBe("shadow");
  });
});
