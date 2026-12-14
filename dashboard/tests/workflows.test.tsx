// @vitest-environment jsdom
import React from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { App } from "../src/main";
import { Operations } from "../src/Operations";
import { clearSessionKey, setSessionKey } from "../src/session";

class Socket {
  static latest: Socket;
  onopen?: () => void;
  onmessage?: (event: { data: string }) => void;
  onclose?: () => void;
  constructor() { Socket.latest = this; }
  close() {}
}
const page = { items: [], total: 0, limit: 25, offset: 0 };
const snapshot = (sequence = 1) => ({
  sequence, observed_at: Date.now() / 1000, ledger_available: true,
  engine_online: false, mode: "shadow", trading_mode: "offline", ready: false,
  positions: [], positions_total: 0, orders: page, trades: page, feeds: {},
});
let settings: any;
let requests: any[];
let latencyGate: { ready: boolean; reasons: string[] };
let history: (url: string, init?: RequestInit) => Promise<Response>;
const json = (value: unknown) => Promise.resolve(new Response(JSON.stringify(value)));
const flush = () => act(async () => {});
const tick = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms); });
beforeEach(() => {
  vi.useFakeTimers();
  vi.stubGlobal("WebSocket", Socket);
  settings = {
    revision: "revision-a", applied_revision: null, engine_online: false, reasons: [],
    values: { MIN_EDGE_THRESHOLD: .05, SPORTS_TO_MONITOR: [] },
    fields: { MIN_EDGE_THRESHOLD: { label: "Minimum edge", min: 0, max: 1, percent: true } },
    choices: {}, sports: [], overrides: [], invalid_overrides: [], environment_errors: [],
    environment_values: {}, required_connections: [], credentials: {}, connections: {},
  };
  requests = [];
  latencyGate = { ready: true, reasons: [] };
  history = () => json(page);
  vi.stubGlobal("fetch", vi.fn((url: string, init?: RequestInit) => {
    if (url === "/api/settings" && init?.method === "PUT") {
      const body = JSON.parse(String(init.body));
      settings = { ...settings, revision: "saved", values: { ...settings.values, ...body.values } };
      return json({ saved: true });
    }
    if (url === "/api/settings") return json(settings);
    if (url === "/api/snapshot") return json(snapshot());
    if (url === "/api/operations") return json({
      supervisor_online: true, engine_online: false, commands: [], reasons: [], mode: "shadow",
      latency_gate: latencyGate,
    });
    if (url.startsWith("/api/activity")) return json({ items: [], total: 0 });
    if (url.startsWith("/api/orders?") || url.startsWith("/api/trades?")) return history(url, init);
    if (url === "/api/commands") {
      requests.push(JSON.parse(String(init?.body)));
      return json({ id: "command", state: "requested" });
    }
    throw Error("Unexpected URL " + url);
  }));
});
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); localStorage.clear(); });

it('shows the remaining urgent exit, duration and blocking reason', async () => {
  render(<App />);
  await flush();
  act(() => Socket.latest.onopen?.());
  const position = {
    id: 'KXTEST:yes', ticker: 'KXTEST', side: 'yes', venue: 'kalshi',
    market: 'Test match', sport: 'tennis', mode: 'shadow', quantity: '3', cost: '1.50',
    entry_price: '50', entry_time: null, entry_fees: '0', target: 60, bid: null,
    unrealized_pnl: null, quote_status: 'Unavailable', pending_exit: false,
    exit_state: 'Urgent exit required',
    urgent_exit_status: {reason: 'stop_loss', remaining: 3, duration_seconds: 21,
      blocked_seconds: 10, blocked_reason: 'No executable bids'},
  };
  act(() => Socket.latest.onmessage?.({data: JSON.stringify({
    ...snapshot(2), engine_online: true, engine_observed_at: Date.now() / 1000,
    positions: [position], positions_total: 1,
  })}));
  expect(screen.getByText(/Exit required: 3 remaining/).textContent).toContain('21s outstanding');
  expect(screen.getByText(/Exit required: 3 remaining/).textContent).toContain('Blocked 10s: No executable bids');
});

it("updates the position target with incoming verified evidence and labels expired evidence", async () => {
  render(<App />);
  await flush();
  act(() => Socket.latest.onopen?.());
  const position = {
    id: 'KXTEST:yes', ticker: 'KXTEST', side: 'yes', venue: 'kalshi',
    market: 'Test match', sport: 'tennis', mode: 'shadow', quantity: '3',
    entry_price: '50', target: 58,
  };
  const sendPosition = (sequence: number, target: number, target_verified_until?: number) =>
    act(() => Socket.latest.onmessage?.({data: JSON.stringify({
      ...snapshot(sequence), engine_online: true, engine_observed_at: Date.now() / 1000,
      positions: [{...position, target, target_verified_until}], positions_total: 1,
    })}));
  sendPosition(2, 58);
  expect(screen.getByText("58¢")).toBeTruthy();
  expect(screen.getByText("Saved target")).toBeTruthy();
  sendPosition(3, 62.25, Date.now() / 1000 + 1);
  expect(screen.getByText("62.25¢")).toBeTruthy();
  expect(screen.getByText("Verified", {exact: true})).toBeTruthy();
  await tick(1100);
  expect(screen.getByText("62.25¢")).toBeTruthy();
  expect(screen.getByText("Last verified")).toBeTruthy();
});

describe("ending a session", () => {
  it.each(["http", "network"])("keeps authentication after a %s failure and permits retry", async (failure) => {
    setSessionKey("logout-test-key");
    const original = globalThis.fetch;
    let succeed = false;
    vi.stubGlobal("fetch", (url: string, init?: RequestInit) => {
      if (url === "/api/session" && init?.method === "DELETE") {
        if (succeed) return json({ authenticated: false });
        return failure === "http"
          ? Promise.resolve(new Response("Unavailable", { status: 500 }))
          : Promise.reject(new Error("offline"));
      }
      return original(url, init);
    });
    try {
      render(<App />);
      await flush();
      fireEvent.click(screen.getByRole("button", { name: "End session" }));
      await flush();
      expect(screen.getByRole("alert").textContent).toContain("Logout was not confirmed");
      expect(screen.queryByRole("button", { name: "Sign in" })).toBeNull();
      expect(localStorage.getItem("latencyscalp.sessionKey")).toBe("logout-test-key");
      succeed = true;
      fireEvent.click(screen.getByRole("button", { name: "End session" }));
      await flush();
      expect(screen.getByRole("button", { name: "Sign in" })).toBeTruthy();
      expect(localStorage.getItem("latencyscalp.sessionKey")).toBeNull();
    } finally {
      clearSessionKey();
    }
  });
});

describe("live confirmation", () => {
  it("allows production startup without a baseline", async () => {
    latencyGate = { ready: false, reasons: ['No measured baseline saved'] };
    render(<Operations />);
    await flush();
    expect((screen.getByRole('button', { name: 'Start Engine' }) as HTMLButtonElement).disabled).toBe(false);
    fireEvent.change(screen.getByLabelText('Mode for next start'), { target: { value: 'live' } });
    expect((screen.getByRole('button', { name: 'Start Engine' }) as HTMLButtonElement).disabled).toBe(false);
    expect(requests).toHaveLength(0);
  });
  it("names the Kalshi account in the production confirmation without baseline evidence", async () => {
    latencyGate = {ready: false, reasons: ['No measured baseline saved']};
    render(<Operations />);
    await flush();
    fireEvent.change(screen.getByLabelText('Mode for next start'), {target: {value: 'live'}});
    expect((screen.getByRole('button', {name: 'Start Engine'}) as HTMLButtonElement).disabled).toBe(false);
    fireEvent.click(screen.getByRole('button', {name: 'Start Engine'}));
    await flush();
    expect(screen.getByRole('alertdialog').textContent).toContain('your Kalshi production account');
    expect(screen.getByRole('alertdialog').textContent).toContain('Entries start automatically');
    expect(screen.getByText(/Pause entries and Safe shutdown require a running engine/)).toBeTruthy();
    expect(requests).toHaveLength(0);
  });
  it("does not disable pause or exits when Production is selected for the next start", async () => {
    latencyGate = {ready: false, reasons: ['No measured baseline saved']};
    const original = globalThis.fetch;
    vi.stubGlobal('fetch', (url: string, init?: RequestInit) => url === '/api/operations'
      ? json({supervisor_online: true, engine_online: true, commands: [], reasons: [], mode: 'shadow',
          instance: 'paper-engine', trading_mode: 'active', latency_gate: latencyGate})
      : original(url, init));
    render(<Operations />);
    await flush();
    fireEvent.change(screen.getByLabelText('Mode for next start'), {target: {value: 'live'}});
    for (const name of ['Pause entries', 'Safe shutdown', 'Emergency exit & shutdown']) {
      expect((screen.getByRole('button', {name, exact: true}) as HTMLButtonElement).disabled).toBe(false);
    }
    expect(screen.queryByRole('button', {name: 'Resume entries'})).toBeNull();
    expect(screen.getByText(/does not switch the running engine/)).toBeTruthy();
    expect(requests).toHaveLength(0);
  });
  async function open() {
    render(<Operations />);
    await flush();
    fireEvent.change(screen.getByLabelText("Mode for next start"), { target: { value: "live" } });
    fireEvent.click(screen.getByRole("button", { name: "Start Engine" }));
    await flush();
  }
  it("requires confirmation again after a settings change", async () => {
    await open();
    expect(screen.getByRole("alertdialog").textContent).toContain("your Kalshi production account");
    settings = { ...settings, revision: "revision-b", values: { ...settings.values, MIN_EDGE_THRESHOLD: .06 } };
    await tick(3000); // background settings refresh must not rewrite the open confirmation
    expect(screen.queryByRole("alert")).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Start production" }));
    await flush();
    expect(requests).toHaveLength(0);
    expect(screen.getByRole("alert").textContent).toContain("confirm again");
    fireEvent.click(screen.getByRole("button", { name: "Start production" }));
    await flush();
    expect(requests).toHaveLength(1);
    expect(requests[0]).toMatchObject({ mode: "live", revision: "revision-b", confirmation: "START LIVE" });
  });
  it("does not submit when the operator cancels", async () => {
    await open();
    fireEvent.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("alertdialog")).toBeNull();
    expect(requests).toHaveLength(0);
  });
});

describe("history polling", () => {
  it("lets slow requests complete across live snapshots and aborts when leaving the page", async () => {
    const calls: { signal: AbortSignal; resolve: (response: Response) => void }[] = [];
    history = (_url, init) => new Promise(resolve => calls.push({ signal: init!.signal!, resolve }));
    render(<App />);
    await flush();
    act(() => Socket.latest.onopen?.());
    fireEvent.click(screen.getByRole("button", { name: "Trades", exact: true }));
    fireEvent.click(screen.getByRole("button", { name: "Orders", exact: true }));
    await tick(200);
    for (let sequence = 2; sequence < 6; sequence++) {
      await tick(2000);
      act(() => Socket.latest.onmessage?.({ data: JSON.stringify(snapshot(sequence)) }));
    }
    expect(calls).toHaveLength(1);
    expect(calls[0].signal.aborted).toBe(false);
    await act(async () => calls[0].resolve(new Response(JSON.stringify({ ...page, total: 73 }))));
    expect(document.body.textContent).toContain("73");
    await tick(2000);
    expect(calls).toHaveLength(2);
    fireEvent.click(screen.getByRole("button", { name: "History", exact: true }));
    expect(calls[1].signal.aborted).toBe(true);
    await tick(200);
    expect(calls).toHaveLength(3);
    // A late response from the canceled Orders request cannot overwrite Trade history.
    await act(async () => calls[1].resolve(new Response(JSON.stringify({ ...page, total: 999 }))));
    expect(document.body.textContent).not.toContain("999");
  });
});

it("shows the Pinnodds entry drop in trade history and record details", async () => {
  history = () => json({ ...page, total: 2, items: [
    { id: "fill-1", ticker: "RECORDED", sport: "basketball", mode: "shadow", quantity: "1", pinnodds_drop_pct: 6.176 },
    { id: "fill-2", ticker: "OLDER", sport: "basketball", mode: "shadow", quantity: "1", pinnodds_drop_pct: null },
  ] });
  render(<App />);
  await flush();
  fireEvent.click(screen.getByRole("button", { name: "Trades", exact: true }));
  fireEvent.click(screen.getByRole("button", { name: "History", exact: true }));
  await tick(200);
  expect(screen.getByRole("columnheader", { name: "Pinnodds drop" })).toBeTruthy();
  expect(screen.getByText("6.18%")).toBeTruthy();
  fireEvent.click(screen.getByRole("button", { name: "Details for record fill-2" }));
  const details = screen.getByRole("dialog", { name: "Record details" });
  expect(details.textContent).toContain("Pinnodds dropUnavailable");
});

it.each([true, false])("removes trades from History with optional PDF download (%s)", async (download) => {
  const trade = { id: "fill-1", ticker: "TEST-BASKETBALL", sport: "basketball", side: "yes", mode: "shadow", time: null, quantity: "1" };
  const currentPage = { ...page, ledger: "shadow", items: [trade], total: 1 };
  history = () => json(currentPage);
  const createObjectURL = vi.fn(() => "blob:test-pdf");
  vi.stubGlobal("URL", class extends URL {
    static createObjectURL = createObjectURL;
    static revokeObjectURL = vi.fn();
  });
  const downloads: string[] = [];
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (this: HTMLAnchorElement) {
    downloads.push(this.download);
  });
  const original = globalThis.fetch;
  const remove = vi.fn((_url: string, init?: RequestInit) => {
    requests.push(JSON.parse(String(init?.body)));
    history = () => json({ ...page, ledger: "shadow" });
    return download ? Promise.resolve(new Response("%PDF-test", { headers: {
      "Content-Type": "application/pdf", "X-Deleted-Count": "1",
    } })) : json({ deleted: 1 });
  });
  vi.stubGlobal("fetch", (url: string, init?: RequestInit) => url === "/api/records/trades/delete"
    ? remove(url, init) : original(url, init));
  render(<App />);
  await flush();
  fireEvent.click(screen.getByRole("button", { name: "Trades", exact: true }));
  fireEvent.click(screen.getByRole("button", { name: "History", exact: true }));
  await tick(200);
  if (download) {
    fireEvent.click(screen.getByRole("checkbox", { name: "Select all records on this page" }));
    fireEvent.click(screen.getByRole("button", { name: "Remove selected (1)" }));
  } else {
    fireEvent.click(screen.getByRole("button", { name: "Remove all" }));
  }
  expect(screen.getByRole("dialog", { name: "Permanently remove trades?" })).toBeTruthy();
  expect(remove).not.toHaveBeenCalled();
  fireEvent.click(screen.getByRole("button", { name: download ? "Download PDF and delete" : "Delete without PDF" }));
  await flush();
  await tick(200);
  expect(requests).toEqual([{ ledger: "shadow", search: "", mode: "all", pdf: download, ...(download ? { ids: [trade.id] } : { all: true }) }]);
  expect(createObjectURL).toHaveBeenCalledTimes(download ? 1 : 0);
  expect(downloads).toEqual(download ? ["latencyscalp-removed-trades.pdf"] : []);
  expect(screen.queryByRole("dialog", { name: "Permanently remove trades?" })).toBeNull();
  expect(screen.queryByText("TEST-BASKETBALL")).toBeNull();
  expect(screen.getByText("No matching records")).toBeTruthy();
});

describe("unsaved settings navigation", () => {
  async function edit() {
    render(<App />);
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Setup", exact: true }));
    await flush();
    fireEvent.change(screen.getByLabelText(/Minimum edge/), { target: { value: "9" } });
  }
  it("keeps the draft on cancel and discards it only after confirmation", async () => {
    await edit();
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: "Home", exact: true }));
    expect(confirm).toHaveBeenCalledOnce();
    expect((screen.getByLabelText(/Minimum edge/) as HTMLInputElement).value).toBe("9");
    confirm.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Home", exact: true }));
    expect(screen.queryByLabelText(/Minimum edge/)).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Setup", exact: true }));
    await flush();
    expect((screen.getByLabelText(/Minimum edge/) as HTMLInputElement).value).toBe("5");
  });
  it("allows navigation without prompting after a successful save", async () => {
    await edit();
    const confirm = vi.spyOn(window, "confirm");
    fireEvent.click(screen.getByRole("button", { name: "Save for next restart" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Home", exact: true }));
    expect(confirm).not.toHaveBeenCalled();
    expect(screen.queryByLabelText(/Minimum edge/)).toBeNull();
    expect(settings.values.MIN_EDGE_THRESHOLD).toBe(.09);
  });
  it("saves the observer toggle for the next engine restart", async () => {
    settings.values.PINNODDS_WS_OBSERVER_ENABLED = "false";
    settings.choices.PINNODDS_WS_OBSERVER_ENABLED = {
      label: "Enable Pinnodds WebSocket observer", options: ["true", "false"],
    };
    render(<App />);
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Setup", exact: true }));
    await flush();
    const toggle = screen.getByRole("checkbox", { name: "Enable Pinnodds WebSocket observer" }) as HTMLInputElement;
    expect(toggle.checked).toBe(false);
    fireEvent.click(toggle);
    fireEvent.click(screen.getByRole("button", { name: "Save for next restart" }));
    await flush();
    expect(settings.values.PINNODDS_WS_OBSERVER_ENABLED).toBe("true");
    expect(screen.getByText(/Saved configuration is pending engine restart/)).toBeTruthy();
  });
  it("displays the bankroll limit as a percentage and saves its fraction", async () => {
    settings.values.MAX_ENTRY_BANKROLL_FRACTION = 1;
    settings.fields.MAX_ENTRY_BANKROLL_FRACTION = {
      label: "Max bankroll per entry (%)", min: .0001, max: 1, percent: true,
    };
    await edit();
    const limit = screen.getByLabelText(/Max bankroll per entry/) as HTMLInputElement;
    expect(limit.value).toBe("100");
    fireEvent.change(limit, { target: { value: "2.5" } });
    expect(screen.getByText(/100% → 2.5%/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Save for next restart" }));
    await flush();
    expect(settings.values.MAX_ENTRY_BANKROLL_FRACTION).toBe(.025);
  });
  it("switches from default quarter-Kelly to a fixed cash percentage", async () => {
    settings.values.ENTRY_SIZING_MODE = "quarter_kelly";
    settings.values.FIXED_ENTRY_CASH_FRACTION = .01;
    settings.choices.ENTRY_SIZING_MODE = { label: "Entry sizing", options: ["quarter_kelly", "fixed_cash_percent"] };
    settings.fields.FIXED_ENTRY_CASH_FRACTION = { label: "Cash per entry (%)", min: .0001, max: 1, percent: true };
    await edit();
    const sizing = screen.getByLabelText(/^Entry sizing/) as HTMLSelectElement;
    expect(sizing.value).toBe("quarter_kelly");
    expect(screen.queryByLabelText(/^Cash per entry/)).toBeNull();
    fireEvent.change(sizing, { target: { value: "fixed_cash_percent" } });
    fireEvent.change(screen.getByLabelText(/^Cash per entry/), { target: { value: "3" } });
    expect(screen.getByText(/Quarter-Kelly → Fixed cash percentage/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Save for next restart" }));
    await flush();
    expect(settings.values.ENTRY_SIZING_MODE).toBe("fixed_cash_percent");
    expect(settings.values.FIXED_ENTRY_CASH_FRACTION).toBe(.03);
  });
  it("offers full, half and quarter Kelly and saves half-Kelly", async () => {
    settings.values.ENTRY_SIZING_MODE = "quarter_kelly";
    settings.choices.ENTRY_SIZING_MODE = { label: "Entry sizing", options: ["quarter_kelly", "half_kelly", "full_kelly", "fixed_cash_percent"] };
    await edit();
    const sizing = screen.getByLabelText(/^Entry sizing/) as HTMLSelectElement;
    expect([...sizing.options].map(o => o.text)).toEqual(["Quarter-Kelly", "Half-Kelly", "Full Kelly", "Fixed cash percentage"]);
    // Kelly modes keep the per-entry bankroll cap and hide the fixed cash share.
    fireEvent.change(sizing, { target: { value: "half_kelly" } });
    expect(screen.queryByLabelText(/^Cash per entry/)).toBeNull();
    expect(screen.getByText(/Quarter-Kelly → Half-Kelly/)).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Save for next restart" }));
    await flush();
    expect(settings.values.ENTRY_SIZING_MODE).toBe("half_kelly");
  });
});

describe("four-section navigation", () => {
  it("shows four sections, with the engine controls and positions on Home", async () => {
    render(<App />);
    await flush();
    for (const name of ["Home", "Trades", "Analytics", "Setup"]) expect(screen.getByRole("button", { name, exact: true })).toBeTruthy();
    for (const name of ["Overview", "Operations", "Active positions", "Opportunities"]) expect(screen.queryByRole("button", { name, exact: true })).toBeNull();
    expect(screen.getByRole("button", { name: "Start Engine" })).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Active positions" })).toBeTruthy();
    // Command history moved to Setup → Activity log.
    expect(screen.queryByRole("heading", { name: "Command history" })).toBeNull();
  });
  it("groups positions, live edge, orders, history and signals under Trades", async () => {
    render(<App />);
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Trades", exact: true }));
    const views = screen.getByRole("group", { name: "Trades views" });
    expect([...views.querySelectorAll("button")].map(b => b.textContent?.replace(/\d+|—/g, ""))).toEqual(["Positions", "Live edge", "Orders", "History", "Signals"]);
    expect(screen.getByRole("button", { name: "Positions", exact: true }).getAttribute("aria-pressed")).toBe("true");
  });
  it("keeps Setup to configuration, shows the activity log, and Deployment only after opting in", async () => {
    render(<App />);
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Setup", exact: true }));
    await flush();
    expect(screen.getByLabelText(/Minimum edge/)).toBeTruthy();
    expect(screen.queryByRole("heading", { name: "Engine controls" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Deployment", exact: true })).toBeNull();
    fireEvent.click(screen.getByLabelText("I use a VPS"));
    expect(screen.getByRole("button", { name: "Deployment", exact: true })).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: "Activity log", exact: true }));
    await flush();
    expect(screen.getByRole("heading", { name: "Command history" })).toBeTruthy();
    expect(screen.getByRole("heading", { name: "Audit history" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Start Engine" })).toBeNull();
  });
});

describe("latency baseline capture", () => {
  function withBaseline(operations: Record<string, unknown>, answer: unknown) {
    const original = vi.mocked(fetch).getMockImplementation()!;
    const captures: any[] = [];
    vi.stubGlobal("fetch", vi.fn((url: string, init?: RequestInit) => {
      if (url === "/api/latency-baseline") {
        captures.push(JSON.parse(String(init?.body)));
        return json(answer);
      }
      if (url === "/api/operations") return json({
        supervisor_online: true, commands: [], reasons: [], latency_gate: latencyGate, ...operations,
      });
      return original(url, init);
    }));
    return captures;
  }
  const button = (name: string) => screen.getByRole("button", { name }) as HTMLButtonElement;

  it("captures from the running live engine and reports the saved baseline", async () => {
    latencyGate = { ready: false, reasons: ["No measured baseline"] };
    const captures = withBaseline({ engine_online: true, mode: "live", trading_mode: "paused" }, { ready: true, reasons: [] });
    render(<Operations section="controls" />);
    await flush();
    expect(screen.getByText("No measured baseline")).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Resume entries" })).toBeNull();
    expect(button("Capture from last recorded run").disabled).toBe(true);
    fireEvent.click(button("Capture measured baseline"));
    await flush();
    expect(captures).toEqual([{ source: "engine" }]);
    expect(screen.getByText(/Measured latency baseline saved/)).toBeTruthy();
  });

  it("captures from the last recorded run while the engine is stopped, and shows why it failed", async () => {
    latencyGate = { ready: false, reasons: ["No measured baseline"] };
    const captures = withBaseline({ engine_online: false, mode: "live" },
      { ready: false, reasons: ["Only 3 closed positions; 20 are required"] });
    render(<Operations section="controls" />);
    await flush();
    expect(button("Capture measured baseline").disabled).toBe(true);
    fireEvent.click(button("Capture from last recorded run"));
    await flush();
    expect(captures).toEqual([{ source: "recorded" }]);
    expect(screen.getByText(/Baseline not saved: Only 3 closed positions; 20 are required/)).toBeTruthy();
  });

  it("cannot capture from a paper-trading engine", async () => {
    withBaseline({ engine_online: true, mode: "shadow", trading_mode: "paused" }, { ready: true, reasons: [] });
    render(<Operations section="controls" />);
    await flush();
    expect(button("Capture measured baseline").disabled).toBe(true);
    expect(button("Capture from last recorded run").disabled).toBe(true);
  });

  it("shows the ready baseline's run", async () => {
    latencyGate = { ready: true, reasons: [], baseline_run_id: "run-42", captured_at: 1790000000 } as any;
    withBaseline({ engine_online: false, mode: "live" }, {});
    render(<Operations section="controls" />);
    await flush();
    expect(screen.getByRole("heading", { name: "Live latency baseline: Ready" })).toBeTruthy();
    expect(screen.getByText(/Baseline from run run-42, captured/)).toBeTruthy();
  });
});
