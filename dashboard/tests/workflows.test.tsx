// @vitest-environment jsdom
import React from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { App } from "../src/main";
import { Operations } from "../src/Operations";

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
    values: { TRADING_VENUES: "kalshi", MIN_EDGE_THRESHOLD: .05, SPORTS_TO_MONITOR: [] },
    fields: { MIN_EDGE_THRESHOLD: { label: "Minimum edge", min: 0, max: 1, percent: true } },
    choices: {}, sports: [], overrides: [], invalid_overrides: [], environment_errors: [],
    environment_values: {}, venue_connections: {}, credentials: {}, connections: {},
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
afterEach(() => { cleanup(); vi.useRealTimers(); vi.restoreAllMocks(); vi.unstubAllGlobals(); });

describe("live confirmation", () => {
  it("blocks live starts without evidence while leaving shadow available", async () => {
    latencyGate = { ready: false, reasons: ['No measured baseline saved'] };
    render(<Operations />);
    await flush();
    expect((screen.getByRole('button', { name: 'Start engine paused' }) as HTMLButtonElement).disabled).toBe(false);
    fireEvent.change(screen.getByLabelText('Mode for next start'), { target: { value: 'live' } });
    expect((screen.getByRole('button', { name: 'Start engine paused' }) as HTMLButtonElement).disabled).toBe(true);
    expect(screen.getByText('No measured baseline saved')).toBeTruthy();
    expect(requests).toHaveLength(0);
  });
  async function open() {
    render(<Operations />);
    await flush();
    fireEvent.change(screen.getByLabelText("Mode for next start"), { target: { value: "live" } });
    fireEvent.click(screen.getByRole("button", { name: "Start engine paused" }));
    await flush();
  }
  it("freezes displayed venues and requires confirmation again after a settings change", async () => {
    await open();
    expect(screen.getByRole("alertdialog").textContent).toContain("your Kalshi production account");
    settings = { ...settings, revision: "revision-b", values: { ...settings.values, TRADING_VENUES: "both" } };
    await tick(3000); // background settings refresh must not rewrite the open confirmation
    expect(screen.getByRole("alertdialog").textContent).not.toContain("your Polymarket wallet");
    fireEvent.click(screen.getByRole("button", { name: "Start production" }));
    await flush();
    expect(requests).toHaveLength(0);
    expect(screen.getByRole("alertdialog").textContent).toContain("your Polymarket wallet");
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
    fireEvent.click(screen.getByRole("button", { name: "Trade history", exact: true }));
    expect(calls[1].signal.aborted).toBe(true);
    await tick(200);
    expect(calls).toHaveLength(3);
    // A late response from the canceled Orders request cannot overwrite Trade history.
    await act(async () => calls[1].resolve(new Response(JSON.stringify({ ...page, total: 999 }))));
    expect(document.body.textContent).not.toContain("999");
  });
});

describe("unsaved settings navigation", () => {
  async function edit() {
    render(<App />);
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Settings", exact: true }));
    await flush();
    fireEvent.change(screen.getByLabelText(/Minimum edge/), { target: { value: "9" } });
  }
  it("keeps the draft on cancel and discards it only after confirmation", async () => {
    await edit();
    const confirm = vi.spyOn(window, "confirm").mockReturnValue(false);
    fireEvent.click(screen.getByRole("button", { name: "Overview", exact: true }));
    expect(confirm).toHaveBeenCalledOnce();
    expect((screen.getByLabelText(/Minimum edge/) as HTMLInputElement).value).toBe("9");
    confirm.mockReturnValue(true);
    fireEvent.click(screen.getByRole("button", { name: "Overview", exact: true }));
    expect(screen.queryByLabelText(/Minimum edge/)).toBeNull();
    fireEvent.click(screen.getByRole("button", { name: "Settings", exact: true }));
    await flush();
    expect((screen.getByLabelText(/Minimum edge/) as HTMLInputElement).value).toBe("5");
  });
  it("allows navigation without prompting after a successful save", async () => {
    await edit();
    const confirm = vi.spyOn(window, "confirm");
    fireEvent.click(screen.getByRole("button", { name: "Save for next restart" }));
    await flush();
    fireEvent.click(screen.getByRole("button", { name: "Overview", exact: true }));
    expect(confirm).not.toHaveBeenCalled();
    expect(screen.queryByLabelText(/Minimum edge/)).toBeNull();
    expect(settings.values.MIN_EDGE_THRESHOLD).toBe(.09);
  });
});
