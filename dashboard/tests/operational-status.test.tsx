// @vitest-environment jsdom
import React from "react";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { engineLabel, OperationalStatus, type OperatingEvidence } from "../src/OperationalStatus";
import type { Snapshot } from "../src/types";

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
