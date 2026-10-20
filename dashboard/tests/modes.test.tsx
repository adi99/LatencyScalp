// @vitest-environment jsdom
import React from "react";
import { afterEach, expect, it, vi } from "vitest";
import { act, cleanup, render, screen } from "@testing-library/react";
import { modeLabel } from "../src/modes";
import { Operations } from "../src/Operations";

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
    : {revision: "r", values: {TRADING_VENUES: "kalshi"}}))));
  render(<Operations />);
  await act(async () => {});
  const option = screen.getByRole("option", {name: "Paper trading (simulated fills, no real orders)"}) as HTMLOptionElement;
  expect(option.value).toBe("shadow");
});
