// @vitest-environment jsdom
import { afterEach, expect, it, vi } from "vitest";
import { cleanup, render, screen, within } from "@testing-library/react";
import { FeedLatency } from "../src/FeedLatency";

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
