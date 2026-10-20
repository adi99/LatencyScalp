// @vitest-environment jsdom
import React from "react";
import { afterEach, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { Opportunities } from "../src/Opportunities";
import { Exposure, gameGroups } from "../src/Exposure";
import type { Position, Snapshot } from "../src/types";
afterEach(() => {cleanup(); vi.unstubAllGlobals();});

it("groups only recorded identities within the same mode and preserves unknown games", () => {
  const row = (id: string, venue: string, mode = "live", game_id: string | null = "game1") => ({id, venue, mode, game_id, game_id_source: "pinnacle", cost: "5", ticker: id, outcome: "home", quote_status: "Fresh"}) as Position;
  const rows = [row("a", "kalshi"), row("b", "polymarket"), row("c", "kalshi", "shadow"), row("d", "kalshi", "live", null), row("e", "polymarket", "live", null)];
  expect(gameGroups(rows).map(([, p]) => p.length)).toEqual([2, 1, 1, 1]);
  render(<Exposure snapshot={{engine_online: true, venue_exposure: [{venue: "kalshi", available_cash: "20", reserved_principal: "2", open_cost: "5", cash_observed_at: 100}]} as Snapshot} rows={rows} fresh={false} renderPositions={p => <div>{p.map(v => v.id).join(",")}</div>} />);
  expect(screen.queryByText("$20.00")).toBeNull();
  expect(screen.getByText(/Shared game game1/)).toBeTruthy();
  fireEvent.click(screen.getByRole("checkbox"));
  expect(screen.getByText("a,b")).toBeTruthy();
  expect(screen.getAllByText(/Game identity unavailable/)).toHaveLength(2);
});

it("renders missing stages and exact linked orders without inventing realized profit", async () => {
  vi.stubGlobal("fetch", vi.fn(async (url: string) => new Response(JSON.stringify(url.includes("?id=") ? {
    id: "signal:s1", kind: "signal", stages: [{label: "Market matched", time: null, note: "Matched before the alert (cached mapping)"}, {label: "Fill received", time: null}],
    source_age_ms: 500, source_age_note: "Includes clock offset", fair_probability: .7, decision_book: {bid: 51, ask: 52},
    execution_values: [], alternatives: [], reasons: ["stale_pinnacle_signal"],
    orders: [{id: "order-1", action: "buy", status: "filled", quantity: "2", filled_quantity: "2", price: "52"}],
    fills: [{id: "fill-1", order_id: "order-1", action: "buy", time: "2026-10-17", quantity: "2", price: "52", fees: ".02", net_pnl: null}],
    outcomes: [], timing: null, realized_pnl: null, exit_link_note: "No explicit exit link.", incomplete: true,
  } : {items: [{id: "signal:s1", kind: "signal", time: "2026-10-17", market: "Game", venue: "kalshi", mode: "live", decision: "Tracked signal"}], has_more: false, note: "Separate recorded evidence"}))));
  render(<Opportunities />);
  await act(async () => {});
  fireEvent.click(screen.getByRole("button", {name: "Inspect evidence"}));
  await act(async () => {});
  expect(screen.getByText("Market matched").parentElement?.textContent).toContain("Matched before the alert (cached mapping)");
  expect(screen.getByText("Fill received").parentElement?.textContent).toContain("Not recorded");
  expect(screen.getByText("No explicit exit link.")).toBeTruthy();
  expect(screen.getByRole("link", {name: "order-1"}).getAttribute("href")).toBe("#evidence-order-1");
  expect(screen.getByText(/Timing evidence is incomplete/)).toBeTruthy();
  fireEvent.change(screen.getByLabelText("Venue"), {target: {value: "polymarket"}});
  await act(async () => {});
  expect(screen.queryByRole("region", {name: "Opportunity evidence"})).toBeNull();
});
