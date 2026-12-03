// @vitest-environment jsdom
import React from "react";
import {afterEach, expect, it, vi} from "vitest";
import {cleanup, fireEvent, render, screen, within} from "@testing-library/react";
import {PnlSummary} from "../src/PnlSummary";
import type {Snapshot} from "../src/types";
afterEach(cleanup);
const snapshot = {
  ledger_available: true, engine_online: true, daily_pnl: "123.45", daily_accounting_count: 4, accounting_day: "2026-10-18",
  pnl_scopes: {live: {realized_exit_pnl: "2.30", exit_count: 3, accounted_exits: 2, recent_exits: []}},
  positions: [
    {mode: "live", quote_status: "Fresh", unrealized_pnl: "1.25"},
    {mode: "live", quote_status: "Unavailable", unrealized_pnl: null},
    {mode: "shadow", quote_status: "Fresh", unrealized_pnl: "900"},
  ],
  account_equity: {value: "999", mode: "live", as_of: "2026-10-18T12:00:00Z", reconciliation_status: "completed"},
} as unknown as Snapshot;
it("keeps live profit separate from simulation equity and unscoped daily accounting", () => {
  const change = vi.fn();
  render(<PnlSummary snapshot={snapshot} scope="live" onScope={change} fresh />);
  expect(screen.getByText("$2.30")).toBeTruthy();
  expect(screen.getByText("2 of 3 executed exits have accounting")).toBeTruthy();
  expect(screen.getByText("$1.25")).toBeTruthy();
  expect(screen.getByText("1 of 2 positions have fresh quotes; 1 valued")).toBeTruthy();
  expect(screen.queryByText("$123.45")).toBeNull();
  expect(screen.getByText(/daily accounting has no mode breakdown/)).toBeTruthy();
  fireEvent.change(screen.getByLabelText("Performance mode scope"), {target: {value: "shadow"}});
  expect(change).toHaveBeenCalledWith("shadow");
});
it("labels the all-mode daily total and account timestamp, and removes stale valuations", () => {
  render(<PnlSummary snapshot={snapshot} scope="all" onScope={() => {}} fresh={false} />);
  expect(screen.getByText("$123.45")).toBeTruthy();
  expect(screen.getByText(/not live-only performance/)).toBeTruthy();
  expect(screen.getByText(/LIVE Kalshi account/)).toBeTruthy();
  expect(within(screen.getByLabelText('Available cash')).getByText('$999.00')).toBeTruthy();
  expect(screen.getByText(/2026-10-18 12:00:00 UTC/)).toBeTruthy();
  expect(within(screen.getByLabelText("Estimated unrealized P&L")).getByText("—")).toBeTruthy();
  expect(screen.getByText("0 of 3 positions have fresh quotes; 0 valued")).toBeTruthy();
});
