// @vitest-environment jsdom
import React from "react";
import {afterEach, describe, expect, it} from "vitest";
import {cleanup, render, screen, within} from "@testing-library/react";
import {Bankroll, liveCurve, paperCurve} from "../src/Bankroll";
import type {Snapshot} from "../src/types";
afterEach(cleanup);
const points = [
  {mode: 'live', venue: 'kalshi', day: '2026-10-15', as_of: '2026-10-15T12:00:00Z', cash: '90', holdings: '10', equity: '100'},
  {mode: 'live', venue: 'kalshi', day: '2026-10-18', as_of: '2026-10-18T12:00:00Z', cash: '110', holdings: '10', equity: '120'},
  // A retired mode's evidence is never shown.
  {mode: 'demo', venue: 'kalshi', day: '2026-10-18', as_of: '2026-10-18T12:00:00Z', cash: '900', holdings: '0', equity: '900'},
];
it('shows the Kalshi balance with dated coverage and gaps instead of connecting missing days', () => {
  render(<Bankroll scope="live" snapshot={{engine_online: false, bankroll_history: {start: '2026-07-21', end: '2026-10-18', points}} as Snapshot} />);
  const kalshi = screen.getByLabelText('Kalshi live bankroll');
  expect(within(kalshi).getByText('$110.00', {selector: 'strong'})).toBeTruthy();
  expect(within(kalshi).queryByText('$120.00')).toBeNull();
  expect(within(kalshi).getByText(/2 of 90 days recorded/)).toBeTruthy();
  expect(within(kalshi).getByText(/Engine offline/)).toBeTruthy();
  // A 3-day gap: the two days are not joined (two separate subpaths, no shaded area).
  const chart = within(kalshi).getByRole('img');
  expect(chart.querySelector('.viz-line')?.getAttribute('d')?.match(/M/g)).toHaveLength(2);
  expect(chart.querySelector('.viz-area')?.getAttribute('d')).toBe('');
  expect(screen.queryByLabelText('Kalshi demo bankroll')).toBeNull();
  expect(screen.queryByText(/Loading earlier account evidence/)).toBeNull();
});
it('says when older days are still being read', () => {
  render(<Bankroll scope="live" snapshot={{bankroll_history: {start: '2026-07-21', end: '2026-10-18', points, complete: false}} as Snapshot} />);
  expect(screen.getByRole('status').textContent).toMatch(/Loading earlier account evidence/);
});
it('does not present live balances or realized results as paper equity', () => {
  render(<Bankroll scope="shadow" snapshot={{ledger: 'live', bankroll_history: {start: '', end: '', points},
    realized_history: [{day: '2026-10-18', net_realized_pnl: '42', cumulative: '42'}]} as Snapshot} />);
  const paper = screen.getByRole('region', {name: 'Paper equity'});
  expect(paper.textContent).toContain('Paper ledger data is unavailable');
  expect(paper.textContent).not.toContain('$120.00');
  expect(paper.textContent).not.toContain('$42.00');
  expect(screen.queryByRole('img')).toBeNull();
});

const live = [
  { mode: "live", venue: "kalshi", day: "2026-10-15", as_of: "2026-10-15T23:00:00Z", cash: "90", holdings: "10", equity: "100" },
  { mode: "live", venue: "kalshi", day: "2026-10-16", as_of: "2026-10-16T23:00:00Z", cash: "290", holdings: "12", equity: "302",
    trading_cash: "0", external_flow: "200", flow: true },
  { mode: "live", venue: "kalshi", day: "2026-10-17", as_of: "2026-10-17T23:00:00Z", cash: "285", holdings: "20", equity: "305",
    trading_cash: "-5", external_flow: "0", flow: false },
];

describe("equity curve", () => {
  it("marks deposits and withdrawals the fills do not explain", () => {
    const { data, markers, flows } = liveCurve(live);
    expect(data.map(d => d.value)).toEqual([90, 290, 285]);
    expect(markers).toEqual([{ index: 1, tone: "up", label: expect.stringContaining("+$200.00 not explained by recorded fills") }]);
    expect(flows).toHaveLength(1);
    expect(data[1].detail).toContain("Unexplained change +$200.00");
  });

  it("draws the live curve with a transfer marker and lists transfers", () => {
    const { container } = render(<Bankroll scope="live" snapshot={{ engine_online: true,
      bankroll_history: { start: "2026-07-20", end: "2026-10-17", points: live } } as Snapshot} />);
    expect(container.querySelectorAll(".viz-marker-up")).toHaveLength(1);
    expect(screen.getByText("Unexplained cash changes (1)")).toBeTruthy();
    expect(screen.getByText('Change since 2026-10-16: -$5.00')).toBeTruthy();
  });

  it("builds paper equity from the starting balance, realized P&L and today's unrealized P&L", () => {
    const history = [{ day: "2026-10-16", net_realized_pnl: "4", cumulative: "4" }, { day: "2026-10-17", net_realized_pnl: "-1.5", cumulative: "2.5" }];
    const curve = paperCurve(history, 1000, 3, "2026-10-17");
    expect(curve.map(d => d.value)).toEqual([1004, 1002.5, 1005.5]);
    expect(curve.at(-1)?.label).toBe("Now");
    expect(paperCurve(history, null, null, "2026-10-17").map(d => d.value)).toEqual([4, 2.5]);
  });

  it("shows paper equity in paper trading, starting from the engine's balance", () => {
    render(<Bankroll scope="all" snapshot={{ ledger: "shadow", engine_online: true, paper_account: { starting_balance: 1000 }, positions: [],
      realized_history: [{ day: "2026-10-16", net_realized_pnl: "4", cumulative: "4" }, { day: "2026-10-17", net_realized_pnl: "1", cumulative: "5" }] } as unknown as Snapshot} />);
    const paper = screen.getByRole("region", { name: "Paper equity" });
    expect(within(paper).getByText("Starting balance $1,000.00 + realized P&L · USD · Paper trading")).toBeTruthy();
    expect(within(paper).getByText("$1,005.00", { selector: "strong" })).toBeTruthy();
  });
});
