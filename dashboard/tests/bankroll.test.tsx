// @vitest-environment jsdom
import React from "react";
import {afterEach, expect, it} from "vitest";
import {cleanup, render, screen, within} from "@testing-library/react";
import {Bankroll} from "../src/Bankroll";
import type {Snapshot} from "../src/types";
afterEach(cleanup);
const points = [
  {mode: 'live', venue: 'kalshi', day: '2026-10-15', as_of: '2026-10-15T12:00:00Z', cash: '90', holdings: '10', equity: '100'},
  {mode: 'live', venue: 'kalshi', day: '2026-10-18', as_of: '2026-10-18T12:00:00Z', cash: '110', holdings: '10', equity: '120'},
  // A retired mode's evidence is never shown.
  {mode: 'demo', venue: 'kalshi', day: '2026-10-18', as_of: '2026-10-18T12:00:00Z', cash: '900', holdings: '0', equity: '900'},
];
it('shows venue balances with dated coverage and gaps instead of connecting missing days', () => {
  render(<Bankroll scope="live" snapshot={{engine_online: false, bankroll_history: {start: '2026-07-21', end: '2026-10-18', points}} as Snapshot} />);
  const kalshi = screen.getByLabelText('Kalshi live bankroll');
  expect(within(kalshi).getByText('$120.00', {selector: 'strong'})).toBeTruthy();
  expect(within(kalshi).getByText(/2 of 90 days recorded/)).toBeTruthy();
  expect(within(kalshi).getByText(/Engine offline/)).toBeTruthy();
  expect(within(kalshi).getByRole('img').querySelectorAll('line')).toHaveLength(2); // axes only: 3-day gap
  expect(screen.queryByLabelText('Kalshi demo bankroll')).toBeNull();
  expect(within(screen.getByLabelText('Polymarket live bankroll')).getByText('—')).toBeTruthy();
  expect(screen.queryByText(/Loading earlier account evidence/)).toBeNull();
});
it('says when older days are still being read', () => {
  render(<Bankroll scope="live" snapshot={{bankroll_history: {start: '2026-07-21', end: '2026-10-18', points, complete: false}} as Snapshot} />);
  expect(screen.getByRole('status').textContent).toMatch(/Loading earlier account evidence/);
});
it('does not present account balances as a paper trading bankroll', () => {
  render(<Bankroll scope="shadow" snapshot={{bankroll_history: {start: '', end: '', points}} as Snapshot} />);
  expect(screen.getByText(/No venue account bankroll for Paper trading/)).toBeTruthy();
  expect(screen.queryByRole('img')).toBeNull();
});
