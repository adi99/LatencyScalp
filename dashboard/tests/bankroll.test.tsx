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
it('shows the Kalshi balance with dated coverage and gaps instead of connecting missing days', () => {
  render(<Bankroll scope="live" snapshot={{engine_online: false, bankroll_history: {start: '2026-07-21', end: '2026-10-18', points}} as Snapshot} />);
  const kalshi = screen.getByLabelText('Kalshi live bankroll');
  expect(within(kalshi).getByText('$120.00', {selector: 'strong'})).toBeTruthy();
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
it('does not present account balances as a paper trading bankroll', () => {
  render(<Bankroll scope="shadow" snapshot={{bankroll_history: {start: '', end: '', points}} as Snapshot} />);
  const paper = screen.getByRole('region', {name: 'Paper equity'});
  expect(paper.textContent).toContain('No realized paper trades yet');
  expect(paper.textContent).not.toContain('$120.00');
  expect(screen.queryByRole('img')).toBeNull();
});
