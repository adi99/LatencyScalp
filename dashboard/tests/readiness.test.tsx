// @vitest-environment jsdom
import React from 'react';
import { afterEach, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen } from '@testing-library/react';
import { Readiness } from '../src/Readiness';

afterEach(cleanup);

it('prioritizes blockers and routes recovery actions without hiding unknown evidence', () => {
  const navigate = vi.fn();
  const row = (code: string, state: string) => ({code, state, observed_at: 250, evidence_at: null,
    detail: code + ' evidence', action: 'Review evidence'});
  render(<Readiness onNavigate={navigate} rows={[row('cash_kalshi', 'healthy'), row('books_kalshi', 'unknown'),
    row('configuration', 'blocked'), row('reconciliation', 'blocked')]} />);
  const headings = screen.getAllByRole('heading', {level: 3}).map(h => h.textContent);
  expect(headings.slice(0, 3)).toEqual(['Saved configuration', 'Account reconciliation', 'Order-book freshness']);
  expect(screen.getByText('books kalshi · unknown')).toBeTruthy();
  fireEvent.click(screen.getByRole('button', {name: 'Open Settings'}));
  expect(navigate).toHaveBeenCalledWith('Settings');
  expect(screen.getByText('Passed checks (1)')).toBeTruthy();
});

it('shows failed attempts separately from successful health evidence and recovery', () => {
  render(<Readiness rows={[{code: 'upstream_health', state: 'expired', evidence_at: 100,
    last_attempted_at: 200, observed_at: 250, detail: 'Evidence expired', action: 'Restore /health checks'}]} />);
  expect(screen.getByText(/upstream health · expired/)).toBeTruthy();
  expect(screen.getByText(/Last successful check/).textContent).toContain('Last attempt');
  expect(screen.getByText(/Restore \/health checks/)).toBeTruthy();
});
