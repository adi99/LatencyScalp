// @vitest-environment jsdom
import React from 'react';
import { expect, it } from 'vitest';
import { render, screen } from '@testing-library/react';
import { Readiness } from '../src/Readiness';

it('shows failed attempts separately from successful health evidence and recovery', () => {
  render(<Readiness rows={[{code: 'upstream_health', state: 'expired', evidence_at: 100,
    last_attempted_at: 200, observed_at: 250, detail: 'Evidence expired', action: 'Restore /health checks'}]} />);
  expect(screen.getByText(/upstream health · expired/)).toBeTruthy();
  expect(screen.getByText(/Last successful check/).textContent).toContain('Last attempt');
  expect(screen.getByText(/Restore \/health checks/)).toBeTruthy();
});
