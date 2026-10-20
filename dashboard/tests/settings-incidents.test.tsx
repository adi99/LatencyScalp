// @vitest-environment jsdom
import React from 'react';
import {afterEach, expect, it, vi} from 'vitest';
import {cleanup, render, screen, act, fireEvent} from '@testing-library/react';
import {SettingsReview, RestartChecklist} from '../src/SettingsReview';
import {Incidents} from '../src/Incidents';
afterEach(() => {cleanup(); vi.unstubAllGlobals();});
it('shows readable changes and explicitly unknown restart evidence', () => {
  render(<><SettingsReview saved={{MIN_EDGE_THRESHOLD: .05, MAX_HOLD_TIME_SECONDS: 60}} draft={{MIN_EDGE_THRESHOLD: .06, MAX_HOLD_TIME_SECONDS: 45}} reset={['MAX_HOLD_TIME_SECONDS']} fields={{MIN_EDGE_THRESHOLD: {label: 'Minimum edge', percent: true}, MAX_HOLD_TIME_SECONDS: {label: 'Maximum hold'}}} choices={{}} /><RestartChecklist /></>);
  expect(screen.getByText(/5% → 6%/)).toBeTruthy();
  expect(screen.getByText(/60 seconds → 45 seconds/)).toBeTruthy();
  expect(screen.getByText(/Reset to environment/)).toBeTruthy();
  expect(screen.getAllByText('Unknown')).toHaveLength(3);
  expect(screen.getByText(/Recovered positions will use the new exit settings/)).toBeTruthy();
});
it('keeps feed recovery separate from blocked books and command acknowledgement', async () => {
  vi.stubGlobal('fetch', vi.fn(async () => new Response(JSON.stringify({
    current: [{venue: 'polymarket', code: 'books', state: 'blocked', effect: 'Books unready', observed_at: new Date().toISOString()}],
    events: [{id: 1, venue: 'polymarket', code: 'feed', state: 'healthy', recovery: 'Recovered', effect: 'Connection restored', time: '2026-10-18T00:00:00Z'}], retained_events: 1,
    commands: [{id: 'id1', action: 'pause', mode: 'live', state: 'requested', created_at: 'now', updated_at: 'now'}, {id: 'id2', action: 'start', mode: 'live', state: 'completed', created_at: 'now', updated_at: 'now'}],
  }))));
  render(<Incidents />); await act(async () => {});
  expect(screen.getByText(/BLOCKED · Books unready/)).toBeTruthy();
  expect(screen.getByText(/feed · Recovered/)).toBeTruthy();
  expect(screen.getByText(/Request acknowledged; queued, not completed/)).toBeTruthy();
  expect(screen.getByText(/start · LIVE · Completed action/)).toBeTruthy();
  fireEvent.change(screen.getByLabelText('Incident venue'), {target: {value: 'kalshi'}});
  expect(screen.queryByText('Connection restored')).toBeNull();
});
