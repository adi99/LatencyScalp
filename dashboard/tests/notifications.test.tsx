// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { Alerts, changedRules } from "../src/Alerts";
import { RestartChecklist, SettingsReview } from "../src/SettingsReview";
import { Incidents } from "../src/Incidents";

describe("Alerts", () => {
  afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

  function stub(routes: Record<string, (init?: RequestInit) => unknown>) {
    const calls: { url: string; init?: RequestInit }[] = [];
    vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => {
      calls.push({ url, init });
      const handler = Object.entries(routes).find(([path]) => url.startsWith(path))?.[1];
      return new Response(JSON.stringify(handler ? handler(init) : {}), { status: 200, headers: { "Content-Type": "application/json" } });
    }));
    return calls;
  }

  const alerts = [
    { code: "disk_space_exhaustion", title: "Disk space is running out", severity: "urgent", runbook: "Free space now.", deliver: true, delay_seconds: 0, active: true, known: true },
    { code: "pipeline_latency", title: "The bot is processing alerts slowly", severity: "warning", runbook: "Check CPU.", deliver: true, delay_seconds: 0, active: false, known: true },
  ];

  describe("alerts", () => {
    it("keeps only rules that differ from deliver-at-once", () => {
      expect(changedRules({ a: { deliver: true, delay_seconds: 0 }, b: { deliver: false, delay_seconds: 0 }, c: { deliver: true, delay_seconds: 300 } }))
        .toEqual({ b: { deliver: false, delay_seconds: 0 }, c: { deliver: true, delay_seconds: 300 } });
    });

    it("shows channels, active alerts with what to do, and saves edited rules", async () => {
      const calls = stub({
        "/api/alerts/rules": () => ({ rules: {}, message: "Saved. The supervisor applies them on its next check (within 10 seconds)." }),
        "/api/alerts": () => ({ alerts, pending: 1, channels: { webhook: false, telegram: true, ntfy: false },
          recommended: { pipeline_latency: { deliver: true, delay_seconds: 300 } },
          delivery: { configured: false, pending: 1, error: null, channel_errors: { telegram: "telegram delivery failed; it will be retried" } } }),
      });
      render(<Alerts />);
      expect(await screen.findByText("Telegram: configured")).toBeTruthy();
      expect(screen.getByText(/telegram delivery failed/)).toBeTruthy();
      const active = screen.getByRole("region", { name: "Active alerts" });
      expect(active.textContent).toContain("Disk space is running out");
      expect(active.textContent).toContain("What to do: Free space now.");
      const save = screen.getByRole("button", { name: "Save alert rules" });
      expect((save as HTMLButtonElement).disabled).toBe(true);
      fireEvent.click(screen.getByRole("button", { name: "Use recommended timing" }));
      expect((screen.getByLabelText("When to send The bot is processing alerts slowly") as HTMLSelectElement).value).toBe("300");
      fireEvent.click(screen.getByLabelText("Send Disk space is running out"));
      fireEvent.click(save);
      await screen.findByText(/supervisor applies them/);
      const put = calls.find(c => c.init?.method === "PUT");
      expect(JSON.parse(String(put?.init?.body))).toEqual({ rules: {
        disk_space_exhaustion: { deliver: false, delay_seconds: 0 }, pipeline_latency: { deliver: true, delay_seconds: 300 } } });
    });

    it("warns when no channel is set up", async () => {
      stub({ "/api/alerts": () => ({ alerts, pending: 0, channels: { webhook: false, telegram: false, ntfy: false }, recommended: {}, delivery: null }) });
      render(<Alerts />);
      await waitFor(() => expect(screen.getByText(/No channel is set up/)).toBeTruthy());
    });
  });
});

describe("Settings review and incidents", () => {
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
      current: [{venue: 'kalshi', code: 'books', state: 'blocked', effect: 'Books unready', observed_at: new Date().toISOString()}],
      events: [{id: 1, venue: 'kalshi', code: 'feed', state: 'healthy', recovery: 'Recovered', effect: 'Connection restored', time: '2026-10-18T00:00:00Z'}], retained_events: 1,
      commands: [{id: 'id1', action: 'pause', mode: 'live', state: 'requested', created_at: 'now', updated_at: 'now'}, {id: 'id2', action: 'start', mode: 'live', state: 'completed', created_at: 'now', updated_at: 'now'}],
    }))));
    render(<Incidents />); await act(async () => {});
    expect(screen.getByText(/BLOCKED · Books unready/)).toBeTruthy();
    expect(screen.getByText(/feed · Recovered/)).toBeTruthy();
    expect(screen.getByText(/Request acknowledged; queued, not completed/)).toBeTruthy();
    expect(screen.getByText(/start · LIVE · Completed action/)).toBeTruthy();
    expect(screen.getByText('Connection restored')).toBeTruthy();
  });
});
