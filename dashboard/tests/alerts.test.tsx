// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { Alerts, changedRules } from "../src/Alerts";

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
