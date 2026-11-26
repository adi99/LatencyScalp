// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it } from "vitest";
import { cleanup, render, screen, within } from "@testing-library/react";
import { HealthRow, formatLatency } from "../src/HealthRow";
import type { HealthStage, Snapshot } from "../src/types";

afterEach(cleanup);

const stage = (over: Partial<HealthStage>): HealthStage => ({
  key: "pinnodds", label: "Pinnodds odds stream", status: "ok", rate: { value: 42, unit: "alerts/min" },
  errors: { value: 0, label: "dropped (1 min)" }, latency: { value_ms: 1800, label: "since last alert" }, note: null, ...over,
});

describe("health row", () => {
  it("formats latency across ranges", () => {
    expect([null, 4.25, 180, 1800, 95000].map(formatLatency)).toEqual(["—", "4.3 ms", "180 ms", "1.8 s", "2 min"]);
  });

  it("shows each stage in order with rate, errors and latency, and names the worst one", () => {
    const rows = [stage({}), stage({ key: "matching", label: "Matching and pricing", rate: { value: null, unit: "lookups/min" } }),
      stage({ key: "kalshi", label: "Kalshi order books", status: "warn", errors: { value: 3, label: "sequence gaps (1 min)" }, note: "Book updates were missed or are queuing" }),
      stage({ key: "orders", label: "Orders", status: "idle", note: "Entries are paused or blocked" })];
    render(<HealthRow snapshot={{ engine_online: true, ready: false, trading_mode: "paused", ledger_available: true, health_row: rows } as unknown as Snapshot} fresh />);
    const panel = screen.getByRole("region", { name: "Pipeline health" });
    const items = within(panel).getAllByRole("listitem");
    expect(items.map(i => within(i).getByText(/stream|pricing|books|Orders/, { selector: "strong" }).textContent))
      .toEqual(["Pinnodds odds stream", "Matching and pricing", "Kalshi order books", "Orders"]);
    expect(within(items[0]).getByText("42 alerts/min")).toBeTruthy();
    expect(within(items[1]).getByText("Measuring…")).toBeTruthy();
    expect(within(items[2]).getByText(/Degraded · Book updates were missed/)).toBeTruthy();
    expect(within(panel).getByText("Kalshi order books: degraded")).toBeTruthy();
    expect(within(panel).getByText("paused", { selector: "strong" })).toBeTruthy();
    expect(within(panel).getByText("Not ready for entries")).toBeTruthy();
    expect(within(panel).getByText("Ledger available")).toBeTruthy();
  });

  it("explains an offline or older engine", () => {
    render(<HealthRow snapshot={{ engine_online: false } as Snapshot} fresh />);
    expect(screen.getByText(/appears while the engine runs/)).toBeTruthy();
    cleanup();
    render(<HealthRow snapshot={{ engine_online: true, health_row: null } as unknown as Snapshot} fresh />);
    expect(screen.getByText(/does not report stage health/)).toBeTruthy();
  });
});
