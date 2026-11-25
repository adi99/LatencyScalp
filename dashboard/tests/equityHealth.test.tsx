// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it } from "vitest";
import { cleanup, render, screen, within } from "@testing-library/react";
import { Bankroll, liveCurve, paperCurve } from "../src/Bankroll";
import { HealthRow, formatLatency } from "../src/HealthRow";
import type { HealthStage, Snapshot } from "../src/types";

afterEach(cleanup);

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
    expect(data.map(d => d.value)).toEqual([100, 302, 305]);
    expect(markers).toEqual([{ index: 1, tone: "up", label: expect.stringContaining("+$200.00 not explained by recorded fills") }]);
    expect(flows).toHaveLength(1);
    expect(data[1].detail).toContain("Deposit $200.00");
  });

  it("draws the live curve with a transfer marker and lists transfers", () => {
    const { container } = render(<Bankroll scope="live" snapshot={{ engine_online: true,
      bankroll_history: { start: "2026-07-20", end: "2026-10-17", points: live } } as Snapshot} />);
    expect(container.querySelectorAll(".viz-marker-up")).toHaveLength(1);
    expect(screen.getByText("Cash transfers (1)")).toBeTruthy();
    expect(screen.getByText(/of which \+\$0.00 is a transfer|Change since 2026-10-16: \+\$3.00/)).toBeTruthy();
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
