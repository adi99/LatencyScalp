// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it } from "vitest";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { SignalTimeline, offsetLabel, scaleX, type Timeline } from "../src/SignalTimeline";
import { Funnel, biggestLoss, type FunnelReport } from "../src/Funnel";

afterEach(cleanup);

const t0 = 1_700_000_000;
const timeline: Timeline = {
  stages: [
    { label: "Pinnacle moved", time: t0, cross_clock: true },
    { label: "Alert received", time: t0 + 0.012 },
    { label: "Order sent", time: t0 + 0.09 },
    { label: "Bought 10 at 52¢", time: t0 + 0.31 },
    { label: "Position exited", time: t0 + 14 },
  ],
  quotes: [{ time: t0 + 0.012, bid: 50, ask: 52 }, { time: t0 + 0.6, bid: 55, ask: 57 }, { time: t0 + 3, bid: 61, ask: 62 }],
  markers: [{ label: "Kalshi converged", time: t0 + 3, price: 62 }],
  fair_cents: 65, entry_price_cents: 52, start: t0, end: t0 + 14,
};

describe("signal timeline", () => {
  it("formats offsets and keeps early milliseconds apart on a log axis", () => {
    expect([0, 12, 310, 14000, 90000].map(offsetLabel)).toEqual(["0", "+12 ms", "+310 ms", "+14.0 s", "+1.5 min"]);
    expect(scaleX(0, 14000)).toBe(44);
    expect(scaleX(10, 14000) - scaleX(0, 14000)).toBeGreaterThan(100);  // 10 ms still gets real width
    expect(scaleX(14000, 14000)).toBeCloseTo(744);
  });

  it("draws stages, quotes, fair value and milestones with a readable event table", () => {
    const { container } = render(<SignalTimeline timeline={timeline} />);
    expect(screen.getByRole("img").getAttribute("aria-label")).toContain("Order sent +90 ms");
    expect(container.querySelector(".timeline-ask")?.getAttribute("d")).toMatch(/^M/);
    expect(container.querySelector(".timeline-bid")).toBeTruthy();
    expect(screen.getByText("Pinnacle fair 65¢")).toBeTruthy();
    expect(container.querySelectorAll(".timeline-stage.cross-clock")).toHaveLength(1);
    const table = screen.getByRole("table", { name: "Signal events" });
    expect(within(table).getByText(/Pinnacle moved \(Pinnacle's clock/)).toBeTruthy();
    expect(within(table).getByText("Kalshi converged at 62¢")).toBeTruthy();
  });

  it("explains a signal without timestamps", () => {
    render(<SignalTimeline timeline={{ ...timeline, stages: [], quotes: [], start: null, end: null }} />);
    expect(screen.getByText(/No timestamps recorded/)).toBeTruthy();
  });
});

const funnel: FunnelReport = {
  evaluated: 19,
  steps: [
    { key: "market_data", label: "Market data available", passed: 17, stopped: 2, reasons: [{ reason: "market_not_in_index", count: 2 }] },
    { key: "edge", label: "Net edge clears the minimum", passed: 10, stopped: 7, reasons: [{ reason: "edge_below_threshold", count: 7 }] },
    { key: "signal", label: "Signal and contract checks", passed: 7, stopped: 3, reasons: [{ reason: "contract_rules_unverified", count: 3 }] },
    { key: "submission", label: "Passed the final check before sending", passed: 7, stopped: 0, reasons: [] },
  ],
  outcomes: { orders_sent: 2, orders_filled: 1, exit_fills: 2, profitable_exit_fills: 1 },
  near_miss_cents: 2, near_miss_count: 2,
  near_misses: [{ time: "2026-11-25T12:00:00Z", ticker: "KXNBAGAME-A", team: "Home", sport: "basketball", fair_cents: 60,
                  bid_cents: 54, ask_cents: 55, net_edge_cents: 4, minimum_edge_cents: 5 }],
};

describe("opportunity funnel", () => {
  it("names the step that loses the most", () => {
    expect(biggestLoss(funnel.steps)?.key).toBe("edge");
    render(<Funnel report={funnel} />);
    expect(screen.getByRole("region", { name: "Opportunity funnel" }).textContent)
      .toContain("Most are lost at net edge clears the minimum (7 of 19)");
  });

  it("opens a step's reasons and the near misses on the edge step", () => {
    render(<Funnel report={funnel} />);
    const edge = screen.getByRole("button", { name: /Net edge clears the minimum/ });
    expect(edge.getAttribute("aria-expanded")).toBe("false");
    fireEvent.click(edge);
    expect(edge.getAttribute("aria-expanded")).toBe("true");
    expect(screen.getByText("edge below threshold")).toBeTruthy();
    const misses = screen.getByRole("table", { name: "Near misses" });
    expect(within(misses).getByText("Home")).toBeTruthy();
    fireEvent.click(screen.getByRole("button", { name: /Signal and contract checks/ }));
    expect(screen.queryByRole("table", { name: "Near misses" })).toBeNull();
    expect(screen.getByText("contract rules unverified")).toBeTruthy();
  });

  it("shows outcomes in their own units and explains missing capture", () => {
    render(<Funnel report={funnel} />);
    const outcomes = screen.getByLabelText("Orders and exits");
    expect(outcomes.textContent).toContain("Entry orders filled150.0% of sent");
    expect(outcomes.textContent).toContain("of 2 accounted exit fills");
    cleanup();
    render(<Funnel report={null} />);
    expect(screen.getByText(/needs event capture/)).toBeTruthy();
    cleanup();
    const { container } = render(<Funnel report={undefined} />);
    expect(container.textContent).toBe("");
  });
});
