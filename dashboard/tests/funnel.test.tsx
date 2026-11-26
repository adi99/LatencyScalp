// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it } from "vitest";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { Funnel, biggestLoss, type FunnelReport } from "../src/Funnel";

afterEach(cleanup);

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
