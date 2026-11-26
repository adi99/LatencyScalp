// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it } from "vitest";
import { cleanup, render, screen, within } from "@testing-library/react";
import { SignalTimeline, offsetLabel, scaleX, type Timeline } from "../src/SignalTimeline";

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
