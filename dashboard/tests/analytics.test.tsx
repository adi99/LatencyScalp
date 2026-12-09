// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { BarList, ChartTable, ColumnChart, LineChart, niceTicks } from "../src/Charts";
import { Analytics } from "../src/Analytics";
import { biggestLoss, Funnel, type FunnelReport } from "../src/Funnel";
import { horizonLabel, markoutColumns, type MarkoutCurve, type MarkoutReport, Markouts } from "../src/Markouts";
import { offsetLabel, scaleX, SignalTimeline, type Timeline } from "../src/SignalTimeline";

describe("Charts", () => {
  afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

  const days = [
    { key: "a", label: "Oct 16", value: 12.5, detail: "3 of 3 exit fills accounted" },
    { key: "b", label: "Oct 17", value: -4.25 },
    { key: "c", label: "Oct 18", value: 0 },
  ];

  describe("axis ticks", () => {
    it("always include zero and cover the data", () => {
      const ticks = niceTicks(-4.25, 12.5);
      expect(ticks).toContain(0);
      expect(ticks[0]).toBeLessThanOrEqual(-4.25);
      expect(ticks[ticks.length - 1]).toBeGreaterThanOrEqual(12.5);
      expect(niceTicks(3, 80)[0]).toBe(0);
    });
  });

  describe("column chart", () => {
    it("draws profit and loss bars from one baseline and skips zero", () => {
      const { container } = render(<ColumnChart data={days} label="Daily P&L" />);
      expect(container.querySelectorAll(".viz-bar.viz-up")).toHaveLength(1);
      expect(container.querySelectorAll(".viz-bar.viz-down")).toHaveLength(1);
      expect(container.querySelectorAll(".viz-hit")).toHaveLength(3);
    });

    it("reads out the value on keyboard focus, as on hover", () => {
      render(<ColumnChart data={days} label="Daily P&L" />);
      const target = screen.getByLabelText("Oct 16: $12.50, 3 of 3 exit fills accounted");
      fireEvent.focus(target);
      const readout = screen.getByRole("status");
      expect(readout.textContent).toContain("$12.50");
      expect(readout.textContent).toContain("Oct 16");
      fireEvent.blur(target);
      expect(screen.queryByRole("status")).toBeNull();
    });
  });

  describe("line chart", () => {
    it("labels the end value and moves the readout with the arrow keys", () => {
      const running = [{ key: "a", label: "Oct 16", value: 5 }, { key: "b", label: "Oct 17", value: 9 }];
      render(<LineChart data={running} label="Cumulative P&L" />);
      expect(screen.getByText("$9.00")).toBeTruthy();
      const chart = screen.getByRole("img", { name: "Cumulative P&L" });
      fireEvent.focus(chart);
      expect(screen.getByRole("status").textContent).toContain("Oct 17");
      fireEvent.keyDown(chart, { key: "ArrowLeft" });
      expect(screen.getByRole("status").textContent).toContain("$5.00");
    });
  });

  describe("bar list", () => {
    it("puts losses left of zero and names every row", () => {
      const { container } = render(<BarList label="By sport" data={[
        { key: "s", label: "Soccer · Live", value: 3 }, { key: "t", label: "Tennis · Live", value: -2 },
      ]} />);
      expect(screen.getByRole("listitem", { name: "Tennis · Live: -$2.00" })).toBeTruthy();
      expect(container.querySelector(".viz-hbar.viz-down")).toBeTruthy();
      expect(container.querySelector(".viz-zero")).toBeTruthy();
    });

    it("uses one hue and no zero line for counts", () => {
      const { container } = render(<BarList single label="Skips" format={(n) => String(n)}
        data={[{ key: "x", label: "Stale price", value: 40 }]} />);
      expect(container.querySelector(".viz-hbar.viz-one")).toBeTruthy();
      expect(container.querySelector(".viz-zero")).toBeNull();
    });
  });

  it("every chart can be read as a table", () => {
    render(<ChartTable data={days} columns={["Day", "Net P&L"]} />);
    expect(screen.getByRole("cell", { name: "-$4.25" })).toBeTruthy();
  });

  describe("analytics charts", () => {
    const totals = (net: string | null, fills = 2) => ({
      exit_fills: fills, accounted_fills: fills, missing_accounting: 0, net_pnl: net, exit_fees: "0.10", win_rate: 0.5,
    });
    const report = {
      summary: totals("8.25", 6), generated_at: "2026-10-18T12:00:00Z", latency: null, competition: null, verification: null,
      daily: [{ date: "2026-10-16", ...totals("10") }, { date: "2026-10-17", ...totals("-1.75") }, { date: "2026-10-18", ...totals(null) }],
      by_sport: [{ sport: "tennis", mode: "live", ...totals("-1.75") }, { sport: "soccer", mode: "live", ...totals("10") }],
      by_reference_age: [{ bucket: "0-1 s", ...totals("9") }, { bucket: "1-3 s", ...totals("-0.75") }],
      skips: Array.from({ length: 11 }, (_, i) => ({ stage: "evaluation", reason: `reason_${i}`, count: 100 - i })),
    };

    it("charts the report: running total, daily, price age, sport and the top skip reasons", async () => {
      vi.stubGlobal("fetch", vi.fn(() => Promise.resolve(new Response(JSON.stringify(report)))));
      render(<Analytics />);
      await act(async () => {});
      // Running total ends at 10 - 1.75; the unaccounted day is left out.
      expect(screen.getByRole("img", { name: "Cumulative realized profit or loss by day" })).toBeTruthy();
      expect(screen.getAllByText("$8.25").length).toBeGreaterThan(0);
      expect(screen.getByLabelText("Oct 17: -$1.75, 2 of 2 exit fills accounted")).toBeTruthy();
      // Sport is ranked best first.
      const sport = screen.getByRole("list", { name: "Known net profit or loss by sport and mode" });
      expect(within(sport).getAllByRole("listitem").map((row) => row.getAttribute("aria-label")?.split(":")[0]))
        .toEqual(["soccer · Live", "tennis · Live"]);
      // Eight reasons, then the remaining three folded together.
      const skips = screen.getByRole("list", { name: "Skipped entries by reason" });
      expect(within(skips).getAllByRole("listitem")).toHaveLength(9);
      expect(within(skips).getByRole("listitem", { name: "Other (3 reasons): 273" })).toBeTruthy();
    });
  });
});

describe("Trading funnel", () => {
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
    it("starts from every alert considered when unmatched alerts are counted first", () => {
      const report: FunnelReport = {
        ...funnel, considered: 68_762,
        steps: [{ key: "matching", label: "Matched to a quoted Kalshi market", passed: 17_822, stopped: 50_940,
                  reasons: [{ reason: "market_unmapped", count: 42_922 }] }, ...funnel.steps],
      };
      render(<Funnel report={report} />);
      const text = screen.getByRole("region", { name: "Opportunity funnel" }).textContent;
      expect(text).toContain("Alerts and markets considered");
      expect(text).toContain("Most are lost at matched to a quoted kalshi market (50,940 of 68,762)");
    });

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
});

describe("Markouts", () => {
  afterEach(cleanup);

  const curve = (fills: number, means: number[], adverse = 0.25): MarkoutCurve => ({
    fills,
    horizons: [100, 1000, 5000, 30000].map((h, i) => ({
      horizon_ms: h, samples: fills, mean_cents: means[i], median_cents: means[i], adverse_share: adverse,
      mean_after_entry_fee_cents: means[i] - 1.75,
    })),
  });

  const report: MarkoutReport = {
    horizons_ms: [100, 1000, 5000, 30000],
    entries: curve(40, [0.5, 2.1, 3.4, 1.2]),
    exits: curve(12, [0, 0.4, 0.2, -0.3]),
    by_sport: [{ sport: "ice_hockey", ...curve(10, [-0.5, -1.2, -2, -2.5], 0.7) }, { sport: "tennis", ...curve(30, [1, 3, 4, 2]) }],
    by_reference_age: [{ bucket: "Under 1 s", ...curve(25, [1, 3, 4, 2]) }, { bucket: "5–15 s", ...curve(15, [-1, -2, -1, 0], 0.8) }],
    unclassified_samples: 7,
  };

  describe("markout helpers", () => {
    it("labels horizons and charts only horizons with samples", () => {
      expect([100, 1000, 30000].map(horizonLabel)).toEqual(["100 ms", "1 s", "30 s"]);
      const empty = { fills: 1, horizons: [{ horizon_ms: 100, samples: 0 }, { horizon_ms: 1000, samples: 1, mean_cents: -2 }] };
      expect(markoutColumns(empty).map(d => [d.label, d.value])).toEqual([["1 s", -2]]);
    });
  });

  describe("markouts section", () => {
    it("leads with the one-second result and charts the entry curve", () => {
      render(<Markouts report={report} />);
      const section = screen.getByRole("region", { name: "Markouts after fills" });
      expect(section.textContent).toContain("After 1 s: mean +2.1¢ over 40 entry fills, 25% adverse");
      expect(section.textContent).toContain("+0.35¢ after the entry fee");
      expect(within(section).getByRole("img", { name: "Mean entry markout by horizon" })).toBeTruthy();
    });

    it("breaks entries down by price age and sport, colouring gains and losses", () => {
      render(<Markouts report={report} />);
      const ages = screen.getByRole("table", { name: "Price age" });
      const stale = within(ages).getByText("5–15 s").closest("tr") as HTMLElement;
      expect(within(stale).getByText("-2¢").className).toBe("negative");
      const sports = screen.getByRole("table", { name: "Sport" });
      expect(within(sports).getByText("ice hockey")).toBeTruthy();
      expect(within(sports).getAllByText("+3¢")[0].className).toBe("positive");
      expect(screen.getByText(/Exit fills \(12\)/)).toBeTruthy();
      expect(screen.getByText(/7 older samples/)).toBeTruthy();
    });

    it("explains missing data and over-large queries, and hides without a report", () => {
      render(<Markouts report={{ entries: null, by_sport: [], by_reference_age: [], unclassified_samples: 0 }} />);
      expect(screen.getByText(/No entry markouts match these filters/)).toBeTruthy();
      cleanup();
      render(<Markouts report={{ note: "More than 200,000 markout samples match. Narrow the date range or filters." }} />);
      expect(screen.getByText(/Narrow the date range/)).toBeTruthy();
      cleanup();
      const { container } = render(<Markouts report={null} />);
      expect(container.textContent).toBe("");
    });
  });
});

describe("Signal timeline", () => {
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
});
