// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { BarList, ChartTable, ColumnChart, LineChart, niceTicks } from "../src/Charts";
import { Analytics } from "../src/Analytics";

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
