// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it } from "vitest";
import { cleanup, render, screen, within } from "@testing-library/react";
import { Markouts, horizonLabel, markoutColumns, type MarkoutCurve, type MarkoutReport } from "../src/Markouts";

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
