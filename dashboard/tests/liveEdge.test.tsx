// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it } from "vitest";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { LiveEdge, filterLiveEdges, liveEdgeCounts } from "../src/LiveEdge";
import type { LiveEdge as Row, Snapshot } from "../src/types";

afterEach(cleanup);

const row = (over: Partial<Row>): Row => ({
  ticker: "KXNBAGAME-HOME", title: "Home vs Away", team: "Home", sport: "basketball", fair_cents: 65,
  bid_cents: 51, ask_cents: 52, spread_cents: 1, gap_cents: 13, net_edge_cents: 8.63, to_threshold_cents: -3.63,
  pinnacle_age_seconds: 2, book_age_seconds: 0.4, status: "entry", last_decision: "candidate", last_reason: null,
  evaluated_at: 1_700_000_000, ...over,
});

const rows = [
  row({}),
  row({ ticker: "KXCS2GAME-A", team: "DENDELE", title: "9z vs DENDELE", sport: "esports_cs2", net_edge_cents: 3.5,
        to_threshold_cents: 1.5, status: "near", last_decision: "rejected", last_reason: "edge_below_threshold" }),
  row({ ticker: "KXNHLGAME-B", team: "Away", sport: "ice_hockey", net_edge_cents: -6, to_threshold_cents: 11, status: "far" }),
  row({ ticker: "KXNHLGAME-C", team: "Other", sport: "ice_hockey", bid_cents: null, ask_cents: null, spread_cents: null,
        gap_cents: null, net_edge_cents: null, to_threshold_cents: null, status: "no_quote" }),
];

const snapshot = (over: Partial<Snapshot> = {}) => ({
  engine_online: true,
  live_edges: { markets: rows, min_edge_cents: 5, max_spread_cents: 3, max_reference_age_seconds: 5 },
  ...over,
}) as Snapshot;

describe("live edge helpers", () => {
  it("counts every status", () => {
    expect(liveEdgeCounts(rows)).toEqual({ entry: 1, near: 1, far: 1, wide: 0, stale: 0, no_quote: 1 });
  });

  it("filters by sport, search and actionable status", () => {
    expect(filterLiveEdges(rows, { sport: "ice_hockey", search: "", actionable: false })).toHaveLength(2);
    expect(filterLiveEdges(rows, { sport: "all", search: "dendele", actionable: false })[0].ticker).toBe("KXCS2GAME-A");
    expect(filterLiveEdges(rows, { sport: "all", search: "", actionable: true }).map(r => r.status)).toEqual(["entry", "near"]);
  });
});

describe("live edge view", () => {
  it("shows each market's price, edge and status with the thresholds", () => {
    render(<LiveEdge snapshot={snapshot()} fresh />);
    expect(screen.getByText(/net edge of at least 5¢/)).toBeTruthy();
    const table = screen.getByRole("table");
    const first = within(table).getAllByRole("row")[1];
    expect(within(first).getByText("Home")).toBeTruthy();
    expect(within(first).getByText("51 / 52")).toBeTruthy();
    expect(within(first).getByText("+8.6¢")).toBeTruthy();
    expect(within(first).getByText("Clears")).toBeTruthy();
    expect(within(first).getByText("Entry edge")).toBeTruthy();
    expect(screen.getByText("edge below threshold", { exact: false })).toBeTruthy();
    expect(screen.getByText("Entry edge: 1")).toBeTruthy();
  });

  it("narrows to entry and near markets", () => {
    render(<LiveEdge snapshot={snapshot()} fresh />);
    fireEvent.click(screen.getByLabelText(/Entry and near only/));
    expect(within(screen.getByRole("table")).getAllByRole("row")).toHaveLength(3);
  });

  it("explains an offline engine, an older engine and an empty board", () => {
    render(<LiveEdge snapshot={snapshot({ engine_online: false })} fresh />);
    expect(screen.getByText(/engine is offline/)).toBeTruthy();
    cleanup();
    render(<LiveEdge snapshot={snapshot({ live_edges: null })} fresh />);
    expect(screen.getByText(/does not report live edges/)).toBeTruthy();
    cleanup();
    render(<LiveEdge snapshot={snapshot({ live_edges: { markets: [], min_edge_cents: 5, max_spread_cents: 3, max_reference_age_seconds: 5 } })} fresh />);
    expect(screen.getByText(/No markets evaluated yet/)).toBeTruthy();
  });

  it("flags delayed updates", () => {
    render(<LiveEdge snapshot={snapshot()} fresh={false} />);
    expect(screen.getByText("Delayed")).toBeTruthy();
  });
});
