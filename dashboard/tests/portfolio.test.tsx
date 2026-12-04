// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { Bankroll, liveCurve, paperCurve } from "../src/Bankroll";
import type { Position, Snapshot } from "../src/types";
import { PnlSummary } from "../src/PnlSummary";
import { Opportunities } from "../src/Opportunities";
import { Exposure, gameGroups } from "../src/Exposure";

describe("Bankroll", () => {
  afterEach(cleanup);
  const points = [
    {mode: 'live', venue: 'kalshi', day: '2026-10-15', as_of: '2026-10-15T12:00:00Z', cash: '90', holdings: '10', equity: '100'},
    {mode: 'live', venue: 'kalshi', day: '2026-10-18', as_of: '2026-10-18T12:00:00Z', cash: '110', holdings: '10', equity: '120'},
    // A retired mode's evidence is never shown.
    {mode: 'demo', venue: 'kalshi', day: '2026-10-18', as_of: '2026-10-18T12:00:00Z', cash: '900', holdings: '0', equity: '900'},
  ];
  it('shows the Kalshi balance with dated coverage and gaps instead of connecting missing days', () => {
    render(<Bankroll scope="live" snapshot={{engine_online: false, bankroll_history: {start: '2026-07-21', end: '2026-10-18', points}} as Snapshot} />);
    const kalshi = screen.getByLabelText('Kalshi live bankroll');
    expect(within(kalshi).getByText('$110.00', {selector: 'strong'})).toBeTruthy();
    expect(within(kalshi).queryByText('$120.00')).toBeNull();
    expect(within(kalshi).getByText(/2 of 90 days recorded/)).toBeTruthy();
    expect(within(kalshi).getByText(/Engine offline/)).toBeTruthy();
    // A 3-day gap: the two days are not joined (two separate subpaths, no shaded area).
    const chart = within(kalshi).getByRole('img');
    expect(chart.querySelector('.viz-line')?.getAttribute('d')?.match(/M/g)).toHaveLength(2);
    expect(chart.querySelector('.viz-area')?.getAttribute('d')).toBe('');
    expect(screen.queryByLabelText('Kalshi demo bankroll')).toBeNull();
    expect(screen.queryByText(/Loading earlier account evidence/)).toBeNull();
  });
  it('says when older days are still being read', () => {
    render(<Bankroll scope="live" snapshot={{bankroll_history: {start: '2026-07-21', end: '2026-10-18', points, complete: false}} as Snapshot} />);
    expect(screen.getByRole('status').textContent).toMatch(/Loading earlier account evidence/);
  });
  it('does not present live balances or realized results as paper equity', () => {
    render(<Bankroll scope="shadow" snapshot={{ledger: 'live', bankroll_history: {start: '', end: '', points},
      realized_history: [{day: '2026-10-18', net_realized_pnl: '42', cumulative: '42'}]} as Snapshot} />);
    const paper = screen.getByRole('region', {name: 'Paper equity'});
    expect(paper.textContent).toContain('Paper ledger data is unavailable');
    expect(paper.textContent).not.toContain('$120.00');
    expect(paper.textContent).not.toContain('$42.00');
    expect(screen.queryByRole('img')).toBeNull();
  });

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
      expect(data.map(d => d.value)).toEqual([90, 290, 285]);
      expect(markers).toEqual([{ index: 1, tone: "up", label: expect.stringContaining("+$200.00 not explained by recorded fills") }]);
      expect(flows).toHaveLength(1);
      expect(data[1].detail).toContain("Unexplained change +$200.00");
    });

    it("draws the live curve with a transfer marker and lists transfers", () => {
      const { container } = render(<Bankroll scope="live" snapshot={{ engine_online: true,
        bankroll_history: { start: "2026-07-20", end: "2026-10-17", points: live } } as Snapshot} />);
      expect(container.querySelectorAll(".viz-marker-up")).toHaveLength(1);
      expect(screen.getByText("Unexplained cash changes (1)")).toBeTruthy();
      expect(screen.getByText('Change since 2026-10-16: -$5.00')).toBeTruthy();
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
});

describe("PnL summary", () => {
  afterEach(cleanup);
  const snapshot = {
    ledger_available: true, engine_online: true, daily_pnl: "123.45", daily_accounting_count: 4, accounting_day: "2026-10-18",
    pnl_scopes: {live: {realized_exit_pnl: "2.30", exit_count: 3, accounted_exits: 2, recent_exits: []}},
    positions: [
      {mode: "live", quote_status: "Fresh", unrealized_pnl: "1.25"},
      {mode: "live", quote_status: "Unavailable", unrealized_pnl: null},
      {mode: "shadow", quote_status: "Fresh", unrealized_pnl: "900"},
    ],
    account_equity: {value: "999", mode: "live", as_of: "2026-10-18T12:00:00Z", reconciliation_status: "completed"},
  } as unknown as Snapshot;
  it("keeps live profit separate from simulation equity and unscoped daily accounting", () => {
    const change = vi.fn();
    render(<PnlSummary snapshot={snapshot} scope="live" onScope={change} fresh />);
    expect(screen.getByText("$2.30")).toBeTruthy();
    expect(screen.getByText("2 of 3 executed exits have accounting")).toBeTruthy();
    expect(screen.getByText("$1.25")).toBeTruthy();
    expect(screen.getByText("1 of 2 positions have fresh quotes; 1 valued")).toBeTruthy();
    expect(screen.queryByText("$123.45")).toBeNull();
    expect(screen.getByText(/daily accounting has no mode breakdown/)).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Performance mode scope"), {target: {value: "shadow"}});
    expect(change).toHaveBeenCalledWith("shadow");
  });
  it("labels the all-mode daily total and account timestamp, and removes stale valuations", () => {
    render(<PnlSummary snapshot={snapshot} scope="all" onScope={() => {}} fresh={false} />);
    expect(screen.getByText("$123.45")).toBeTruthy();
    expect(screen.getByText(/not live-only performance/)).toBeTruthy();
    expect(screen.getByText(/LIVE Kalshi account/)).toBeTruthy();
    expect(within(screen.getByLabelText('Available cash')).getByText('$999.00')).toBeTruthy();
    expect(screen.getByText(/2026-10-18 12:00:00 UTC/)).toBeTruthy();
    expect(within(screen.getByLabelText("Estimated unrealized P&L")).getByText("—")).toBeTruthy();
    expect(screen.getByText("0 of 3 positions have fresh quotes; 0 valued")).toBeTruthy();
  });
});

describe("Exposure and opportunities", () => {
  afterEach(() => {cleanup(); vi.unstubAllGlobals();});

  it("groups only recorded identities within the same mode and preserves unknown games", () => {
    const row = (id: string, venue: string, mode = "live", game_id: string | null = "game1") => ({id, venue, mode, game_id, game_id_source: "pinnacle", cost: "5", ticker: id, outcome: "home", quote_status: "Fresh"}) as Position;
    const rows = [row("a", "kalshi"), row("b", "kalshi"), row("c", "kalshi", "shadow"), row("d", "kalshi", "live", null), row("e", "kalshi", "live", null)];
    expect(gameGroups(rows).map(([, p]) => p.length)).toEqual([2, 1, 1, 1]);
    render(<Exposure snapshot={{engine_online: true, venue_exposure: [{venue: "kalshi", available_cash: "20", reserved_principal: "2", open_cost: "5", cash_observed_at: 100}]} as Snapshot} rows={rows} fresh={false} renderPositions={p => <div>{p.map(v => v.id).join(",")}</div>} />);
    expect(screen.queryByText("$20.00")).toBeNull();
    fireEvent.click(screen.getByRole("checkbox"));
    expect(screen.getByText("a,b")).toBeTruthy();
    expect(screen.getAllByText(/Game identity unavailable/)).toHaveLength(2);
  });

  it("renders missing stages and exact linked orders without inventing realized profit", async () => {
    vi.stubGlobal("fetch", vi.fn(async (url: string) => new Response(JSON.stringify(url.includes("?id=") ? {
      id: "signal:s1", kind: "signal", stages: [{label: "Market matched", time: null, note: "Matched before the alert (cached mapping)"}, {label: "Fill received", time: null}],
      source_age_ms: 500, source_age_note: "Includes clock offset", fair_probability: .7, decision_book: {bid: 51, ask: 52},
      execution_values: [], reasons: ["stale_pinnacle_signal"],
      orders: [{id: "order-1", action: "buy", status: "filled", quantity: "2", filled_quantity: "2", price: "52"}],
      fills: [{id: "fill-1", order_id: "order-1", action: "buy", time: "2026-10-17", quantity: "2", price: "52", fees: ".02", net_pnl: null}],
      outcomes: [], timing: null, realized_pnl: null, exit_link_note: "No explicit exit link.", incomplete: true,
    } : {items: [{id: "signal:s1", kind: "signal", time: "2026-10-17", market: "Game", mode: "live", decision: "Tracked signal"}], has_more: false, note: "Separate recorded evidence"}))));
    render(<Opportunities />);
    await act(async () => {});
    fireEvent.click(screen.getByRole("button", {name: "Inspect evidence"}));
    await act(async () => {});
    expect(screen.getByText("Market matched").parentElement?.textContent).toContain("Matched before the alert (cached mapping)");
    expect(screen.getByText("Fill received").parentElement?.textContent).toContain("Not recorded");
    expect(screen.getByText("No explicit exit link.")).toBeTruthy();
    expect(screen.getByRole("link", {name: "order-1"}).getAttribute("href")).toBe("#evidence-order-1");
    expect(screen.getByText(/Timing evidence is incomplete/)).toBeTruthy();
    fireEvent.change(screen.getByLabelText("Mode"), {target: {value: "shadow"}});
    await act(async () => {});
    expect(screen.queryByRole("region", {name: "Opportunity evidence"})).toBeNull();
  });
});
