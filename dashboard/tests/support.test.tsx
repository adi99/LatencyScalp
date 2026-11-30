// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import { COFFEE_URL, SPONSOR_URL, SupportCard, SupportDialog, answered, dueMoment, lastMonthPnl, lastWeekPnl,
  loadSupportState, type SupportState } from "../src/Support";
import type { Snapshot } from "../src/types";

afterEach(() => { cleanup(); localStorage.clear(); });

const DAY = 86_400_000;
const NOW = Date.UTC(2026, 11, 3, 12);  // 3 December 2026: November is the last complete month
const day = (ago: number) => new Date(NOW - ago * DAY).toISOString().slice(0, 10);
const blank: SupportState = { remindAfter: 0, never: false, shown: [], supporter: false };
const scope = (exits: number) => ({ exit_count: exits, accounted_exits: exits, realized_exit_pnl: "4", recent_exits: [] });
const live = (over: Partial<Snapshot> = {}) => ({ ledger: "live", mode: "live", positions: [], positions_total: 0,
  daily_pnl: "2.50", pnl_scopes: { all: scope(12), live: scope(12) }, realized_history: [], ...over }) as Snapshot;
const paper = (over: Partial<Snapshot> = {}) => live({ ledger: "shadow", mode: "shadow",
  pnl_scopes: { all: scope(900), shadow: scope(900) }, ...over });
const days = (...rows: [number, number][]) => rows.map(([ago, pnl]) => ({ day: day(ago), net_realized_pnl: String(pnl), cumulative: "0" }));

describe("live trading only", () => {
  it("never asks for paper trading, however good it looks", () => {
    const great = { realized_history: days([20, 50], [2, 9]) };
    expect(dueMoment(paper(great), blank, NOW)).toBeNull();
    expect(dueMoment(live({ ...great, pnl_scopes: { all: scope(5), live: scope(0) } }), blank, NOW)).toBeNull();
    expect(dueMoment(live(great), blank, NOW)?.key).toBe("month:2026-11");
  });

  it("has no moment for time alone, and reads older saved choices", () => {
    expect(dueMoment(live(), blank, NOW + 400 * DAY)).toBeNull();  // months of use, but nothing earned
    localStorage.setItem("latencyscalp.support",
      JSON.stringify({ firstLive: NOW, remindAfter: 5, never: false, shown: ["week", "exits100", "month:2026-10"] }));
    expect(loadSupportState()).toEqual({ remindAfter: 5, never: false, supporter: false, shown: ["exits100", "month:2026-10"] });
  });
});

describe("value moments", () => {
  it("a positive month comes first and comes back every positive month", () => {
    const november = days([10, 30], [25, -5]);
    expect(lastMonthPnl(live({ realized_history: november }), NOW)).toEqual({ month: "2026-11", pnl: 25 });
    const moment = dueMoment(live({ realized_history: november }), blank, NOW);
    expect(moment).toMatchObject({ key: "month:2026-11", title: "A positive November" });
    let state = answered(blank, "month:2026-11", NOW);
    const january = NOW + 31 * DAY;  // 3 January 2027: December is now the last complete month
    const december = [{ day: "2026-12-20", net_realized_pnl: "12", cumulative: "0" }];
    expect(dueMoment(live({ realized_history: december }), state, january)?.key).toBe("month:2026-12");
    state = answered(state, "month:2026-12", january);
    expect(state.shown).toEqual(["month:2026-11", "month:2026-12"]);
    expect(dueMoment(live({ realized_history: [{ day: "2026-12-20", net_realized_pnl: "-3", cumulative: "0" }] }),
      blank, january)).toBeNull();  // a losing December earns no card
  });

  it("then the one-time moments, strongest first", () => {
    expect(dueMoment(live(), blank, NOW)).toBeNull();
    expect(dueMoment(live({ pnl_scopes: { live: scope(120) } }), blank, NOW)?.title).toBe("100 live trades handled");
    expect(dueMoment(live({ pnl_scopes: { live: scope(640) } }), blank, NOW)?.key).toBe("exits500");
    expect(dueMoment(live({ pnl_scopes: { live: scope(640) }, realized_history: days([1, 3], [3, -1]) }), blank, NOW)?.key)
      .toBe("positiveWeek");
  });

  it("every exit milestone counts only while live P&L is positive", () => {
    const at = (exits: number, pnl: string | null) =>
      dueMoment(live({ pnl_scopes: { live: { ...scope(exits), realized_exit_pnl: pnl } } }), blank, NOW)?.key;
    expect(at(1200, "35.10")).toBe("exits1000");
    expect(at(1600, "35.10")).toBe("exits1500");
    expect(at(2400, "35.10")).toBe("exits2000");
    expect(at(3500, "35.10")).toBe("exits3000");
    expect(at(4100, "35.10")).toBe("exits4000");
    expect(at(7000, "35.10")).toBe("exits5000");
    expect(at(150, "35.10")).toBe("exits100");
    expect(at(640, "35.10")).toBe("exits500");
    for (const exits of [150, 640, 2400, 7000]) {
      expect(at(exits, "-12.00")).toBeUndefined();  // losing overall: no exit milestone at all
      expect(at(exits, "0")).toBeUndefined();
      expect(at(exits, null)).toBeUndefined();      // unknown P&L is not positive
    }
    const state = answered(blank, "exits1500", NOW);
    expect(state.shown).toEqual(["exits1500", "exits1000", "exits500", "exits100"]);
    const later = live({ pnl_scopes: { live: { ...scope(2100), realized_exit_pnl: "40" } } });
    expect(dueMoment(later, state, NOW + 31 * DAY)?.title).toBe("2,000 live trades handled");
    const top = answered(blank, "exits5000", NOW).shown;
    expect(top).toEqual(["exits5000", "exits4000", "exits3000", "exits2000", "exits1500", "exits1000", "exits500", "exits100"]);
  });

  it("a positive week counts only the last 7 days", () => {
    expect(lastWeekPnl(live({ realized_history: days([0, 5], [1, -1], [2, 2]) }), NOW)).toBe(6);
    expect(lastWeekPnl(live({ realized_history: days([9, 50], [0, -2]) }), NOW)).toBe(-2);
    expect(lastWeekPnl(live(), NOW)).toBeNull();
  });

  it("one card a month, 500 exits retires 100, and nothing on a losing day or with positions open", () => {
    const state = answered(blank, "exits500", NOW);
    expect(state.shown).toEqual(["exits500", "exits100"]);
    expect(dueMoment(live({ pnl_scopes: { live: scope(640) } }), state, NOW + DAY)).toBeNull();
    expect(dueMoment(live({ pnl_scopes: { live: scope(640) } }), state, NOW + 31 * DAY)).toBeNull();  // nothing new earned
    expect(dueMoment(live({ daily_pnl: "-0.40" }), blank, NOW)).toBeNull();
    expect(dueMoment(live({ positions_total: 2 }), blank, NOW)).toBeNull();
    const good = live({ realized_history: [{ day: "2027-11-20", net_realized_pnl: "9", cumulative: "9" }] });
    expect(dueMoment(good, answered(blank, "exits100", NOW, true), Date.UTC(2027, 11, 3))).toBeNull();
  });
});

describe("the Home card", () => {
  it("names the moment without a dollar figure and links both ways to support", () => {
    localStorage.setItem("latencyscalp.support", JSON.stringify(blank));
    render(<SupportCard snapshot={live({ realized_history: days([10, 42]) })} now={NOW} />);
    const card = screen.getByRole("region", { name: "Support LatencyScalp" });
    expect(screen.getByRole("heading").textContent).toBe("A positive November");
    expect(card.textContent).not.toMatch(/\$\d|42/);
    expect(screen.getByRole("link", { name: /Sponsor monthly/ }).getAttribute("href")).toBe(SPONSOR_URL);
    expect(screen.getByRole("link", { name: /Buy me a coffee/ }).getAttribute("href")).toBe(COFFEE_URL);
  });

  it("closes from the top-right button like Not now", () => {
    localStorage.setItem("latencyscalp.support", JSON.stringify(blank));
    render(<SupportCard snapshot={live({ pnl_scopes: { live: scope(150) } })} now={NOW} />);
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    expect(screen.queryByRole("region", { name: "Support LatencyScalp" })).toBeNull();
    const saved = JSON.parse(localStorage.getItem("latencyscalp.support") || "{}");
    expect(saved.shown).toEqual(["exits100"]);
    expect(saved.remindAfter).toBe(NOW + 30 * DAY);
  });

  it("following a link answers it, and Don't ask again stops every moment", () => {
    localStorage.setItem("latencyscalp.support", JSON.stringify(blank));
    render(<SupportCard snapshot={live({ pnl_scopes: { live: scope(150) } })} now={NOW} />);
    fireEvent.click(screen.getByRole("link", { name: /Buy me a coffee/ }));
    expect(loadSupportState().shown).toEqual(["exits100"]);
    cleanup();
    render(<SupportCard snapshot={live({ pnl_scopes: { live: scope(600) } })} now={NOW + 40 * DAY} />);
    fireEvent.click(screen.getByRole("button", { name: "Don't ask again" }));
    cleanup();
    render(<SupportCard snapshot={live({ realized_history: days([-40, 99]) })} now={NOW + 400 * DAY} />);
    expect(screen.queryByRole("region", { name: "Support LatencyScalp" })).toBeNull();
  });
});

describe("supporters", () => {
  it("never see a value moment", () => {
    const great = live({ realized_history: days([10, 40], [1, 5]), pnl_scopes: { live: scope(6000) } });
    expect(dueMoment(great, blank, NOW)?.key).toBe("month:2026-11");
    expect(dueMoment(great, { ...blank, supporter: true }, NOW)).toBeNull();
    expect(dueMoment(great, { ...blank, supporter: true }, NOW + 400 * DAY)).toBeNull();
  });

  it("can say so from the card, which then stays away", () => {
    render(<SupportCard snapshot={live({ realized_history: days([10, 40]) })} now={NOW} />);
    fireEvent.click(screen.getByRole("button", { name: "I already sponsor or have a membership" }));
    expect(screen.queryByRole("region", { name: "Support LatencyScalp" })).toBeNull();
    expect(loadSupportState()).toMatchObject({ supporter: true, shown: ["month:2026-11"] });
    cleanup();
    render(<SupportCard snapshot={live({ pnl_scopes: { live: scope(5200) } })} now={NOW + 100 * DAY} />);
    expect(screen.queryByRole("region", { name: "Support LatencyScalp" })).toBeNull();
  });

  it("can say so, or take it back, from the sidebar dialog", () => {
    render(<SupportDialog onClose={vi.fn()} />);
    fireEvent.click(screen.getByRole("button", { name: "I already sponsor monthly or have a membership" }));
    expect(loadSupportState().supporter).toBe(true);
    expect(screen.getByRole("dialog").textContent).toContain("Thank you for supporting LatencyScalp");
    expect(screen.getByRole("link", { name: /Sponsor monthly/ })).toBeTruthy();  // the links stay
    fireEvent.click(screen.getByRole("button", { name: "I no longer sponsor or have a membership" }));
    expect(loadSupportState().supporter).toBe(false);
  });
});

describe("the sidebar dialog", () => {
  it("has a close button at the top right and closes with Escape", () => {
    const onClose = vi.fn();
    render(<SupportDialog onClose={onClose} />);
    const dialog = screen.getByRole("dialog", { name: "Support LatencyScalp" });
    expect(dialog.firstElementChild?.getAttribute("aria-label")).toBe("Close");
    expect(dialog.textContent).toContain("never buys trading advice");
    fireEvent.keyDown(window, { key: "Escape" });
    fireEvent.click(screen.getByRole("button", { name: "Close" }));
    expect(onClose).toHaveBeenCalledTimes(2);
  });
});
