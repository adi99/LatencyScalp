import React, { useEffect, useState } from "react";
import { Coffee, Heart, X } from "lucide-react";
import type { Snapshot } from "./types";

// Ways to support the project. Plain links that open in a new tab: no payment
// widget or outside script runs inside the dashboard (its CSP allows only its own).
export const SPONSOR_URL = "https://github.com/sponsors/adi99";
export const COFFEE_URL = "https://buymeacoffee.com/adityagautam";

const KEY = "latencyscalp.support";
const DAY_MS = 86_400_000;
// After any card is answered, no other card for this long: at most one ask a month.
export const REMIND_DAYS = 30;

// One-time moments, strongest first. A positive month (below) is checked before
// these and comes back every month that closed positive.
export type FixedMoment = "positiveWeek" | "exits5000" | "exits4000" | "exits3000" | "exits2000" | "exits1500" | "exits1000" | "exits500" | "exits100";
const handled = (n: number) => `LatencyScalp has handled ${n} live exits for you, end to end.`;
const FIXED: Record<FixedMoment, { title: string; lead: (exits: number) => string }> = {
  positiveWeek: { title: "Your first positive week", lead: () => "Your last 7 days of live trading with LatencyScalp closed positive." },
  exits5000: { title: "5,000 live trades handled", lead: handled },
  exits4000: { title: "4,000 live trades handled", lead: handled },
  exits3000: { title: "3,000 live trades handled", lead: handled },
  exits2000: { title: "2,000 live trades handled", lead: handled },
  exits1500: { title: "1,500 live trades handled", lead: handled },
  exits1000: { title: "1,000 live trades handled", lead: handled },
  exits500: { title: "500 live trades handled", lead: handled },
  exits100: { title: "100 live trades handled", lead: handled },
};
// Exit milestones, largest first. Each needs positive live P&L overall.
const EXIT_MILESTONES: [FixedMoment, number][] = [
  ["exits5000", 5000], ["exits4000", 4000], ["exits3000", 3000], ["exits2000", 2000],
  ["exits1500", 1500], ["exits1000", 1000], ["exits500", 500], ["exits100", 100],
];
const MONTH = /^month:\d{4}-\d{2}$/;

export type Moment = { key: string; title: string; lead: string };
// supporter: the user said they sponsor monthly on GitHub or hold a Buy Me a Coffee membership.
// Neither service can be checked from here without the maintainer's private API token, so it is
// taken on trust, and it only ever hides the thank-you cards.
export type SupportState = { remindAfter: number; never: boolean; shown: string[]; supporter: boolean };

/** Per-browser memory: the moments already shown and the user's choices. */
export function loadSupportState(): SupportState {
  try {
    const saved = JSON.parse(localStorage.getItem(KEY) || "{}");
    return {
      remindAfter: Number.isFinite(saved.remindAfter) ? saved.remindAfter : 0,
      never: saved.never === true,
      supporter: saved.supporter === true,
      shown: Array.isArray(saved.shown)
        ? saved.shown.filter((m: unknown) => typeof m === "string" && (m in FIXED || MONTH.test(m))) : [],
    };
  } catch {
    return { remindAfter: 0, never: false, shown: [], supporter: false };
  }
}

export function saveSupportState(state: SupportState) {
  try {
    localStorage.setItem(KEY, JSON.stringify(state));
  } catch {
    // Without storage the card simply follows the defaults; nothing breaks.
  }
}

/** Live trading only: the dashboard shows the live ledger and it has live exits. Paper trading never asks. */
export function liveExits(s: Snapshot | null): number {
  if (!s || s.ledger !== "live") return 0;
  return s.pnl_scopes?.live?.exit_count ?? 0;
}

const isoDay = (ms: number) => new Date(ms).toISOString().slice(0, 10);
const sum = (s: Snapshot, keep: (day: string) => boolean): number | null => {
  const days = (s.realized_history || []).filter((p) => keep(p.day));
  if (!days.length) return null;
  return days.reduce((total, p) => total + (Number.isFinite(Number(p.net_realized_pnl)) ? Number(p.net_realized_pnl) : 0), 0);
};

/** Realized P&L of the last 7 accounting days (today included); null without history. */
export function lastWeekPnl(s: Snapshot, now: number): number | null {
  const since = isoDay(now - 6 * DAY_MS);
  return sum(s, (day) => day >= since);
}

/** The last complete calendar month (UTC) as "YYYY-MM", and its realized P&L. */
export function lastMonthPnl(s: Snapshot, now: number): { month: string; pnl: number | null } {
  const d = new Date(now);
  const month = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() - 1, 1)).toISOString().slice(0, 7);
  return { month, pnl: sum(s, (day) => day.startsWith(month)) };
}

const monthName = (month: string) =>
  new Date(`${month}-01T00:00:00Z`).toLocaleString("en-US", { month: "long", timeZone: "UTC" });

/**
 * The value moment to thank the user for now, or null. Live trading only; one
 * card at a time; never on a losing day, never while live positions are open,
 * never within a month of the last card, and never after "Don't ask again".
 * A positive month comes back every month; the other moments show once each.
 */
export function dueMoment(s: Snapshot | null, state: SupportState, now = Date.now()): Moment | null {
  const exits = liveExits(s);
  if (!s || !exits || state.supporter || state.never || now < state.remindAfter) return null;
  if (s.daily_pnl != null && Number(s.daily_pnl) < 0) return null;
  if ((s.positions_total ?? s.positions?.length ?? 0) > 0) return null;
  const { month, pnl } = lastMonthPnl(s, now);
  if ((pnl ?? 0) > 0 && !state.shown.includes(`month:${month}`)) {
    const name = monthName(month);
    return { key: `month:${month}`, title: `A positive ${name}`,
             lead: `Your live trading with LatencyScalp closed ${name} positive.` };
  }
  const livePnl = Number(s.pnl_scopes?.live?.realized_exit_pnl ?? NaN);
  const positive = Number.isFinite(livePnl) && livePnl > 0;
  const reached = { positiveWeek: (lastWeekPnl(s, now) ?? 0) > 0 } as Record<FixedMoment, boolean>;
  for (const [key, count] of EXIT_MILESTONES) reached[key] = positive && exits >= count;
  const key = (Object.keys(FIXED) as FixedMoment[]).find((m) => reached[m] && !state.shown.includes(m));
  return key ? { key, title: FIXED[key].title, lead: FIXED[key].lead(exits) } : null;
}

/** A moment counts as shown once answered; an exit milestone also retires every smaller one. */
export function answered(state: SupportState, moment: string, now: number, never = false): SupportState {
  const reached = EXIT_MILESTONES.find(([key]) => key === moment);
  const retired = reached ? EXIT_MILESTONES.filter(([, count]) => count <= reached[1]).map(([key]) => key as string)
    : [moment];
  return { ...state, never: state.never || never, remindAfter: now + REMIND_DAYS * DAY_MS,
           shown: [...new Set([...state.shown, ...retired])] };
}

function SupportLinks({ onFollow }: { onFollow?: () => void }) {
  return (
    <div className="support-links">
      <a className="support-sponsor" href={SPONSOR_URL} target="_blank" rel="noopener noreferrer" onClick={onFollow}>
        <Heart size={16} /> Sponsor monthly on GitHub
      </a>
      <a className="support-coffee" href={COFFEE_URL} target="_blank" rel="noopener noreferrer" onClick={onFollow}>
        <Coffee size={16} /> Buy me a coffee
      </a>
    </div>
  );
}

const PITCH = "I build LatencyScalp on my own. Support pays for testing against the live APIs, new sports and fixes; it never buys trading advice or any promise of results.";

function CloseButton({ onClick }: { onClick: () => void }) {
  return (
    <button type="button" className="support-close" aria-label="Close" title="Close" onClick={onClick}>
      <X size={16} />
    </button>
  );
}

/** The sidebar's Support link opens this. */
export function SupportDialog({ onClose }: { onClose: () => void }) {
  const [state, setState] = useState(() => loadSupportState());
  const setSupporter = (supporter: boolean) => {
    const next = { ...state, supporter };
    saveSupportState(next);
    setState(next);
  };
  useEffect(() => {
    const close = (e: KeyboardEvent) => e.key === "Escape" && onClose();
    window.addEventListener("keydown", close);
    return () => window.removeEventListener("keydown", close);
  }, [onClose]);
  return (
    <div className="modal-backdrop centered" onClick={(e) => e.target === e.currentTarget && onClose()}>
      <section className="confirm-modal support-modal" role="dialog" aria-modal="true" aria-labelledby="support-title">
        <CloseButton onClick={onClose} />
        <h2 id="support-title">Support LatencyScalp</h2>
        {state.supporter ? (
          <>
            <p>Thank you for supporting LatencyScalp. The thank-you cards on Home stay hidden for you.</p>
            <SupportLinks />
            <button type="button" className="link-button support-supporter" onClick={() => setSupporter(false)}>
              I no longer sponsor or have a membership
            </button>
          </>
        ) : (
          <>
            <p>LatencyScalp is free and open source. {PITCH}</p>
            <SupportLinks />
            <small>Monthly sponsorship keeps it going; a one-time coffee is just as welcome. — Aditya</small>
            <button type="button" className="link-button support-supporter" onClick={() => setSupporter(true)}>
              I already sponsor monthly or have a membership
            </button>
          </>
        )}
      </section>
    </div>
  );
}

/** A thank-you on Home at a value moment of live trading (see dueMoment). */
export function SupportCard({ snapshot, now }: { snapshot: Snapshot | null; now?: number }) {
  const [state, setState] = useState(() => loadSupportState());
  const at = now ?? Date.now();
  const moment = dueMoment(snapshot, state, at);
  if (!moment) return null;
  const answer = (never = false) => {
    const next = answered(state, moment.key, at, never);
    saveSupportState(next);
    setState(next);
  };
  return (
    <section className="panel support-card" aria-label="Support LatencyScalp" data-moment={moment.key}>
      <CloseButton onClick={() => answer()} />
      <div>
        <h3>{moment.title}</h3>
        <p>{moment.lead} Thanks for using it. {PITCH}</p>
      </div>
      {/* Following a link answers the card too: it will not ask again for this moment. */}
      <SupportLinks onFollow={() => answer()} />
      <div className="support-dismiss">
        <button type="button" className="link-button" onClick={() => answer()}>
          Not now
        </button>
        <button type="button" className="link-button" onClick={() => answer(true)}>
          Don't ask again
        </button>
        <button type="button" className="link-button" onClick={() => {
          const next = { ...answered(state, moment.key, at), supporter: true };
          saveSupportState(next);
          setState(next);
        }}>
          I already sponsor or have a membership
        </button>
      </div>
    </section>
  );
}
