// @vitest-environment jsdom
import React from "react";
import { afterEach, describe, expect, it, vi } from "vitest";
import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { MatchReview, aliasPairs, type Candidate, type Rejection } from "../src/MatchReview";

afterEach(() => { cleanup(); vi.unstubAllGlobals(); });

const candidate: Candidate = { event_ticker: "KXCS2GAME-26NOV250530TLNIP", outcomes: ["Liquid", "NIP"], start_time_utc: "2026-11-25T10:30:00Z", start_time_exact: true };
const rejection: Rejection = { event_id: "7", sport: "esports_cs2", home: "Ninjas In Pyjamas", away: "Liquid",
  starts_utc: "2026-11-25T10:30:00Z", game_date_et: "2026-11-25", reason: "no_match", candidates: [candidate] };

function stub(routes: Record<string, (init?: RequestInit) => unknown>) {
  const calls: { url: string; init?: RequestInit }[] = [];
  vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => {
    calls.push({ url, init });
    const handler = Object.entries(routes).find(([path]) => url.startsWith(path))?.[1];
    return new Response(JSON.stringify(handler ? handler(init) : {}), { status: 200, headers: { "Content-Type": "application/json" } });
  }));
  return calls;
}

describe("match review", () => {
  it("pairs Pinnacle and Kalshi names and skips identical ones", () => {
    expect(aliasPairs(rejection, candidate, 1)).toEqual([["Ninjas In Pyjamas", "NIP"]]);
    expect(aliasPairs(rejection, candidate, 0)).toEqual([["Ninjas In Pyjamas", "Liquid"], ["Liquid", "NIP"]]);
  });

  it("lists a rejection with its Kalshi game and saves the chosen pairing", async () => {
    const calls = stub({
      "/api/match-review": () => ({ engine_online: true, rejections: [rejection], groups: [["Natus Vincere", "NAVI"]],
        error: null, path: "C:/bot/data/esports-team-aliases.json", engine_path: "data/esports-team-aliases.json" }),
      "/api/esports-aliases": () => ({ groups: [], message: "Saved. The engine re-matches esports games within seconds." }),
    });
    render(<MatchReview />);
    const review = await screen.findByRole("region", { name: "Esports match review" });
    expect(within(review).getByText("Ninjas In Pyjamas vs Liquid")).toBeTruthy();
    expect(within(review).getByText("Liquid vs NIP")).toBeTruthy();
    expect(screen.queryByText(/This page edits/)).toBeNull();  // same file as the engine
    fireEvent.click(within(review).getByRole("button", { name: /Same match: pair names/ }));
    fireEvent.change(within(review).getByLabelText("Kalshi name for Ninjas In Pyjamas"), { target: { value: "1" } });
    expect(within(review).getByText("Saves: Ninjas In Pyjamas = NIP")).toBeTruthy();
    fireEvent.click(within(review).getByRole("button", { name: "Save aliases" }));
    await screen.findByText(/re-matches esports games/);
    const post = calls.find(c => c.init?.method === "POST");
    expect(JSON.parse(String(post?.init?.body))).toEqual({ names: ["Ninjas In Pyjamas", "NIP"] });
    expect(screen.getByRole("region", { name: "Saved aliases" }).textContent).toContain("Natus Vincere = NAVI");
  });

  it("explains start-time rejections, an offline engine and a different alias file", async () => {
    stub({ "/api/match-review": () => ({ engine_online: false, groups: [], error: null, path: "C:/bot/data/a.json",
      engine_path: "other/b.json", rejections: [{ ...rejection, reason: "start_time_mismatch" }] }) });
    render(<MatchReview />);
    expect(await screen.findByText(/an alias will not help/)).toBeTruthy();
    expect(screen.queryByRole("button", { name: /pair names/ })).toBeNull();
    expect(screen.getByText(/engine is offline/)).toBeTruthy();
    expect(screen.getByText(/reads aliases from other\/b.json/)).toBeTruthy();
  });
});
