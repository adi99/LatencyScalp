import { useCallback, useEffect, useState } from "react";
import { apiFetch } from "./session";

export type Candidate = { event_ticker: string; outcomes: string[]; start_time_utc: string | null; start_time_exact: boolean };
export type Rejection = {
  event_id: string; sport: string; home: string; away: string; starts_utc: string | null;
  game_date_et: string; reason: string; candidates: Candidate[];
};
type Review = {
  engine_online: boolean; rejections: Rejection[]; groups: string[][]; error: string | null;
  path: string; engine_path: string | null;
};

const REASONS: Record<string, string> = {
  no_match: "Team names did not match any Kalshi game",
  side_assignment: "A Kalshi game matched, but the two teams could not be told apart",
  start_time_mismatch: "The teams matched a Kalshi game more than 90 minutes from Pinnacle's start; an alias will not help",
};
const TITLES: Record<string, string> = {
  esports_cs2: "CS2", esports_dota2: "Dota 2", esports_lol: "League of Legends", esports_valorant: "Valorant",
};
const when = (iso: string | null) => (iso ? new Date(iso).toLocaleString([], { month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" }) : "Start unknown");
const same = (a: string, b: string) => a.trim().toLowerCase() === b.trim().toLowerCase();

/** The name pairs to save when Pinnacle's home team is Kalshi outcome ``homeIndex``. Identical names need no alias. */
export function aliasPairs(rejection: Rejection, candidate: Candidate, homeIndex: number): [string, string][] {
  const home = candidate.outcomes[homeIndex], away = candidate.outcomes[1 - homeIndex];
  return ([[rejection.home, home], [rejection.away, away]] as [string, string][]).filter(([a, b]) => !same(a, b));
}

export function MatchReview() {
  const [review, setReview] = useState<Review | null>(null);
  const [error, setError] = useState("");
  const [message, setMessage] = useState("");
  const [pairing, setPairing] = useState<{ event: string; ticker: string; home: number } | null>(null);
  const [busy, setBusy] = useState(false);

  const load = useCallback(() => {
    setError("");
    apiFetch("/api/match-review")
      .then(async r => { if (!r.ok) throw Error(await r.text()); return r.json(); })
      .then(setReview)
      .catch(e => setError(e.message));
  }, []);
  useEffect(load, [load]);

  async function change(method: "POST" | "DELETE", payload: object) {
    const response = await apiFetch("/api/esports-aliases", {
      method, headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload),
    });
    if (response.status === 428) throw Error("Not saved: the password was not confirmed.");
    if (!response.ok) throw Error(await response.text());
    return response.json();
  }

  async function save(rejection: Rejection, candidate: Candidate, homeIndex: number) {
    setBusy(true); setMessage(""); setError("");
    try {
      const pairs = aliasPairs(rejection, candidate, homeIndex);
      let last = "No alias needed: the names are already identical.";
      for (const names of pairs) {
        try {
          last = (await change("POST", { names })).message;
        } catch (e) {
          // A pair that already matches after normalization needs no alias.
          if (!(e instanceof Error) || !e.message.includes("already match")) throw e;
        }
      }
      setMessage(last); setPairing(null); load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  async function remove(group: string[]) {
    if (!window.confirm(`Remove the alias ${group.join(" = ")}? Games matched through it are matched again without it.`)) return;
    setBusy(true); setMessage(""); setError("");
    try {
      setMessage((await change("DELETE", { group })).message); load();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  return <div className="match-review">
    <section className="product-card" aria-label="Esports match review">
      <h2>Esports match review</h2>
      <p>
        Esports games Pinnacle priced but the bot could not match to a Kalshi game, newest first, with the Kalshi games
        they were compared with. When a Kalshi game is the same match under different team names, pair the names to save
        an alias. The engine re-reads the alias file within seconds and matches the game again; no restart is needed.
        <strong> Check both names are the same squad:</strong> an alias joining two different teams would trade the wrong one.
      </p>
      {error && <p role="alert" className="notice warning">{error}</p>}
      {message && <p role="status" className="notice">{message}</p>}
      {!review ? !error && <p>Loading…</p> : <>
        {review.error && <p className="notice warning">{review.error}</p>}
        {!review.engine_online && <p className="notice warning">The engine is offline. Rejections appear while it runs; saved aliases still apply at its next start.</p>}
        {review.engine_path && !review.path.replace(/\\/g, "/").endsWith(review.engine_path.replace(/\\/g, "/").replace(/^\.\//, "")) &&
          <p className="notice warning">The engine reads aliases from {review.engine_path}, but this page edits {review.path}. Set ESPORTS_TEAM_ALIASES_FILE the same for both.</p>}
        {review.engine_online && !review.rejections.length && <p>No esports rejections to review. With esports monitored, rejected games appear here as Pinnacle alerts arrive.</p>}
        {review.rejections.map(r => <article key={r.event_id} className="review-item">
          <header>
            <strong>{r.home} vs {r.away}</strong>
            <span className="badge">{TITLES[r.sport] ?? r.sport}</span>
            <span className="muted">{when(r.starts_utc)}</span>
          </header>
          <p className="muted">{REASONS[r.reason] ?? r.reason.replaceAll("_", " ")}</p>
          {!r.candidates.length ? <p>Kalshi lists no {TITLES[r.sport] ?? "esports"} games on this date, so an alias cannot help.</p>
            : <ul className="review-candidates">{r.candidates.map(c => {
              const open = pairing?.event === r.event_id && pairing.ticker === c.event_ticker;
              return <li key={c.event_ticker}>
                <div className="review-candidate">
                  <span>Kalshi: <strong>{c.outcomes.join(" vs ")}</strong> <span className="muted">· {when(c.start_time_utc)}{c.start_time_exact ? "" : " (estimated)"}</span></span>
                  {r.reason !== "start_time_mismatch" && !open &&
                    <button onClick={() => setPairing({ event: r.event_id, ticker: c.event_ticker, home: 0 })}>Same match: pair names</button>}
                </div>
                {open && pairing && <div className="review-pairing">
                  <label>Pinnacle's <strong>{r.home}</strong> is Kalshi's
                    <select aria-label={`Kalshi name for ${r.home}`} value={pairing.home}
                      onChange={e => setPairing({ ...pairing, home: Number(e.target.value) })}>
                      {c.outcomes.map((name, i) => <option key={name} value={i}>{name}</option>)}
                    </select>
                  </label>
                  <p>and Pinnacle's <strong>{r.away}</strong> is Kalshi's <strong>{c.outcomes[1 - pairing.home]}</strong>.</p>
                  <p className="muted">Saves: {aliasPairs(r, c, pairing.home).map(p => p.join(" = ")).join("; ") || "nothing (names already identical)"}</p>
                  <div className="product-actions">
                    <button disabled={busy} onClick={() => save(r, c, pairing.home)}>Save aliases</button>
                    <button disabled={busy} onClick={() => setPairing(null)}>Cancel</button>
                  </div>
                </div>}
              </li>;
            })}</ul>}
        </article>)}
      </>}
    </section>
    {review && <section className="product-card" aria-label="Saved aliases">
      <h2>Saved aliases</h2>
      <p>Each group is one team under different names. File: <code>{review.path}</code></p>
      {!review.groups.length ? <p>No aliases saved.</p> :
        <ul className="alias-groups">{review.groups.map(group => <li key={group.join("|")}>
          <span>{group.join(" = ")}</span>
          <button disabled={busy} onClick={() => remove(group)}>Remove</button>
        </li>)}</ul>}
    </section>}
  </div>;
}
