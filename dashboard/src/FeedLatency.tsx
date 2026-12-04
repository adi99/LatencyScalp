import { useEffect, useState } from "react";
import { apiFetch } from "./session";

export type ObserverStatus = {
  state: "disabled" | "connecting" | "connected" | "retrying" | "stopped";
  reason?: string | null;
};

type Quote = { bid: number | null; ask: number | null };
type Receipt = {
  wall_time: number;
  kalshi_quotes?: Record<string, Quote | null>;
  teams?: { home?: string; away?: string };
};
type Comparison = {
  id: number;
  event_id: string;
  outcome: string;
  from_price: number;
  to_price: number;
  websocket_lead_ms: number;
  websocket: Receipt;
  sse: Receipt;
};
type Report = {
  ledger: "live" | "shadow";
  sample_count: number;
  window_hours: number;
  sample_limit: number;
  median_websocket_lead_ms: number | null;
  websocket_first_count: number;
  recent: Comparison[];
};

const statusLabels = {
  disabled: "Disabled",
  connecting: "Connecting",
  connected: "Connected",
  retrying: "Disconnected · reconnecting",
  stopped: "Stopped",
};

function leadText(lead: number) {
  if (lead === 0) return "Tied";
  const first = lead > 0 ? "WebSocket" : "SSE";
  const magnitude = Math.abs(lead);
  return `${first} first by ${magnitude < 0.1 ? "<0.1" : magnitude.toFixed(1)} ms`;
}

function Quotes({ quotes }: { quotes: NonNullable<Receipt["kalshi_quotes"]> }) {
  const keys = Object.keys(quotes);
  if (!keys.length) return <>Unavailable</>;
  const cents = (value: number | null, side: string) =>
    value == null ? `${side} unavailable` : `${value}¢ ${side}`;
  return <ul className="feed-latency-quotes">
    {keys.map((key) => {
      const quote = quotes[key];
      return <li key={key}>
        <span>{key.replace(/:(yes|no)$/, (_, side) => ` · ${side.toUpperCase()}`)}</span>
        {quote ? <span>{cents(quote.bid, "bid")} · {cents(quote.ask, "ask")}</span> : <span>Unavailable</span>}
      </li>;
    })}
  </ul>;
}

export function FeedLatency({ engineOnline, observer }: {
  engineOnline?: boolean; observer?: ObserverStatus | null;
}) {
  const [report, setReport] = useState<Report | null>(null);
  const [unavailable, setUnavailable] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function refresh() {
      try {
        const response = await apiFetch("/api/feed-latency", { signal: controller.signal });
        if (!response.ok) throw Error();
        const result: Report = await response.json();
        if (!controller.signal.aborted) {
          setReport(result);
          setUnavailable(false);
        }
      } catch {
        if (!controller.signal.aborted) {
          setReport(null);
          setUnavailable(true);
        }
      } finally {
        if (!controller.signal.aborted) timer = setTimeout(refresh, 10_000);
      }
    }
    void refresh();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, [engineOnline, observer?.state]);

  const connection = engineOnline === false ? "Observer offline"
    : observer ? statusLabels[observer.state] : "Status unavailable";

  return <section className="latency-gate feed-latency" aria-label="Feed latency">
    <h3>Feed latency</h3>
    <p><strong>{connection}</strong>{observer?.reason && engineOnline && ` · ${observer.reason}`}</p>
    {unavailable && <p role="status">Feed latency comparisons are unavailable.</p>}
    {!unavailable && !report && <p>Loading feed comparisons…</p>}
    {report && <>
      <p>{report.ledger === "shadow" ? "Paper ledger" : "Live ledger"} · Up to {report.sample_limit} matched drops from the last {report.window_hours} hours</p>
      {!report.sample_count ? <p>{observer?.state === "connected" && engineOnline
        ? "Waiting for matched drops." : "No matched drops in this window."}</p> : <>
        <dl className="feed-latency-summary">
          <div><dt>Matched drops</dt><dd>{report.sample_count}</dd></div>
          <div><dt>Median lead</dt><dd>{report.median_websocket_lead_ms === null ? "Unavailable" : leadText(report.median_websocket_lead_ms)}</dd></div>
          <div><dt>WebSocket first among matched drops</dt>
            <dd>{(100 * report.websocket_first_count / report.sample_count).toFixed(1)}% ({report.websocket_first_count} of {report.sample_count})</dd></div>
        </dl>
        <div className="table-wrap">
          <table aria-label="Recent Pinnodds feed comparisons">
            <thead><tr>
              <th scope="col">Matchup</th><th scope="col">Outcome and odds</th><th scope="col">Arrival lead</th>
              <th scope="col">Kalshi at WebSocket receipt</th><th scope="col">Kalshi at SSE receipt</th>
            </tr></thead>
            <tbody>{report.recent.map((pair) => {
              const { home, away } = pair.sse.teams ?? {};
              return <tr key={pair.id}>
                <td>{home && away ? `${away} at ${home}` : `Pinnacle #${pair.event_id}`}
                  <br /><small>{new Date(pair.sse.wall_time * 1000).toLocaleString()}</small></td>
                <td>{pair.outcome} · {pair.from_price} → {pair.to_price}</td>
                <td>{leadText(pair.websocket_lead_ms)}</td>
                <td><Quotes quotes={pair.websocket.kalshi_quotes ?? {}} /></td>
                <td><Quotes quotes={pair.sse.kalshi_quotes ?? {}} /></td>
              </tr>;
            })}</tbody>
          </table>
        </div>
      </>}
    </>}
  </section>;
}
