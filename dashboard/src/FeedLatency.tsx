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
  betfair?: BetfairReport;
};

type BetfairReport = {
  sample_count: number;
  at_alert_count: number;
  later_count: number;
  not_usable_count: number;
  unknown_count: number;
  later_kalshi_gone_count: number;
  later_kalshi_unknown_count: number;
  median_later_delay_ms: number | null;
  recent: {
    client_order_id: string;
    ticker: string;
    result: "at_alert" | "later" | "not_usable" | "unknown";
    delay_ms: number | null;
    limit_cents: number;
    kalshi_ask_cents: number | null;
    kalshi_price_available: boolean | null;
  }[];
};

function frequency(count: number, total: number) {
  return total ? `${(100 * count / total).toFixed(1)}% (${count} of ${total})` : "Unavailable";
}

function BetfairTiming({ summary, hours, limit }: { summary: BetfairReport; hours: number; limit: number }) {
  const measured = summary.sample_count - summary.unknown_count;
  const knownLateBooks = summary.later_count - summary.later_kalshi_unknown_count;
  const timing = { at_alert: "At alert receipt", later: "Later", not_usable: "Unusable within 2 s", unknown: "Unknown" };
  return <section aria-label="Betfair timing on filled entries">
    <h4>Betfair timing on filled entries</h4>
    {!summary.sample_count ? <p>No filled entries with Betfair timing in this window.</p> : <>
      <p>{measured} of {summary.sample_count} entries measured in the last {hours} hours (up to {limit} entries). Later quotes are sampled within 2 seconds of the Pinnodds alert.</p>
      <dl className="feed-latency-summary">
        <div><dt>Usable at alert receipt</dt><dd>{frequency(summary.at_alert_count, measured)}</dd></div>
        <div><dt>First usable later</dt><dd>{frequency(summary.later_count, measured)}</dd></div>
        <div><dt>Unusable within 2 s</dt><dd>{frequency(summary.not_usable_count, measured)}</dd></div>
        <div><dt>Kalshi price gone when Betfair was late</dt><dd>{frequency(summary.later_kalshi_gone_count, knownLateBooks)}</dd></div>
        <div><dt>Late quotes with no usable Kalshi book</dt><dd>{summary.later_kalshi_unknown_count}</dd></div>
        <div><dt>Median delay when late</dt><dd>{summary.median_later_delay_ms == null ? "Unavailable" : `${Math.round(summary.median_later_delay_ms)} ms`}</dd></div>
      </dl>
      <div className="table-wrap">
        <table aria-label="Recent Betfair timing">
          <thead><tr><th scope="col">Market</th><th scope="col">Betfair</th><th scope="col">Order limit</th><th scope="col">Kalshi ask at comparison</th></tr></thead>
          <tbody>{summary.recent.map((sample) => <tr key={sample.client_order_id}>
            <td>{sample.ticker}</td>
            <td>{timing[sample.result]}{sample.result === "later" && sample.delay_ms != null && ` · ${Math.round(sample.delay_ms)} ms`}</td>
            <td>{sample.limit_cents}¢</td>
            <td>{sample.kalshi_ask_cents == null
              ? sample.kalshi_price_available === false ? "No ask" : "Unavailable"
              : `${sample.kalshi_ask_cents}¢${sample.kalshi_price_available === false ? " · Price gone" : ""}`}</td>
          </tr>)}</tbody>
        </table>
      </div>
    </>}
  </section>;
}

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
      {report.betfair && <BetfairTiming summary={report.betfair} hours={report.window_hours} limit={report.sample_limit} />}
    </>}
  </section>;
}
