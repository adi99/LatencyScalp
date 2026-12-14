import { useEffect, useState } from "react";
import { modeLabel } from "./modes";
import { apiFetch } from "./session";
import { SignalTimeline, type Timeline } from "./SignalTimeline";
type Item = {id: string; kind: string; time: string; market: string; mode: string; decision: string; reason?: string};
type Fill = {id: string; order_id: string; action: string; time: string; quantity: string; price: string; fees: string; net_pnl: string | null; position_closed?: boolean};
type Detail = {id: string; ticker?: string; kind: string; alert_id?: string | null; stages: {label: string; time: number | string | null; note?: string | null}[];
  source_age_ms: number | null; source_age_note: string; fair_probability: number | null; decision_book: {bid?: number; ask?: number};
  execution_values: {order_id?: string; expected_net_dollars?: number; conditional_net_dollars?: number; net_per_share?: number | null; calibration?: string}[];
  minimum_execution_value_per_contract?: number | null; execution_value_failure?: string | null;
  reasons: string[]; orderbook_validation_reason?: string | null; price_verification_failure?: string | null;
  orders: {id: string; action: string; status: string; quantity: string; filled_quantity: string; price: string}[];
  fills: Fill[]; timing: Record<string, {p50: number | null; samples: number}> | null;
  outcomes: {client_order_id: string; outcome: string; fills: {fill_id: string; local_outcome: string}[]}[];
  incomplete: boolean; realized_pnl: string | null; exit_link_note: string; timeline?: Timeline | null};
const stamp = (value: number | string | null) => value == null ? "Not recorded" : new Date(typeof value === "number" ? value * 1000 : value).toLocaleString();
const dollars = (value: number | string | null | undefined) => value == null ? "Unavailable" : `$${Number(value).toFixed(2)}`;
const centsPerContract = (value: number) => `${(value * 100).toFixed(3)}¢ per contract`;
const millis = (value: number | null | undefined) => value == null ? "Unavailable" : `${value.toFixed(1)} ms`;
const anchor = (id: string) => `evidence-${encodeURIComponent(id)}`;
export function Opportunities() {
  const [mode, setMode] = useState("all"), [offset, setOffset] = useState(0);
  const [start, setStart] = useState(new Date(Date.now() - 29 * 86400000).toISOString().slice(0, 10));
  const [end, setEnd] = useState(new Date().toISOString().slice(0, 10));
  const [sport, setSport] = useState("");
  const [items, setItems] = useState<Item[]>([]), [more, setMore] = useState(false), [note, setNote] = useState("");
  const [ledger, setLedger] = useState<string | undefined>();
  const [selected, setSelected] = useState<string | null>(null), [detail, setDetail] = useState<Detail | null>(null);
  const [error, setError] = useState(""), [detailError, setDetailError] = useState(""), [refresh, setRefresh] = useState(0), [loading, setLoading] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    setLoading(true); setError(""); setItems([]); setSelected(null); setDetail(null);
    apiFetch(`/api/opportunities?${new URLSearchParams({start, end, mode, sport, offset: String(offset)})}`, {signal: controller.signal})
      .then(async r => {if (!r.ok) throw Error(await r.text()); return r.json();})
      .then(data => {if (!controller.signal.aborted) {setItems(data.items); setMore(data.has_more); setNote(data.note); setLedger(data.ledger);}})
      .catch(e => {if (!controller.signal.aborted) setError(e.message);})
      .finally(() => {if (!controller.signal.aborted) setLoading(false);});
    return () => controller.abort();
  }, [start, end, mode, sport, offset, refresh]);
  useEffect(() => {
    setDetail(null); setDetailError("");
    if (!selected) return;
    const controller = new AbortController();
    const params = new URLSearchParams({id: selected});
    if (ledger) params.set("ledger", ledger);
    apiFetch(`/api/opportunities?${params}`, {signal: controller.signal})
      .then(async r => {if (!r.ok) throw Error(await r.text()); return r.json();})
      .then(data => {if (!controller.signal.aborted) setDetail(data);})
      .catch(e => {if (!controller.signal.aborted) setDetailError(e.message);});
    return () => controller.abort();
  }, [selected, ledger]);
  function filter(set: (s: string) => void, value: string) {set(value); setOffset(0);}
  return <div className="opportunities">
    <section className="product-card">
      <h2>Opportunity to fill</h2><p>Recorded signal and evaluation evidence. Missing stages are not inferred. Refresh to load new records.</p>
      <div className="evidence-filters">
        <label>Start (UTC)<input type="date" value={start} onChange={e => filter(setStart, e.target.value)} /></label>
        <label>End (UTC)<input type="date" value={end} onChange={e => filter(setEnd, e.target.value)} /></label>
        <label>Mode<select value={mode} onChange={e => filter(setMode, e.target.value)}>{['all', 'shadow', 'live', 'replay', 'unknown'].map(v => <option key={v} value={v}>{v === 'all' ? 'All modes' : modeLabel(v)}</option>)}</select></label>
        <label>Sport<input value={sport} onChange={e => filter(setSport, e.target.value)} placeholder="All sports" /></label>
        <button onClick={() => setRefresh(v => v + 1)}>Refresh evidence</button>
      </div>
      <p>{note}</p>{error && <p role="alert">{error}</p>}
      {loading ? <p>Loading evidence…</p> : <div className="table-wrap"><table><thead><tr><th>Recorded at</th><th>Market</th><th>Mode</th><th>Record / decision</th><th>Reason</th><th /></tr></thead><tbody>
        {items.map(item => <tr key={item.id}><td>{stamp(item.time)}</td><td>{item.market}</td><td>{modeLabel(item.mode)}</td><td>{item.kind} · {item.decision}</td><td>{item.reason || "Not recorded"}</td><td><button onClick={() => setSelected(item.id)}>Inspect evidence</button></td></tr>)}
      </tbody></table></div>}
      {!loading && !error && !items.length && <p>No recorded evidence in this range. Early rejected evaluations require event capture.</p>}
      <div className="product-actions"><button disabled={!offset || loading} onClick={() => setOffset(v => Math.max(0, v - 25))}>Previous signals</button><span>Page {offset / 25 + 1}</span><button disabled={!more || loading || !!error} onClick={() => setOffset(v => v + 25)}>Next signals</button></div>
    </section>
    {selected && <section className="product-card" aria-label="Opportunity evidence">
      <h2>Signal progression</h2><p className="evidence-id">{selected}</p>
      {detailError && <p role="alert">{detailError}</p>}
      {!detail && !detailError && <p>Loading signal details…</p>}
      {detail && <>
        {detail.alert_id && <p className="evidence-id">Pinnodds alert {detail.alert_id}</p>}
        <ol className="signal-stages">{detail.stages.map(stage => <li key={stage.label} className={stage.time == null ? "missing-stage" : "recorded-stage"}><strong>{stage.label}</strong><span>{stage.time == null && stage.note ? stage.note : stamp(stage.time)}</span></li>)}</ol>
        {detail.kind === "signal" && <>
          <h3>Timeline</h3>
          <p>Pinnacle's move, the bot's stages and Kalshi's best bid and ask on one axis (logarithmic: early milliseconds stay readable). If the ask rose to fair value before the order was sent, the race was lost; if it never moved, the edge was never there.</p>
          <SignalTimeline timeline={detail.timeline} />
        </>}
        {detail.incomplete && <p className="notice warning">Timing evidence is incomplete. Fill ordering may be uncertain.</p>}
        <div className="evidence-grid">
          <div><h3>Source age at receipt</h3><p>{millis(detail.source_age_ms)}</p><small>{detail.source_age_note}</small></div>
          <div><h3>Decision prices</h3><p>Fair probability: {detail.fair_probability == null ? "Unavailable" : `${(detail.fair_probability * 100).toFixed(2)}%`}</p><p>Bid / ask: {detail.decision_book.bid ?? "Unavailable"}¢ / {detail.decision_book.ask ?? "Unavailable"}¢</p></div>
          <div><h3>Expected profit after costs</h3>
            {!detail.execution_values.length && <p>{detail.execution_value_failure === 'estimate_unavailable' ? 'Execution value could not be calculated.' : 'Not recorded'}</p>}
            {detail.execution_values.map((v, i) => <p key={i}>Expected: {dollars(v.expected_net_dollars)} · Conditional on filling: {dollars(v.conditional_net_dollars)}
              {v.net_per_share != null && <><br />Modeled net if filled: {centsPerContract(v.net_per_share)}</>}
              <br /><small>{v.calibration || "Configured model assumptions"}{v.order_id && <> · <a href={`#${anchor(v.order_id)}`}>Linked order</a></>}</small></p>)}
            {detail.minimum_execution_value_per_contract != null && <p>Minimum modeled net if filled: {centsPerContract(detail.minimum_execution_value_per_contract)}</p>}
          </div>
          <div><h3>Decision / rejection reasons</h3>{detail.reasons.length ? detail.reasons.map((r, i) => <p key={i}>{r}</p>) : <p>No reason recorded; absence is not evidence of acceptance.</p>}{detail.orderbook_validation_reason && <p>{detail.orderbook_validation_reason}</p>}{detail.price_verification_failure && <p>{detail.price_verification_failure.replaceAll('_', ' ')}</p>}</div>
          <div><h3>Gap and fill timing</h3><p>Alert → gap closed: {millis(detail.timing?.alert_to_gap_closed?.p50)}</p><p>Alert → first fill: {millis(detail.timing?.alert_to_first_fill?.p50)}</p><small>Local monotonic evidence. Across multiple orders, displayed durations are medians. Missing gap closure does not mean the gap stayed open.</small>{detail.outcomes.map(o => <p key={o.client_order_id}><a href={`#${anchor(o.client_order_id)}`}>{o.client_order_id}</a>: {o.outcome}</p>)}</div>
          <div><h3>Linked realized result</h3><p>{dollars(detail.realized_pnl)}</p><small>{detail.exit_link_note}</small></div>
        </div>
        <h3>Linked orders</h3>{!detail.orders.length && <p>No explicitly linked order recorded.</p>}
        <div className="table-wrap"><table><thead><tr><th>Order ID</th><th>Action</th><th>Status</th><th>Requested / filled</th><th>Limit</th></tr></thead><tbody>{detail.orders.map(o => <tr id={anchor(o.id)} key={o.id}><td className="evidence-id">{o.id}</td><td>{o.action}</td><td>{o.status}</td><td>{o.quantity} / {o.filled_quantity}</td><td>{o.price}¢</td></tr>)}</tbody></table></div>
        <h3>Linked fills and exits</h3>{!detail.fills.length && <p>No explicitly linked fill recorded.</p>}
        <div className="table-wrap"><table><thead><tr><th>Fill ID / order</th><th>Action / closure</th><th>Ledger processed at</th><th>Quantity / price</th><th>Fee</th><th>Net P&L</th></tr></thead><tbody>{detail.fills.map(f => <tr key={f.id}><td className="evidence-id">{f.id}<br /><a href={`#${anchor(f.order_id)}`}>{f.order_id}</a></td><td>{f.action}{f.action === 'sell' ? f.position_closed === true ? ' / closed' : f.position_closed === false ? ' / partial exit' : ' / closure unknown' : ''}</td><td>{stamp(f.time)}</td><td>{f.quantity} / {f.price}¢</td><td>{dollars(f.fees)}</td><td>{dollars(f.net_pnl)}</td></tr>)}</tbody></table></div>
      </>}
    </section>}
  </div>;
}
