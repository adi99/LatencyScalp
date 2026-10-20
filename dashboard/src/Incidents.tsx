import React, {useEffect, useState} from "react";
import {apiFetch} from "./session";
type Observation = {venue: string; code: string; state: string; observed_at: string; effect: string};
type Incident = Observation & {id: number; time: string; recovery: string};
type Command = {id: string; action: string; mode: string; state: string; created_at: string; updated_at: string};
type Evidence = {current: Observation[]; events: Incident[]; retained_events: number; commands: Command[]};
const human = (s: string) => s.replaceAll('_', ' ');
export const commandEffect = (state: string) => state === 'completed' ? 'Completed action' : state === 'requested' ? 'Request acknowledged; queued, not completed' : state === 'running' ? 'Action in progress; not completed' : `${human(state)}; inspect Operations before retrying`;
export function Incidents() {
  const [data, setData] = useState<Evidence | null>(null), [error, setError] = useState(''), [venue, setVenue] = useState('all');
  const [downloadError, setDownloadError] = useState(''), [downloading, setDownloading] = useState(false);
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function load() {
      try {
        const response = await apiFetch('/api/incidents', {signal: controller.signal});
        if (!response.ok) throw Error('Incident history unavailable. Check the dashboard connection.');
        const result = await response.json();
        if (!controller.signal.aborted) {setData(result); setError('');}
      } catch (e) {if (!controller.signal.aborted) setError((e as Error).message);}
      finally {if (!controller.signal.aborted) timer = setTimeout(load, 5000);}
    }
    load();
    return () => {controller.abort(); clearTimeout(timer);};
  }, []);
  async function download() {
    setDownloading(true); setDownloadError('');
    try {
      const response = await apiFetch('/api/diagnostics');
      if (!response.ok) throw Error('Diagnostic download failed. Check your session and try again.');
      const url = URL.createObjectURL(await response.blob());
      const link = document.createElement('a'); link.href = url; link.download = 'latencyscalp-diagnostics.json';
      document.body.appendChild(link); link.click(); link.remove(); setTimeout(() => URL.revokeObjectURL(url), 1000);
    } catch(e) {setDownloadError((e as Error).message);} finally {setDownloading(false);}
  }
  const selected = (row: {venue: string}) => venue === 'all' || row.venue === venue || row.venue === 'engine';
  return <div className="incident-view">
    <section className="product-card"><h2>Incident timeline and recovery</h2>
      <p>Related observations appear together; their order does not prove causality. Timestamps show when this dashboard service observed each transition (sampled every 5 seconds), not the exact failure time. Collection continues while the service runs, even when the page is closed.</p>
      <label>Affected venue <select value={venue} onChange={e => setVenue(e.target.value)} aria-label="Incident venue"><option value="all">All venues</option><option value="kalshi">Kalshi + shared engine</option><option value="polymarket">Polymarket + shared engine</option></select></label>
      <button onClick={download} disabled={downloading}>{downloading ? 'Preparing diagnostics…' : 'Download redacted diagnostic bundle'}</button>
      <p>Includes structured incident logs, safe settings and revisions, and command states. Raw logs, credentials, account identifiers, balances, provider messages and file paths are excluded.</p>
      {(error || downloadError) && <p role="alert">{error || downloadError} Displayed observations may be stale.</p>}
    </section>
    <section className="product-card"><h2>Current effect</h2>
      {!data?.current.length && <p>No observations recorded yet. Recovery is unconfirmed.</p>}
      <div className="incident-grid">{data?.current.filter(selected).map(row => <article key={row.venue + row.code} className="incident-fact">
        <strong>{row.venue.toUpperCase()} · {human(row.code)}</strong><p>{row.state.toUpperCase()} · {row.effect}</p>
        <small>Last observed {row.observed_at}{Date.now() - Date.parse(row.observed_at) > 15000 ? ' · STALE — recovery unconfirmed' : ''}</small>
      </article>)}</div>
    </section>
    <section className="product-card"><h2>Recorded transitions</h2><p>Latest 200 of {data?.retained_events ?? 0} retained transitions, newest first. Up to 10,000 retained. Service downtime is not reconstructed.</p>
      <ol className="incident-timeline">{data?.events.filter(selected).map(row => <li key={row.id}><time>{row.time}</time><strong>{row.venue.toUpperCase()} · {human(row.code)} · {row.recovery}</strong><p>{row.effect}</p></li>)}</ol>
    </section>
    <section className="product-card"><h2>Requests versus completed actions</h2>
      <p>Acknowledgement means the request was received. Only a completed command confirms its action finished; it does not certify that trading readiness has recovered. Direct emergency requests outside supervisor history require checking engine state in Operations.</p>
      {!data?.commands.length && <p>No supervised commands recorded.</p>}
      {data?.commands.map(c => <article key={c.id} className="incident-fact"><strong>{human(c.action)} · {c.mode.toUpperCase()} · {commandEffect(c.state)}</strong><p>Requested {c.created_at} · Last state change {c.updated_at}</p><small>Command {c.id}</small></article>)}
    </section>
  </div>;
}
