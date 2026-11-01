import React, {useEffect, useState} from "react";
import {apiFetch} from "./session";
type Observation = {venue: string; code: string; state: string; observed_at: string; effect: string};
type Incident = Observation & {id: number; time: string; recovery: string};
type Command = {id: string; action: string; mode: string; state: string; created_at: string; updated_at: string};
type Evidence = {current: Observation[]; events: Incident[]; retained_events: number; commands: Command[]};
const human = (s: string) => s.replaceAll('_', ' ');
const effectKey = (row: Observation) => `${row.venue}\u0000${row.code}`;
// Observed within the last 15 seconds (the monitor samples every 5): still
// happening, so it is kept. Older effects are marked STALE and can be removed.
const ONGOING_MS = 15000;
const ongoing = (row: Observation) => Date.now() - Date.parse(row.observed_at) <= ONGOING_MS;
type Kind = 'incident-effects' | 'incidents';
function toggle<T>(set: Set<T>, value: T) {
  const next = new Set(set);
  if (next.has(value)) next.delete(value); else next.add(value);
  return next;
}
export const commandEffect = (state: string) => state === 'completed' ? 'Completed action' : state === 'requested' ? 'Request acknowledged; queued, not completed' : state === 'running' ? 'Action in progress; not completed' : `${human(state)}; inspect Operations before retrying`;
export function Incidents() {
  const [data, setData] = useState<Evidence | null>(null), [error, setError] = useState(''), [venue, setVenue] = useState('all');
  const [downloadError, setDownloadError] = useState(''), [downloading, setDownloading] = useState(false);
  const [selectedEffects, setSelectedEffects] = useState<Set<string>>(new Set()),
    [selectedEvents, setSelectedEvents] = useState<Set<number>>(new Set()),
    [removing, setRemoving] = useState(false),
    [removeMessage, setRemoveMessage] = useState<Record<Kind, string>>({'incident-effects': '', incidents: ''});
  async function fetchIncidents(signal?: AbortSignal) {
    const response = await apiFetch('/api/incidents', {signal});
    if (!response.ok) throw Error('Incident history unavailable. Check the dashboard connection.');
    return response.json() as Promise<Evidence>;
  }
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function load() {
      try {
        const result = await fetchIncidents(controller.signal);
        if (!controller.signal.aborted) {setData(result); setError('');}
      } catch (e) {if (!controller.signal.aborted) setError((e as Error).message);}
      finally {if (!controller.signal.aborted) timer = setTimeout(load, 5000);}
    }
    load();
    return () => {controller.abort(); clearTimeout(timer);};
  }, []);
  async function remove(kind: Kind, ids: unknown[] | null) {
    const what = kind === 'incidents' ? 'recorded transition' : 'current effect';
    const count = ids ? ids.length : kind === 'incidents' ? data?.retained_events ?? 0 : staleEffects.length;
    const plural = count === 1 ? '' : 's';
    const scope = ids ? `${count} selected ${what}${plural}`
      : kind === 'incidents' ? `all ${count} ${what}${plural}, for every venue`
      : `all ${count} stale ${what}${plural}, for every venue`;
    const note = kind === 'incident-effects' ? ' Ongoing effects are kept.' : '';
    if (!count || !window.confirm(`Remove ${scope}? This cannot be undone.${note}`)) return;
    setRemoving(true);
    setRemoveMessage(m => ({...m, [kind]: ''}));
    try {
      const response = await apiFetch(`/api/history/${kind}/remove`, {
        method: 'POST', headers: {'Content-Type': 'application/json'},
        body: JSON.stringify(ids ? {ids} : {all: true}),
      });
      if (response.status === 428) throw Error('Not removed: the password was not confirmed.');
      if (!response.ok) throw Error((await response.text()) || 'Not removed.');
      const result = await response.json();
      setRemoveMessage(m => ({...m, [kind]: `Removed ${result.removed} ${what}${result.removed === 1 ? '' : 's'}.` +
        (result.kept ? ` ${result.kept} ongoing effect${result.kept === 1 ? ' was' : 's were'} kept.` : '')}));
      if (kind === 'incidents') setSelectedEvents(new Set()); else setSelectedEffects(new Set());
      setData(await fetchIncidents());
    } catch (e) {
      setRemoveMessage(m => ({...m, [kind]: (e as Error).message}));
    } finally {
      setRemoving(false);
    }
  }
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
  const staleEffects = (data?.current || []).filter(row => !ongoing(row));
  const selectedStale = staleEffects.filter(row => selectedEffects.has(effectKey(row)));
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
      <div className="incident-grid">{data?.current.filter(selected).map(row => <article key={effectKey(row)} className="incident-fact">
        <label className="incident-select">
          <input type="checkbox" disabled={removing || ongoing(row)}
            checked={!ongoing(row) && selectedEffects.has(effectKey(row))}
            title={ongoing(row) ? 'Ongoing: still observed, so it cannot be removed' : undefined}
            aria-label={`Select ${row.venue} ${human(row.code)}`}
            onChange={() => setSelectedEffects(set => toggle(set, effectKey(row)))} />
          <strong>{row.venue.toUpperCase()} · {human(row.code)}</strong>
        </label>
        <p>{row.state.toUpperCase()} · {row.effect}</p>
        <small>Last observed {row.observed_at}{Date.now() - Date.parse(row.observed_at) > 15000 ? ' · STALE — recovery unconfirmed' : ''}</small>
      </article>)}</div>
      <div className="product-actions">
        <button className="danger-button" disabled={removing || !selectedStale.length}
          onClick={() => remove('incident-effects', selectedStale.map(row => [row.venue, row.code]))}>
          Remove selected ({selectedStale.length})
        </button>
        <button disabled={removing || !staleEffects.length} onClick={() => remove('incident-effects', null)}>
          Remove all stale ({staleEffects.length})
        </button>
        <span className="product-help">Ongoing effects (observed in the last 15 seconds) cannot be removed.</span>
      </div>
      {removeMessage['incident-effects'] && <p role="status">{removeMessage['incident-effects']}</p>}
    </section>
    <section className="product-card"><h2>Recorded transitions</h2><p>Latest 200 of {data?.retained_events ?? 0} retained transitions, newest first. Up to 10,000 retained. Service downtime is not reconstructed.</p>
      <ol className="incident-timeline">{data?.events.filter(selected).map(row => <li key={row.id}>
        <label className="incident-select">
          <input type="checkbox" disabled={removing} checked={selectedEvents.has(row.id)}
            aria-label={`Select transition ${row.id}`}
            onChange={() => setSelectedEvents(set => toggle(set, row.id))} />
          <time>{row.time}</time>
        </label>
        <strong>{row.venue.toUpperCase()} · {human(row.code)} · {row.recovery}</strong><p>{row.effect}</p></li>)}</ol>
      <div className="product-actions">
        <button className="danger-button" disabled={removing || !selectedEvents.size}
          onClick={() => remove('incidents', [...selectedEvents])}>
          Remove selected ({selectedEvents.size})
        </button>
        <button disabled={removing || !data?.retained_events} onClick={() => remove('incidents', null)}>
          Remove all ({data?.retained_events ?? 0})
        </button>
      </div>
      {removeMessage.incidents && <p role="status">{removeMessage.incidents}</p>}
    </section>
    <section className="product-card"><h2>Requests versus completed actions</h2>
      <p>Acknowledgement means the request was received. Only a completed command confirms its action finished; it does not certify that trading readiness has recovered. Direct emergency requests outside supervisor history require checking engine state in Operations.</p>
      {!data?.commands.length && <p>No supervised commands recorded.</p>}
      {data?.commands.map(c => <article key={c.id} className="incident-fact"><strong>{human(c.action)} · {c.mode.toUpperCase()} · {commandEffect(c.state)}</strong><p>Requested {c.created_at} · Last state change {c.updated_at}</p><small>Command {c.id}</small></article>)}
    </section>
  </div>;
}
