import React, {useEffect, useRef, useState} from "react";
import {apiFetch} from "./session";

type Target = {host: string; user: string; identity: string; known_hosts: string};
type Job = {id: string; action: string; state: string; created_at: number; message: string; target: Target; evidence: Record<string, unknown>};
type Release = {version: string; image: string; commit: string; published_at: string; migration_policy: string};
type Data = {jobs: Job[]; releases: Release[]; connections: Record<string, boolean>; ssh_available: boolean; catalog_error: string};
type Review = {review_token: string; target: Target; action: string; connections: string[]; fingerprints: string[]; effect: string; exposure: string; access: string; revision: number};
const initial: Target = {host: "", user: "root", identity: "", known_hosts: ""};

export function Deployment() {
  const [data, setData] = useState<Data | null>(null), [target, setTarget] = useState(initial);
  const [action, setAction] = useState("check"), [image, setImage] = useState(""), [venues, setVenues] = useState("kalshi");
  const [connections, setConnections] = useState<string[]>([]), [drain, setDrain] = useState(false);
  const [review, setReview] = useState<Review | null>(null), [error, setError] = useState(""), [busy, setBusy] = useState(false);
  const [confirmed, setConfirmed] = useState(false), [stale, setStale] = useState(false);
  const formKey = JSON.stringify({target, action, image, venues, connections, drain});
  const currentForm = useRef(formKey);
  currentForm.current = formKey;
  const reviewRequest = useRef(0);
  useEffect(() => () => {reviewRequest.current++;}, []);
  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function load() {
      try {
        const response = await apiFetch("/api/deployment", {signal: controller.signal});
        if (!response.ok) throw Error("Deployment history unavailable. Check your dashboard session.");
        const next = await response.json();
        if (!controller.signal.aborted) {setData(next); setStale(false);}
      } catch {if (!controller.signal.aborted) setStale(true);}
      finally {if (!controller.signal.aborted) timer = setTimeout(load, 3000);}
    }
    load();
    return () => {controller.abort(); clearTimeout(timer);};
  }, []);
  useEffect(() => {reviewRequest.current++; setReview(null); setConfirmed(false);}, [target, action, image, venues, connections, drain]);
  async function request(path: string, body: unknown) {
    const response = await apiFetch(path, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)});
    if (!response.ok) throw Error(await response.text());
    return response.json();
  }
  async function prepare() {
    setBusy(true); setError(""); setReview(null); setConfirmed(false);
    const sequence = ++reviewRequest.current, submittedForm = formKey;
    try {
      const next = await request("/api/deployment/review", {...target, action, image, venues, connections, drain});
      if (sequence === reviewRequest.current && submittedForm === currentForm.current) setReview(next);
    }
    catch (e) {setError((e as Error).message);}
    finally {setBusy(false);}
  }
  async function submit() {
    if (!review || !confirmed) return;
    setBusy(true); setError("");
    try {
      const job = await request("/api/deployment/jobs", {review_token: review.review_token});
      setData(old => old ? {...old, jobs: [job, ...old.jobs]} : old);
      setReview(null); setConfirmed(false);
    } catch (e) {setError((e as Error).message); setReview(null);}
    finally {setBusy(false);}
  }
  return <div className="deployment-view">
    <section className="product-card"><h2>VPS deployment</h2>
      <p>Deploy to an existing Ubuntu 24.04 server over SSH. The dashboard remains private through an SSH tunnel.
        Installation starts services in Shadow with the engine stopped. Start trading separately in Operations.</p>
      <p>First verify the server fingerprint with your VPS provider and add it to your local known_hosts file.
        SSH must work without a password prompt and the SSH user needs non-interactive sudo.</p>
      {stale && <p role="alert">History refresh failed. Displayed job states may be stale.</p>}
      {data && !data.ssh_available && <p role="alert">Install OpenSSH client and ssh-keygen on the dashboard host before deploying.</p>}
      {data?.catalog_error && <p role="alert">{data.catalog_error}</p>}
      <div className="deployment-fields">
        {(["host", "user", "identity", "known_hosts"] as const).map(key => <label key={key}>
          {{host: "Server hostname or IPv4", user: "SSH user", identity: "SSH private key — absolute local path", known_hosts: "Known hosts — absolute local path"}[key]}
          <input value={target[key]} onChange={e => setTarget({...target, [key]: e.target.value})} autoComplete="off" />
        </label>)}
        <label>Action<select value={action} onChange={e => setAction(e.target.value)}>
          <option value="check">Check server prerequisites</option><option value="install">Install</option>
          <option value="status">Check remote status / recover uncertain result</option>
          <option value="check-connections">Check saved venue connections</option>
          <option value="update">Update release</option><option value="backup">Create protected backup</option>
          <option value="rollback">Roll back to previous compatible image</option>
        </select></label>
        {["install", "update"].includes(action) && <label>Approved immutable release<select value={image} onChange={e => setImage(e.target.value)}>
          <option value="">Select a release</option>{data?.releases.map(r => <option key={r.image} value={r.image}>{r.version} · {r.commit.slice(0, 12)}</option>)}
        </select></label>}
      </div>
      {["install", "update"].includes(action) && <>
        {!data?.releases.length && <p>No approved releases. Run the VPS release workflow, then install its releases.json manifest on this dashboard host using VPS_RELEASE_CATALOG.</p>}
        {image && <p className="deployment-digest">{image}</p>}
        {data?.releases.filter(r => r.image === image).map(r => <p key={r.image}>Migration policy: {r.migration_policy}</p>)}
      </>}
      {action === "install" && <fieldset><legend>Initial Shadow configuration</legend>
        <label>Venues<select value={venues} onChange={e => setVenues(e.target.value)}>
          <option value="kalshi">Kalshi</option><option value="polymarket">Polymarket</option><option value="kalshi,polymarket">Both</option>
        </select></label>
        <p>Choose saved connections to copy through encrypted SSH. Saved strategy overrides are copied with file-backed secrets. No credentials are displayed in job history.</p>
        {Object.entries(data?.connections || {}).map(([name, saved]) => <label className="deployment-check" key={name}>
          <input type="checkbox" disabled={!saved} checked={connections.includes(name)} onChange={e => setConnections(e.target.checked ? [...connections, name] : connections.filter(n => n !== name))} />
          {name}{!saved && " — not saved"}
        </label>)}
        <p>After installation, run python scripts/vps.py set-admin with this server's SSH options.
          Enter the VPS login username and a password of at least 12 characters at the terminal.
          Only the password hash is transferred. Your desktop login is not copied to the VPS.</p>
        <p>Open the private tunnel, visit http://127.0.0.1:18080, and sign in with that username and password.
          Run set-admin again to reset a forgotten VPS password; existing VPS sessions will be signed out.</p>
      </fieldset>}
      {["update", "backup", "rollback"].includes(action) && <label className="deployment-check">
        <input type="checkbox" checked={drain} onChange={e => setDrain(e.target.checked)} />
        Allow controlled engine shutdown before maintenance. Active or uncertain work otherwise blocks the operation.
      </label>}
      <p>Updates and backups stop the services after the engine is confirmed stopped. Backups include credentials and remain protected on the VPS.
        Rollback checks schema compatibility and never replaces the current ledger with an older backup.</p>
      <button disabled={busy || !data?.ssh_available} onClick={prepare}>Review {action}</button>
      {error && <p role="alert">{error}</p>}
    </section>
    {review && <section className="product-card" aria-label="Deployment review"><h2>Confirm {review.action} on {review.target.host}</h2>
      <p>Trusted host fingerprints: {review.fingerprints.join(", ")}</p>
      <p>Saved settings revision: {review.revision}. Connections to transfer: {review.connections.join(", ") || "None"}.</p>
      <p>{review.effect}</p><p>{review.exposure}</p>
      <p>Private access command (run on this computer):</p><pre className="deployment-digest">{review.access}</pre>
      <label className="deployment-check"><input type="checkbox" checked={confirmed} onChange={e => setConfirmed(e.target.checked)} />
        I verified the host fingerprint and reviewed the action, credential transfer and shutdown behavior.
      </label>
      <button disabled={busy || !confirmed} onClick={submit}>Confirm and run {review.action}</button>
      <button disabled={busy} onClick={() => setReview(null)}>Cancel</button>
    </section>}
    <section className="product-card"><h2>Deployment history</h2>
      <p>Jobs continue when this page closes. After a dashboard restart or SSH interruption, check remote status before retrying.
        History shows sanitized evidence; accepted requests are separate from completed commands.</p>
      {!data?.jobs.length && <p>No deployment jobs recorded.</p>}
      {data?.jobs.map(job => <article className="deployment-job" key={job.id}>
        <h3>{job.action} · {job.target.host} · {job.state}</h3>
        <small>{new Date(job.created_at * 1000).toLocaleString()} · {job.id.slice(0, 12)}</small>
        <p>{job.message}</p>
        {Object.keys(job.evidence).length > 0 && <pre>{JSON.stringify(job.evidence, null, 2)}</pre>}
        <button onClick={() => {setTarget(job.target); setAction("status");}}>Use this server for status check</button>
      </article>)}
    </section>
  </div>;
}
