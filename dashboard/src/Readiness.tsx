import React from "react";
export type Evidence = {code: string; state: string; evidence_at: number | string | null;
  observed_at: number; detail: string; action: string; last_attempted_at?: number | null};
const stamp = (v: number | string | null | undefined) => v == null ? "Not reported" :
  new Date(typeof v === "number" ? v * 1000 : v).toLocaleString();
export function Readiness({rows}: {rows?: Evidence[]}) {
  return <section className="card"><h2>Entry readiness and recovery</h2>
    <p>Entry checks also run at order time. Recovery and exits continue while entries are blocked.</p>
    {!rows?.length && <p>No engine readiness evidence available.</p>}
    {rows?.map(row => <article key={row.code}>
      <h3>{row.code.replaceAll("_", " ")} · {row.state}</h3>
      <p>{row.detail}</p>
      <p>{row.code === "upstream_health" ? "Last successful check" : "Evidence timestamp"}: {stamp(row.evidence_at)}
      {row.code === "upstream_health" && <> · Last attempt: {stamp(row.last_attempted_at)}</>}</p>
      <p>Observed: {stamp(row.observed_at)} · {row.action}</p>
    </article>)}
  </section>;
}
