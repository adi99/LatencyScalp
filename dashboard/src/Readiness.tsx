import React from "react";
export type Evidence = {code: string; state: string; evidence_at: number | string | null;
  observed_at: number; detail: string; action: string; last_attempted_at?: number | null};
const stamp = (v: number | string | null | undefined) => v == null ? "Not reported" :
  new Date(typeof v === "number" ? v * 1000 : v).toLocaleString();
export function guidance(code: string): {priority: number; title: string; page: string; action?: string} {
  if (code === "engine" || code === "engine_evidence") return {priority: 0, title: "Engine evidence unavailable", page: "Operations"};
  if (/configuration/.test(code)) return {priority: 1, title: "Saved configuration", page: "Settings"};
  if (/provider_|credential|auth/.test(code)) return {priority: 2, title: "Provider connection or credentials", page: "Connections"};
  if (/reconciliation|unresolved|lease/.test(code)) return {priority: 3, title: "Account reconciliation", page: "Operations", action: "Wait for reconciliation to finish; investigate ledger/exchange discrepancies before resuming."};
  if (/disconnected|upstream|pinnodds_health/.test(code)) return {priority: 4, title: "Feed health", page: "Connections", action: "Check the provider connection and restore fresh feed evidence. A connected dashboard does not confirm a healthy feed."};
  if (/books/.test(code)) return {priority: 5, title: "Order-book freshness", page: "Operations", action: "Wait for validated venue snapshots after reconnecting. Affected markets remain blocked until their books are fresh."};
  if (/latency|execution_quality/.test(code)) return {priority: 6, title: "Execution and latency evidence", page: "Operations"};
  if (/trading_paused/.test(code)) return {priority: 7, title: "Entries paused", page: "Operations", action: "Review the other blockers, then use Resume in Operations. Existing exits and reconciliation continue."};
  if (/trading_exit_only/.test(code)) return {priority: 0, title: "Exit-only shutdown", page: "Operations", action: "Monitor remaining positions and uncertain orders until shutdown completes. Resume cannot override exit-only mode."};
  return {priority: 8, title: code.replaceAll("_", " "), page: "Operations"};
}
export function Readiness({rows, onNavigate}: {rows?: Evidence[]; onNavigate?: (page: string) => void}) {
  const ordered = [...(rows || [])].sort((a, b) =>
    Number(a.state === "healthy") - Number(b.state === "healthy") || guidance(a.code).priority - guidance(b.code).priority);
  const issues = ordered.filter(row => row.state !== "healthy");
  const renderRow = (row: Evidence) => {
    const guide = guidance(row.code);
    return <article className={`readiness-item ${row.state === "healthy" ? "" : "readiness-issue"}`} key={row.code}>
      <h3>{guide.title}</h3>
      <small>{row.code.replaceAll("_", " ")} · {row.state}</small>
      <p>{row.detail}</p>
      <p><strong>Next action:</strong> {row.code === "upstream_health" ? row.action : guide.action || row.action}</p>
      {onNavigate && row.state !== "healthy" && <button onClick={() => onNavigate(guide.page)}>Open {guide.page}</button>}
      <details><summary>Evidence timestamps</summary>
        <p>{row.code === "upstream_health" ? "Last successful check" : "Evidence timestamp"}: {stamp(row.evidence_at)}
          {row.code === "upstream_health" && <> · Last attempt: {stamp(row.last_attempted_at)}</>}</p>
        <p>Observed: {stamp(row.observed_at)}</p>
      </details>
    </article>;
  };
  return <section className="readiness-panel"><h2>Entry readiness and recovery</h2>
    <p>{issues.length} checks need attention. Unknown evidence is not a passing check. Some checks block only affected markets or live Start / Resume.</p>
    <p>Entry checks also run at order time. Recovery and exits continue while entries are blocked.</p>
    {!rows?.length && <p>No engine readiness evidence available.</p>}
    {issues.map(renderRow)}
    {ordered.some(row => row.state === "healthy") && <details><summary>Passed checks ({ordered.length - issues.length})</summary>{ordered.filter(row => row.state === "healthy").map(renderRow)}</details>}
  </section>;
}
