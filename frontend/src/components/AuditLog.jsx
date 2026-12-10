import { useState, useEffect } from "react";
import { useSearchParams } from "react-router-dom";
import { fmtTime } from "@/components/status";

const OUTCOME_COLOR = {
  recovery_failed: "#FF0055",
  contained: "#FFCC00",
  quarantined: "#FF0055",
  approved: "#00FF66",
  auto_fixed: "#00E5FF",
  manually_fixed: "#B388FF",
  rejected: "#FF0055",
  pending_approval: "#FFCC00",
};

const PIPE_LABEL = {
  trends_ingest: "Ingest",
  trends_validate: "Validate",
  trends_transform: "Transform",
};

export default function AuditLog({ rows }) {
  const [params, setParams] = useSearchParams();
  const [expanded, setExpanded] = useState(params.get("incident"));
  useEffect(() => { if (params.get("incident")) setExpanded(params.get("incident")); }, [params]);
  if (!rows?.length) {
    return (
      <div className="border border-white/10 bg-[#0A0A0A] p-12 text-center text-white/40 text-sm" data-testid="audit-empty">
        No audit records match the current filters.
      </div>
    );
  }
  return (
    <div className="border border-white/10 bg-[#0A0A0A] overflow-x-auto" data-testid="audit-table">
      <table className="w-full border-collapse text-left">
        <thead>
          <tr className="text-[9px] tracking-[0.2em] uppercase text-white/40">
            {["Timestamp", "Pipeline", "Error", "Fix Applied", "Recovery Mode", "Outcome"].map((h) => (
              <th key={h} className="px-4 py-3 border-b border-white/10 font-normal whitespace-nowrap">{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (<ReactRow key={r.id} r={r} expanded={expanded === String(r.id)} toggle={() => { const next = expanded === String(r.id) ? null : String(r.id); setExpanded(next); if (next) setParams({incident: next}); else setParams({}); }} />))}
        </tbody>
      </table>
    </div>
  );
}

function ReactRow({r,expanded,toggle}) {
 return <>
            <tr className="hover:bg-white/5 transition-colors" data-testid={`audit-row-${r.id}`}>
              <td className="px-4 py-3 border-b border-white/5 font-mono text-xs text-white/70 whitespace-nowrap">
                <button onClick={toggle} aria-expanded={expanded} className="text-[#00E5FF] hover:underline focus:outline-none focus:underline">{fmtTime(r.created_at)} {expanded ? "▴" : "▾"}</button>
              </td>
              <td className="px-4 py-3 border-b border-white/5 font-mono text-xs text-white/90 whitespace-nowrap">
                {PIPE_LABEL[r.pipeline_id] || r.pipeline_id}
              </td>
              <td className="px-4 py-3 border-b border-white/5">
                <span className="font-mono text-[10px] px-2 py-0.5 border border-white/20 text-white/70">
                  {r.error_type}
                </span>
                <div className="text-[10px] text-white/50 mt-1">{r.origin || "legacy/unknown"}</div>
              </td>
              <td className="px-4 py-3 border-b border-white/5 font-mono text-xs text-white/60 max-w-[280px]">
                {r.action ? (String(r.action).includes(' ') ? String(r.action) : String(r.action).replaceAll('_', ' ')) : (r.proposed_fix || 'Not recorded').slice(0, 120)}
                <div className="text-[10px] text-white/40 mt-1">Expand for full evidence</div>
              </td>
              <td className="px-4 py-3 border-b border-white/5 font-mono text-xs text-white/70 whitespace-nowrap">
                {r.approved_by || "Autonomous"}
              </td>
              <td className="px-4 py-3 border-b border-white/5 whitespace-nowrap">
                <span
                  className="font-mono text-[10px] tracking-[0.1em] uppercase px-2 py-1 border"
                  style={{
                    color: OUTCOME_COLOR[r.status] || "#fff",
                    borderColor: OUTCOME_COLOR[r.status] || "#fff",
                    background: `${OUTCOME_COLOR[r.status] || "#fff"}1a`,
                  }}
                >
                  {r.status}
                </span>
              </td>
            </tr>
            {expanded && <tr><td colSpan={6} className="px-6 py-5 bg-[#10151B] border-b border-[#00E5FF]/30">
              <div className="grid md:grid-cols-2 gap-5 text-xs font-mono break-words">
                {[["Error detected", r.description], ["Root cause", r.root_cause], ["Diagnosis source", r.model || "Not recorded"], ["Recommended fix", r.proposed_fix], ["Executed action", r.action], ["Recovery outcome", r.outcome], ["Validation evidence / error log", r.error_log], ["Downstream impact", r.downstream_impact], ["Affected rows", r.rows_affected]].filter(([,v]) => v !== null && v !== undefined && v !== "").map(([label,value]) => (
                  <div key={label}><div className="uppercase tracking-widest text-[10px] text-[#00E5FF]/70 mb-2">{label}</div><div className="text-white/75 whitespace-pre-wrap">{label === "Validation evidence / error log" ? <Evidence value={value}/> : String(value)}</div></div>
                ))}
              </div>
            </td></tr>}
 </>;
}

const LABEL_COLOR = { AGENT_FIXED: "#00E5FF", SAFETY_FALLBACK: "#FFCC00", UNVERIFIED: "#FF0055" };
const J = (v) => { try { const t = JSON.stringify(v); return t && t.length > 220 ? t.slice(0, 220) + "…" : t; } catch { return String(v); } };
const yn = (v) => (v === true ? "Yes" : v === false ? "No" : "Not checked");

function Section({ title, children }) {
  return <div><div className="uppercase tracking-widest text-[10px] text-[#00E5FF]/70 mb-1">{title}</div>{children}</div>;
}

function AgentBlock({ name, t }) {
  if (!t) return null;
  return <Section title={`${name} · ${t.engine === "langgraph" ? "LangGraph" : t.engine} · ${t.tool_calls} tool call(s) · stop: ${t.stop_reason}`}>
    {(t.steps || []).map((s, i) => <div key={i} className="border border-white/20 p-2 mb-1">
      <div>Step {s.step}: {s.hypothesis || "(no hypothesis returned)"}</div>
      {(s.calls || []).map((c, j) => <div key={j} className="text-white/60">→ {c.tool} {J(c.args)}{c.error ? ` — ${c.error}` : ""}</div>)}
    </div>)}
    {t.outcome && <div className="text-white/80">Submitted: {J(t.outcome)}</div>}
    {!t.outcome && <div className="text-white/50">No diagnosis or recovery summary was submitted ({t.stop_reason}).</div>}
  </Section>;
}

function AgentEvidence({ e }) {
  const trace = e.agent_trace || {};
  const tech = e.technologies || {};
  return <div className="space-y-3">
    <div>Outcome: <span style={{ color: LABEL_COLOR[e.recovery_label] || "#fff" }}>{e.recovery_label || "n/a"}</span> · Independent validation: {e.verified ? "Passed" : "Failed"} · Cause removed (next-batch dry run): {yn(e.root_cause_resolved)} · Isolated ETL: {e.etl ? e.etl.status : "not run"}</div>
    {e.ground_truth && <Section title="Fault actually executed (revealed after the incident; hidden from the agents)">
      <div>{e.ground_truth.mechanism} · stage {e.ground_truth.stage} · {J(e.ground_truth.params)}</div>
      {e.scoring && <div className="text-white/60">Diagnosis scored against it: stage {yn(e.scoring.stage_correct)} · affected columns named {yn(e.scoring.mechanism_mentioned)}</div>}
    </Section>}
    <AgentBlock name="Detective" t={trace.detective} />
    <AgentBlock name="Recovery" t={trace.recovery} />
    <Section title={`Tool calls (${(e.tool_trace || []).length})`}>
      {(e.tool_trace || []).map((t) => <div key={t.seq} className="border-b border-white/10 py-1">#{t.seq} {t.agent} → {t.tool} {J(t.args)} · {t.ok ? "ok" : "error"}{t.cached ? " · cached" : ""} · {t.duration_ms} ms{t.mutating && t.validator_passed !== undefined ? ` · validator ${t.validator_passed ? "passed" : "failed"}` : ""}</div>)}
    </Section>
    {e.validation && <Section title={`Validator verdict · ${(e.validation.engines || []).join(", ")}`}>
      <div>{e.validation.passed ? "All checks passed" : `${(e.validation.findings || []).length} check(s) failing`}{e.validation.dbt && (e.validation.dbt.available ? ` · dbt ${e.validation.dbt.passed ? "passed" : "failed"} (${(e.validation.dbt.results || []).length} models/tests)` : " · dbt unavailable")}</div>
      {(e.validation.findings || []).map((f, i) => <div key={i} className="text-white/60">✗ {f.layer}: {f.detail}</div>)}
    </Section>}
    {e.findings && <Section title="Alert that triggered the incident (first validation)">{e.findings.slice(0, 6).map((f, i) => <div key={i} className="text-white/60">• {f.layer}: {f.detail}</div>)}</Section>}
    <Section title="Technologies used in this flow">
      <div>LangGraph: {yn(tech.langgraph)} · DuckDB: {yn(tech.duckdb)} · Polars: {yn(tech.polars)} · Pandera: {yn(tech.pandera)} · dbt: {yn(tech.dbt)} · DSPy: {String(tech.dspy)}</div>
    </Section>
    {e.llm && <Section title="LLM usage"><div>{e.llm.calls} call(s), {e.llm.failures} failed · {(e.llm.models || []).join(", ") || "no model responded"}</div></Section>}
    <details><summary className="cursor-pointer">Full technical evidence</summary><pre className="whitespace-pre-wrap break-all">{JSON.stringify(e, null, 2)}</pre></details>
  </div>;
}

function Evidence({value}) {
  let e; try { e = typeof value === "string" ? JSON.parse(value) : value; } catch { return String(value); }
  if (e && (e.agent_trace || e.tool_trace)) return <AgentEvidence e={e} />;
  if (!e || !Array.isArray(e.attempts)) return typeof value === "string" ? value : JSON.stringify(value, null, 2);
  return <div className="space-y-3"><div>Simulation verification: {e.verified ? "Passed" : "Not verified"}</div>{e.etl && <div>Isolated ETL and final validation: {e.etl.status}{e.etl.counts && <pre>{JSON.stringify(e.etl.counts,null,2)}</pre>}</div>}{e.attempts.map((a,i) => <div key={i} className="border border-white/20 p-2"><div>Attempt {i+1}: {a.tool || "No tool executed"}</div><div>{a.explanation || a.error}</div><div>Schema: {String(a.validation_passed ?? "not checked")} · Exact match: {String(a.exact_match ?? "not checked")}</div></div>)}<details><summary className="cursor-pointer">Full technical evidence</summary><pre className="whitespace-pre-wrap break-all">{JSON.stringify(e,null,2)}</pre></details></div>;
}
