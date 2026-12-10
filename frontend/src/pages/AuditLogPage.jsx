import { useEffect, useState, useCallback } from "react";
import AuditLog from "@/components/AuditLog";
import { getAudit } from "@/lib/api";

export default function AuditLogPage({ lastEvent }) {
  const [rows, setRows] = useState([]);
  const [until, setUntil] = useState("");
  const [error, setError] = useState("");
  const [since, setSince] = useState("");

  const load = useCallback(async () => {
    const params = {};
    if (since && until && since > until) { setRows([]); setError("End date must be on or after start date."); return; }
    if (since) params.since = new Date(since + "T00:00:00").toISOString();
    if (until) { const end = new Date(until + "T00:00:00"); end.setDate(end.getDate()+1); params.until = end.toISOString(); }
    setError("");
    try {
      setRows(await getAudit(params));
    } catch (e) { setRows([]); setError("Unable to load audit records."); }
  }, [since, until]);

  useEffect(() => { load(); }, [load]);
  useEffect(() => { if (lastEvent) load(); }, [lastEvent, load]);

  return (
    <div className="pa-audit-dark">
      <div className="text-[10px] tracking-[0.3em] uppercase text-white/40 mb-3">Compliance Trail</div>
      <h1 className="font-display text-4xl sm:text-5xl tracking-tighter uppercase font-light leading-none mb-8">
        Audit Log
      </h1>

      <div className="flex flex-wrap gap-3 mb-6 border border-white/10 bg-[#0A0A0A] p-4">
        <div className="flex flex-col gap-1">
          <label className="text-[9px] tracking-[0.2em] uppercase text-white/40">From date</label>
          <input
            type="date"
            data-testid="filter-since"
            value={since}
            onChange={(e) => setSince(e.target.value)}
            className="bg-[#111111] border border-white/10 text-white font-mono text-xs px-3 py-2 focus:outline-none focus:border-[#00E5FF]/50"
          />
        </div>
        <div className="flex flex-col gap-1">
          <label className="text-[9px] tracking-[0.2em] uppercase text-white/40">To date</label>
          <input type="date" value={until} onChange={(e) => setUntil(e.target.value)} className="bg-[#111111] border border-white/10 text-white font-mono text-xs px-3 py-2" />
        </div>
        <div className="flex items-end">
          <button
            data-testid="clear-filters"
            onClick={() => { setUntil(""); setSince(""); }}
            className="px-4 py-2 border border-white/20 text-white/60 font-mono text-[10px] tracking-[0.15em] uppercase hover:border-white/50 hover:text-white transition-colors"
          >
            Clear
          </button>
        </div>
        <div className="flex items-end ml-auto">
          <span className="font-mono text-xs text-white/40" data-testid="audit-count">{rows.length} records (latest 500 max)</span>
        </div>
      </div>

      {error && <p role="alert" className="text-red-400 mb-4">{error}</p>}
      <AuditLog rows={rows} />
    </div>
  );
}
