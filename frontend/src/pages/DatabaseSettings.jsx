import { useEffect, useState, useCallback } from 'react';
import { Database, ShieldCheck, Loader2, PlugZap, CheckCircle2, Undo2, Lock } from 'lucide-react';
import { getDatabaseSettings, testDatabase, saveDatabase, resetDatabase } from '@/lib/api';

const errText = (e) => e?.response?.data?.detail || e?.message || 'Something went wrong';

export default function DatabaseSettings() {
  const [status, setStatus] = useState(null);
  const [url, setUrl] = useState('');
  const [passcode, setPasscode] = useState('');
  const [tables, setTables] = useState(null);
  const [choice, setChoice] = useState('');
  const [busy, setBusy] = useState('');
  const [error, setError] = useState('');
  const [message, setMessage] = useState('');

  const load = useCallback(() => getDatabaseSettings().then(setStatus).catch((e) => setError(errText(e))), []);
  useEffect(() => { load(); const t = setInterval(load, 15000); return () => clearInterval(t); }, [load]);

  const run = async (name, fn) => {
    setBusy(name); setError(''); setMessage('');
    try { await fn(); } catch (e) { setError(errText(e)); } finally { setBusy(''); }
  };

  const test = () => run('test', async () => {
    const d = await testDatabase(url.trim(), passcode);
    setTables(d.tables);
    setChoice(d.tables[0] ? `${d.tables[0].schema}.${d.tables[0].table}` : '');
    setMessage(`Connected to ${d.connection.database} on ${d.connection.host}. ${d.tables.length} table(s) found.`);
  });

  const save = () => run('save', async () => {
    const [schema, ...rest] = choice.split('.');
    await saveDatabase(url.trim(), schema, rest.join('.'), passcode);
    setUrl(''); setPasscode(''); setTables(null);
    setMessage('Done. The pipeline now monitors your database (read-only). The first results appear within a minute.');
    await load();
  });

  const reset = () => run('reset', async () => {
    await resetDatabase(passcode);
    setPasscode('');
    setMessage('Switched back to the Google Trends demo.');
    await load();
  });

  const active = status?.active;
  const conn = status?.connection;
  const picked = tables?.find((t) => `${t.schema}.${t.table}` === choice);
  const locked = status && !status.passcode_configured;

  return (
    <div className="pa-reports">
      <div className="pa-heading"><div><span className="pa-eyebrow">DATA SOURCE</span><h1>Database Settings <span>✦</span></h1>
        <p>Choose which database the pipeline monitors. Changes need the company password.</p></div></div>

      {error && <div className="pa-warning pa-form-msg" role="alert">{error}</div>}
      {message && <div className="pa-success pa-form-ok" role="status">{message}</div>}
      {locked && <div className="pa-warning pa-form-msg" role="alert">The company password is not set on the server yet. Set <code>SETTINGS_PASSCODE</code> (and <code>SETTINGS_SECRET</code>) in the backend environment to enable changes.</div>}

      <div className="pa-report-grid">
        <section className="pa-panel pa-report-card">
          <div className="pa-report-icon instant"><Database size={30} /></div>
          <h2>Current source</h2>
          {!status ? <p className="pa-muted">Loading…</p> : active ? (
            <>
              <p><strong>Company database</strong> · {conn?.database} on {conn?.host}</p>
              <p className="pa-muted">Table <code>{status.schema}.{status.table}</code> · read-only · fault simulation is off, only real problems are handled.</p>
              {status.counts && <p className="pa-muted">Published rows: bronze {status.counts.bronze} · silver {status.counts.silver} · gold {status.counts.gold}</p>}
              {status.etl?.summary && <p className="pa-muted">AI ETL ({status.etl.mode}): {status.etl.summary}</p>}
              <label className="pa-field"><span>Company password</span>
                <input type="password" autoComplete="off" value={passcode} onChange={(e) => setPasscode(e.target.value)} /></label>
              <button className="pa-refresh" disabled={!passcode || !!busy || locked} onClick={reset}>
                {busy === 'reset' ? <Loader2 size={16} className="pa-spin" /> : <Undo2 size={16} />} Switch back to Google Trends
              </button>
            </>
          ) : (
            <>
              <p><strong>Google Trends (BigQuery)</strong> · demo data</p>
              <p className="pa-muted">The default source. Fault simulation is on, so you can watch the AI agents detect and repair problems.</p>
            </>
          )}
        </section>

        <section className="pa-panel pa-report-card">
          <div className="pa-report-icon weekly"><PlugZap size={30} /></div>
          <h2>Connect your Postgres database</h2>
          <p className="pa-muted">Works with Neon, Supabase, RDS or any Postgres connection string. The pipeline only reads from it.</p>
          <label className="pa-field"><span>Connection string</span>
            <input type="password" autoComplete="off" placeholder="postgresql://user:password@host/database" value={url}
              onChange={(e) => { setUrl(e.target.value); setTables(null); }} /></label>
          <label className="pa-field"><span><Lock size={12} /> Company password</span>
            <input type="password" autoComplete="off" value={passcode} onChange={(e) => setPasscode(e.target.value)} /></label>
          <button className="pa-primary" disabled={!url.trim() || !passcode || !!busy || locked} onClick={test}>
            {busy === 'test' ? <Loader2 size={18} className="pa-spin" /> : <PlugZap size={18} />} {busy === 'test' ? 'Testing…' : 'Test connection'}
          </button>
          {tables && (
            tables.length === 0 ? <p className="pa-muted">No tables are visible to this user.</p> : (
              <>
                <label className="pa-field"><span>Table to monitor</span>
                  <select value={choice} onChange={(e) => setChoice(e.target.value)}>
                    {tables.map((t) => <option key={`${t.schema}.${t.table}`} value={`${t.schema}.${t.table}`}>{t.schema}.{t.table} ({t.columns.length} columns, ~{t.estimated_rows} rows)</option>)}
                  </select></label>
                {picked && <p className="pa-muted">Columns: {picked.columns.map((c) => c.name).join(', ')}</p>}
                <button className="pa-primary" disabled={!choice || !!busy} onClick={save}>
                  {busy === 'save' ? <Loader2 size={18} className="pa-spin" /> : <CheckCircle2 size={18} />} Use this database
                </button>
              </>
            )
          )}
        </section>
      </div>

      <div className="pa-panel pa-report-explainer"><ShieldCheck size={24} />
        <div><strong>How your data is handled.</strong>
          <p>The connection string is encrypted before it is stored and is never shown again, logged or sent to an AI model. The database is opened read-only, so nothing in it can be changed. The pipeline copies a bounded sample into its own bronze, silver and gold layers. When a real problem is found, an AI engineer sees column statistics and a few example values from the affected columns only, and any fix is validated before it is published. If it cannot be fixed safely, the batch is held back and the last good data stays in place.</p></div></div>
    </div>
  );
}
