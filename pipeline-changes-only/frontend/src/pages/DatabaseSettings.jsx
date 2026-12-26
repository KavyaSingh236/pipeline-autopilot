import { useEffect, useState, useCallback } from 'react';
import { Database, ShieldCheck, Loader2, PlugZap, CheckCircle2, Undo2 } from 'lucide-react';
import { getDatabaseSettings, testDatabase, saveDatabase, resetDatabase } from '@/lib/api';

const errText = (e) => e?.response?.data?.detail || e?.message || 'Something went wrong';

export default function DatabaseSettings() {
  const [status, setStatus] = useState(null);
  const [url, setUrl] = useState('');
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
    const d = await testDatabase(url.trim());
    setTables(d.tables);
    setChoice(d.tables[0] ? JSON.stringify([d.tables[0].schema,d.tables[0].table]) : '');
    setMessage(`Connected to ${d.connection.database} on ${d.connection.host}. ${d.tables.length} table(s) found.`);
  });

  const save = () => run('save', async () => {
    const {schema,table} = picked;
    await saveDatabase(url.trim(), schema, table);
    setUrl(''); setTables(null);
    setMessage('This tab now uses your database.');
    await load();
  });

  const reset = () => run('reset', async () => {
    await resetDatabase();
    setMessage('Switched back to the Google Trends demo.');
    await load();
  });

  const active = status?.active;
  const conn = status?.connection;
  const picked = tables?.find((t) => JSON.stringify([t.schema,t.table]) === choice);

  return (
    <div className="pa-reports">
      <div className="pa-heading"><div><span className="pa-eyebrow">DATA SOURCE</span><h1>Database Settings <span>✦</span></h1>
        <p>Switch the data source for this tab for 30 minutes. Other visitors keep their own settings.</p></div></div>

      {status?.error && <div className="pa-warning" role="alert">{status.error}</div>}
      {error && <div className="pa-warning pa-form-msg" role="alert">{error}</div>}
      {message && <div className="pa-success pa-form-ok" role="status">{message}</div>}

      <div className="pa-report-grid">
        <section className="pa-panel pa-report-card">
          <div className="pa-report-icon instant"><Database size={30} /></div>
          <h2>Current source</h2>
          {!status ? <p className="pa-muted">Loading…</p> : active ? (
            <>
              <p><strong>Session database</strong> · {conn?.database} on {conn?.host}</p>
              <p className="pa-muted">Table <code>{status.schema}.{status.table}</code> · read-only · expires in {Math.ceil(status.remaining / 60)} min.</p>
              {status.counts && <p className="pa-muted">Published rows: bronze {status.counts.bronze} · silver {status.counts.silver} · gold {status.counts.gold}</p>}
              {status.etl?.summary && <p className="pa-muted">AI ETL ({status.etl.mode}): {status.etl.summary}</p>}
              <button className="pa-refresh" disabled={!!busy} onClick={reset}>
                {busy === 'reset' ? <Loader2 size={16} className="pa-spin" /> : <Undo2 size={16} />} Switch back to Google Trends
              </button>
            </>
          ) : (
            <>
              <p><strong>Google Trends (BigQuery)</strong> · demo data</p>
              <p className="pa-muted">Your default source returns when the session expires.</p>
            </>
          )}
        </section>

        <section className="pa-panel pa-report-card">
          <div className="pa-report-icon weekly"><PlugZap size={30} /></div>
          <h2>Connect your Postgres database</h2>
          <p className="pa-muted">Use a read-only PostgreSQL account on Neon, Supabase, Amazon RDS, Render or an approved host. TLS is required.</p>
          <label className="pa-field"><span>Connection string</span>
            <input type="password" autoComplete="off" disabled={!!busy} placeholder="postgresql://user:password@host/database" value={url}
              onChange={(e) => { setUrl(e.target.value); setTables(null); }} /></label>
          <button className="pa-primary" disabled={!url.trim() || !!busy} onClick={test}>
            {busy === 'test' ? <Loader2 size={18} className="pa-spin" /> : <PlugZap size={18} />} {busy === 'test' ? 'Testing…' : 'Test connection'}
          </button>
          {tables && (
            tables.length === 0 ? <p className="pa-muted">No tables are visible to this user.</p> : (
              <>
                <label className="pa-field"><span>Table to monitor</span>
                  <select value={choice} onChange={(e) => setChoice(e.target.value)}>
                    {tables.map((t) => <option key={JSON.stringify([t.schema,t.table])} value={JSON.stringify([t.schema,t.table])}>{t.schema}.{t.table} ({t.columns.length} columns, ~{t.estimated_rows} rows)</option>)}
                  </select></label>
                {picked && <p className="pa-muted">Columns: {picked.columns.map((c) => c.name).join(', ')}</p>}
                <button className="pa-primary" disabled={!picked || !!busy} onClick={save}>
                  {busy === 'save' ? <Loader2 size={18} className="pa-spin" /> : <CheckCircle2 size={18} />} Use this database
                </button>
              </>
            )
          )}
        </section>
      </div>

      <div className="pa-panel pa-report-explainer"><ShieldCheck size={24} />
        <div><strong>How your data is handled.</strong>
          <p>The server encrypts the connection and a read-only sample for this session. It checks up to 100 rows and 16 columns, truncating each value to 200 characters. No sample is sent to an AI model. Use only data you can share with this service.</p></div></div>
    </div>
  );
}
