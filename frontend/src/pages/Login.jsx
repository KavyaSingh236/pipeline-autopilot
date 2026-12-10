import { useState } from 'react';
import { Activity, Eye, EyeOff, Loader2, LogIn, Lock, Mail, ShieldCheck } from 'lucide-react';
import { login } from '@/lib/auth';

export default function Login({ onLogin }) {
  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [show, setShow] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState('');

  const submit = async (e) => {
    e.preventDefault();
    setBusy(true);
    setError('');
    try {
      const data = await login(email, password);
      onLogin(data.email);
    } catch (err) {
      setError(err.message || 'Sign-in failed');
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="lg-page">
      <aside className="lg-hero">
        <span className="lg-blob lg-b1" /><span className="lg-blob lg-b2" />
        <div className="lg-hero-in">
          <div className="lg-logo"><div className="lg-logo-ic"><Activity size={24} /></div><b>Pipeline Autopilot</b></div>
          <h2>Pipelines that<br /><em>heal themselves.</em></h2>
          <p>Autonomous ETL monitoring and recovery</p>
        </div>
      </aside>

      <main className="lg-side">
        <form className="lg-card" onSubmit={submit}>
          <div className="lg-mini"><div className="lg-logo-ic"><Activity size={22} /></div><b>Pipeline Autopilot</b></div>
          <h1>Welcome back</h1>
          <p className="lg-sub">Sign in to your control tower.</p>
          {error && <div className="lg-error" role="alert">{error}</div>}
          <label className="lg-field"><span>E-mail</span>
            <div className="lg-input"><Mail size={17} />
              <input type="email" autoComplete="username" placeholder="you@company.com" value={email}
                onChange={(e) => setEmail(e.target.value)} required autoFocus /></div></label>
          <label className="lg-field"><span>Password</span>
            <div className="lg-input"><Lock size={17} />
              <input type={show ? 'text' : 'password'} autoComplete="current-password" placeholder="Your password" value={password}
                onChange={(e) => setPassword(e.target.value)} required />
              <button type="button" className="lg-eye" onClick={() => setShow(!show)} aria-label={show ? 'Hide password' : 'Show password'}>
                {show ? <EyeOff size={17} /> : <Eye size={17} />}</button></div></label>
          <button className="lg-btn" type="submit" disabled={busy || !email || !password}>
            {busy ? <Loader2 size={18} className="pa-spin" /> : <LogIn size={18} />} {busy ? 'Signing in…' : 'Sign in'}
          </button>
          <p className="lg-foot"><ShieldCheck size={14} /> Encrypted session · Account managed by your administrator</p>
        </form>
      </main>
    </div>
  );
}
