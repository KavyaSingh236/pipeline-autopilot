import "@/App.css";
import { useEffect, useState } from "react";
import { BrowserRouter, Routes, Route } from "react-router-dom";
import { Toaster } from "sonner";
import Layout from "@/components/Layout";
import ControlTower from "@/pages/ControlTower";
import Workflow from "@/pages/Workflow";
import Reports from "@/pages/Reports";
import DataFlowExplorer from "@/pages/DataFlowExplorer";
import AuditLogPage from "@/pages/AuditLogPage";
import DatabaseSettings from "@/pages/DatabaseSettings";
import Login from "@/pages/Login";
import { useLiveStatus } from "@/lib/useLiveStatus";
import { installAuth, getToken, getEmail, clearSession } from "@/lib/auth";

installAuth();

function Dashboard({ email, onLogout }) {
  const { connected, lastEvent } = useLiveStatus();
  return (
      <BrowserRouter>
        <Layout connected={connected} email={email} onLogout={onLogout}>
          <Routes>
            <Route path="/" element={<ControlTower lastEvent={lastEvent} />} />
            <Route path="/workflow" element={<Workflow />} />
            <Route path="/reports" element={<Reports />} />
            <Route path="/data-flow" element={<DataFlowExplorer lastEvent={lastEvent} />} />
            <Route path="/audit" element={<AuditLogPage lastEvent={lastEvent} />} />
            <Route path="/settings" element={<DatabaseSettings />} />
          </Routes>
        </Layout>
      </BrowserRouter>
  );
}

function App() {
  const [email, setEmail] = useState(getToken() ? getEmail() || "signed in" : "");
  useEffect(() => {
    const out = () => setEmail("");
    window.addEventListener("pa-auth-lost", out);
    return () => window.removeEventListener("pa-auth-lost", out);
  }, []);
  const logout = () => { clearSession(); setEmail(""); };

  return (
    <div className="App">
      {email ? <Dashboard email={email} onLogout={logout} /> : <Login onLogin={setEmail} />}
      <Toaster
        theme="light"
        position="bottom-right"
        toastOptions={{
          style: {
            background: "#fff",
            border: "1px solid rgba(255,255,255,0.1)",
            borderRadius: 0,
            fontFamily: "'IBM Plex Mono', monospace",
            color: "#20204c",
          },
        }}
      />
    </div>
  );
}

export default App;
