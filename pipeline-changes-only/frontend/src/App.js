import "@/App.css";
import { BrowserRouter, Routes, Route, Navigate } from "react-router-dom";
import { Toaster } from "sonner";
import Layout from "@/components/Layout";
import ControlTower from "@/pages/ControlTower";
import Workflow from "@/pages/Workflow";
import Reports from "@/pages/Reports";
import DataFlowExplorer from "@/pages/DataFlowExplorer";
import AuditLogPage from "@/pages/AuditLogPage";
import DatabaseSettings from "@/pages/DatabaseSettings";
import { useLiveStatus } from "@/lib/useLiveStatus";

function Dashboard() {
  const { connected, lastEvent } = useLiveStatus();
  return (
      <BrowserRouter>
        <Layout connected={connected}>
          <Routes>
            <Route path="/" element={<ControlTower lastEvent={lastEvent} />} />
            <Route path="/workflow" element={<Workflow />} />
            <Route path="/reports" element={<Reports />} />
            <Route path="/data-flow" element={<DataFlowExplorer lastEvent={lastEvent} />} />
            <Route path="/audit" element={<AuditLogPage lastEvent={lastEvent} />} />
            <Route path="/settings" element={<DatabaseSettings />} />
            <Route path="*" element={<Navigate to="/" replace />} />
          </Routes>
        </Layout>
      </BrowserRouter>
  );
}

function App() {
  return (
    <div className="App">
      <Dashboard />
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
