import axios from "axios";

const BACKEND_URL = process.env.REACT_APP_BACKEND_URL;
export const API = `${BACKEND_URL}/api`;

export const wsUrl = () => {
  const base = BACKEND_URL.replace(/^http/, "ws");
  let token = "";
  try { token = localStorage.getItem("pa_token") || ""; } catch (_) {}
  return `${base}/api/ws/pipelines?token=${encodeURIComponent(token)}`;
};

export const api = axios.create({ baseURL: API });

export const getPipelines = () => api.get("/pipelines").then((r) => r.data);
export const getPipeline = (id) => api.get(`/pipelines/${id}`).then((r) => r.data);
export const getFailures = (id) => api.get(`/pipelines/${id}/failures`).then((r) => r.data);
export const getLineage = (id) => api.get(`/pipelines/${id}/lineage`).then((r) => r.data);
export const getAudit = (params) => api.get("/audit", { params }).then((r) => r.data);

export const getFlowPreview = (layer) => api.get(`/data-flow/preview`, {params: {layer}}).then(r => r.data);

export const getDatabaseSettings = () => api.get("/settings/database").then((r) => r.data);
export const testDatabase = (url, passcode) => api.post("/settings/database/test", { url, passcode }).then((r) => r.data);
export const saveDatabase = (url, schema_name, table, passcode) =>
  api.post("/settings/database/save", { url, schema_name, table, passcode }).then((r) => r.data);
export const resetDatabase = (passcode) => api.post("/settings/database/reset", { passcode }).then((r) => r.data);
