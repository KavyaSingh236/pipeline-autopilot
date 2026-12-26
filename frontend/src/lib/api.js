import axios from "axios";

const base = (process.env.REACT_APP_BACKEND_URL || window.location.origin).replace(/\/$/, "");
export const API = base + "/api/demo";
export const api = axios.create({baseURL: API});
const key = "pa_demo_session";
const session = () => {
  try { return JSON.parse(sessionStorage.getItem(key)) || {}; }
  catch { return {}; }
};
export const inSession = () => !!session().id;
export const sessionHeaders = () => inSession() ? {"X-Demo-Session": session().id} : {};

let timer;
function expire(id) {
  if (id && id === session().id) {
    sessionStorage.removeItem(key);
    window.location.reload();
  }
}

function schedule() {
  clearTimeout(timer);
  const {id, deadline} = session();
  if (!id) return;
  if (deadline <= Date.now()) expire(id);
  else timer = setTimeout(() => expire(id), deadline - Date.now());
}
window.addEventListener("pageshow", schedule);
document.addEventListener("visibilitychange", schedule);
schedule();

api.interceptors.request.use(config => {
  Object.assign(config.headers, sessionHeaders());
  return config;
});
api.interceptors.response.use(r => r, error => {
  if (error.response?.status === 410) expire(error.config.headers["X-Demo-Session"]);
  return Promise.reject(error);
});

export const getPipelines = () => api.get("/pipelines").then(r => r.data);
export const getLineage = id => api.get(`/pipelines/${id}/lineage`).then(r => r.data);
export const getAudit = params => api.get("/audit", {params}).then(r => r.data);
export const getFlowPreview = layer => api.get("/data-flow/preview", {params: {layer}}).then(r => r.data);
export const getDatabaseSettings = () => api.get("/settings/database").then(r => r.data);
export const testDatabase = url => api.post("/settings/database/test", {url}).then(r => r.data);
export async function saveDatabase(url, schema_name, table) {
  if (!window.sessionStorage) throw new Error("Enable browser session storage to switch databases.");
  const {data} = await api.post("/settings/database/save", {url, schema_name, table});
  sessionStorage.setItem(key, JSON.stringify({id:data.session, deadline:Date.now()+data.remaining*1000}));
  schedule();
}
export async function resetDatabase() {
  await api.post("/settings/database/reset");
  sessionStorage.removeItem(key);
  schedule();
}
