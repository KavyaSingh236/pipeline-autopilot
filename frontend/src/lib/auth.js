import { api, API } from "@/lib/api";

const KEY = "pa_token";
const EMAIL = "pa_email";

export const getToken = () => {
  try { return localStorage.getItem(KEY) || ""; } catch (_) { return ""; }
};
export const getEmail = () => {
  try { return localStorage.getItem(EMAIL) || ""; } catch (_) { return ""; }
};
export const setSession = (token, email) => {
  try { localStorage.setItem(KEY, token); localStorage.setItem(EMAIL, email || ""); } catch (_) {}
};
export const clearSession = () => {
  try { localStorage.removeItem(KEY); localStorage.removeItem(EMAIL); } catch (_) {}
};

export async function login(email, password) {
  const r = await fetch(`${API}/auth/login`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ email, password }),
  });
  const data = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(data.detail || "Sign-in failed");
  setSession(data.token, data.email);
  return data;
}

let installed = false;
/** Adds the sign-in token to every call to the backend (fetch and axios) and signs out when the backend says 401. */
export function installAuth() {
  if (installed) return;
  installed = true;
  const lost = () => { clearSession(); window.dispatchEvent(new Event("pa-auth-lost")); };
  const nativeFetch = window.fetch.bind(window);
  window.fetch = async (input, init = {}) => {
    const url = typeof input === "string" ? input : input.url;
    if (!url || !url.startsWith(API) || url.startsWith(`${API}/auth/login`)) return nativeFetch(input, init);
    const headers = new Headers(init.headers || (typeof input !== "string" ? input.headers : undefined) || {});
    const token = getToken();
    if (token) headers.set("Authorization", `Bearer ${token}`);
    const res = await nativeFetch(input, { ...init, headers });
    if (res.status === 401) lost();
    return res;
  };
  api.interceptors.request.use((config) => {
    const token = getToken();
    if (token) config.headers.Authorization = `Bearer ${token}`;
    return config;
  });
  api.interceptors.response.use((r) => r, (error) => {
    if (error?.response?.status === 401) lost();
    return Promise.reject(error);
  });
}
