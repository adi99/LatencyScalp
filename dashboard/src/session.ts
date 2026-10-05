// The session is two halves: an HttpOnly cookie, and a key this page sends
// with each request. Browsers send the cookie to every port on this host, but
// other ports cannot read this origin's storage, so a leaked cookie is useless.
const STORAGE_KEY = "latencyscalp.sessionKey";
const HEADER = "X-Dashboard-Key";
let fallback = "";

function sessionKey() {
  try {
    // Read each time so a login in another tab is picked up.
    return localStorage.getItem(STORAGE_KEY) || fallback;
  } catch {
    return fallback;
  }
}

export function setSessionKey(key: string) {
  fallback = key;
  try {
    localStorage.setItem(STORAGE_KEY, key);
  } catch {
    // Storage unavailable: the key lives only in this page.
  }
}

export function clearSessionKey() {
  fallback = "";
  try {
    localStorage.removeItem(STORAGE_KEY);
  } catch {
    // Nothing stored.
  }
}

export function apiFetch(input: string, init: RequestInit = {}) {
  const headers = new Headers(init.headers);
  const key = sessionKey();
  if (key) headers.set(HEADER, key);
  return fetch(input, { ...init, headers });
}

// Browsers cannot set WebSocket headers, so the key is offered as a subprotocol.
export function streamProtocols() {
  const key = sessionKey();
  return key ? ["latencyscalp", `key.${key}`] : ["latencyscalp"];
}
