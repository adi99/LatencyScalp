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

// Asks the admin to re-enter the password; null means they cancelled. The
// argument is the error from the previous attempt, if any.
export type Confirmer = (error: string) => Promise<string | null>;
let confirmer: Confirmer | null = null;

export function setConfirmer(fn: Confirmer | null) {
  confirmer = fn;
}

function send(input: string, init: RequestInit) {
  const headers = new Headers(init.headers);
  const key = sessionKey();
  if (key) headers.set(HEADER, key);
  return fetch(input, { ...init, headers });
}

// Live starts, emergency exits and credential changes answer 428 until the
// password is re-entered; then the same request is sent once more.
export async function apiFetch(input: string, init: RequestInit = {}) {
  const response = await send(input, init);
  if (response.status !== 428 || !confirmer) return response;
  let error = "";
  for (;;) {
    const password = await confirmer(error);
    if (password === null) return response;
    const check = await send("/api/session/confirm", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ password }),
    });
    if (check.ok) return send(input, init);
    if (check.status === 401) return check; // Session ended meanwhile
    error =
      check.status === 429
        ? "Too many attempts. Wait one minute."
        : "Wrong password.";
  }
}

// Browsers cannot set WebSocket headers, so the key is offered as a subprotocol.
export function streamProtocols() {
  const key = sessionKey();
  return key ? ["latencyscalp", `key.${key}`] : ["latencyscalp"];
}

// The server signs a session out after a period with no activity from the
// operator. The page's own refreshes do not count; this reports real use at
// most once a minute.
const ACTIVITY_REPORT_MS = 60_000;

export function trackActivity(onSignedOut: () => void) {
  let used = false;
  const mark = () => {
    used = true;
  };
  const events = ["pointerdown", "keydown", "wheel", "touchstart"] as const;
  for (const name of events) window.addEventListener(name, mark, { passive: true });
  const timer = setInterval(() => {
    if (!used) return;
    used = false;
    void send("/api/session/activity", { method: "POST" })
      .then((r) => {
        if (r.status === 401) onSignedOut();
      })
      .catch(() => {});
  }, ACTIVITY_REPORT_MS);
  return () => {
    clearInterval(timer);
    for (const name of events) window.removeEventListener(name, mark);
  };
}
