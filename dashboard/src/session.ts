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
let confirmerVersion = 0;
let confirmationTail: Promise<void> = Promise.resolve();

export function setConfirmer(fn: Confirmer | null) {
  confirmer = fn;
  confirmerVersion += 1;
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
  const prompt = confirmer;
  const version = confirmerVersion;
  const current = () => confirmer === prompt && confirmerVersion === version;
  // Serialize the whole confirmation/retry cycle, not just the modal: the
  // server grants one action per confirmation.
  const task = confirmationTail.then(async () => {
    let error = "";
    while (current()) {
      const password = await prompt(error);
      if (password === null || !current()) return response;
      const check = await send("/api/session/confirm", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ password }),
      });
      if (!current()) return response;
      if (check.ok) return send(input, init);
      if (check.status === 401) return check; // Session ended meanwhile
      error =
        check.status === 429
          ? "Too many attempts. Wait one minute."
          : "Wrong password.";
    }
    return response;
  });
  // A cancelled or failed request must not strand subsequent requests.
  confirmationTail = task.then(() => {}, () => {});
  return task;
}

// Browsers cannot set WebSocket headers, so the key is offered as a subprotocol.
export function streamProtocols() {
  const key = sessionKey();
  return key ? ["latencyscalp", `key.${key}`] : ["latencyscalp"];
}
