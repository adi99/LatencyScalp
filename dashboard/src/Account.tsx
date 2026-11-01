import React, { useEffect, useRef, useState } from "react";
import { apiFetch, setConfirmer } from "./session";

type Pending = { error: string; resolve: (password: string | null) => void };

// Shown whenever the server asks for the password again: live starts,
// emergency exits and credential changes. The request is retried once the
// password is accepted; Cancel leaves it unsent.
export function PasswordConfirmation() {
  const [pending, setPending] = useState<Pending | null>(null);
  const [password, setPassword] = useState("");
  const input = useRef<HTMLInputElement>(null);
  const active = useRef<Pending | null>(null);
  useEffect(() => {
    setConfirmer(
      (error) =>
        new Promise((resolve) => {
          setPassword("");
          active.current = { error, resolve };
          setPending(active.current);
        }),
    );
    return () => {
      setConfirmer(null);
      active.current?.resolve(null);
      active.current = null;
    };
  }, []);
  useEffect(() => {
    if (pending) input.current?.focus();
  }, [pending]);
  if (!pending) return null;
  const finish = (value: string | null) => {
    const request = active.current;
    active.current = null;
    setPending(null);
    setPassword("");
    request?.resolve(value);
  };
  return (
    <div className="modal-backdrop centered">
      <form
        className="confirm-modal password-modal"
        role="dialog"
        aria-modal="true"
        aria-labelledby="confirm-password-title"
        onSubmit={(e) => {
          e.preventDefault();
          finish(password);
        }}
        onKeyDown={(e) => {
          if (e.key === "Escape") finish(null);
        }}
      >
        <h2 id="confirm-password-title">Confirm with your password</h2>
        <p>
          This action moves real money, changes credentials or removes
          history. Enter the admin password to continue.
        </p>
        <label htmlFor="confirm-password">Password</label>
        <input
          id="confirm-password"
          ref={input}
          type="password"
          autoComplete="current-password"
          value={password}
          onChange={(e) => setPassword(e.target.value)}
          required
        />
        {pending.error && (
          <p role="alert" className="negative">
            {pending.error}
          </p>
        )}
        <div className="product-actions">
          <button type="button" onClick={() => finish(null)}>
            Cancel
          </button>
          <button className="primary" type="submit">
            Confirm
          </button>
        </div>
      </form>
    </div>
  );
}

export function ChangePassword({
  onClose,
  onChanged,
}: {
  onClose: () => void;
  onChanged: () => void;
}) {
  const [current, setCurrent] = useState(""),
    [next, setNext] = useState(""),
    [repeat, setRepeat] = useState(""),
    [error, setError] = useState(""),
    [busy, setBusy] = useState(false);
  async function submit(e: React.FormEvent) {
    e.preventDefault();
    if (next !== repeat) {
      setError("The new passwords do not match.");
      return;
    }
    setBusy(true);
    setError("");
    try {
      const r = await apiFetch("/api/account/password", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ current_password: current, new_password: next }),
      });
      if (r.ok) {
        onChanged();
        return;
      }
      setError(
        r.status === 403
          ? "Current password is wrong."
          : r.status === 429
            ? "Too many attempts. Wait one minute."
            : (await r.text()) || "Password not changed.",
      );
    } catch {
      setError("Password not changed. Check that the dashboard is running.");
    } finally {
      setBusy(false);
    }
  }
  return (
    <div className="modal-backdrop centered">
      <form
        className="confirm-modal password-modal"
        role="dialog"
        aria-modal="true"
        aria-labelledby="change-password-title"
        onSubmit={submit}
      >
        <h2 id="change-password-title">Change admin password</h2>
        <p>
          At least 12 characters. Every open session, including this one, signs
          out afterwards.
        </p>
        <label htmlFor="current-password">Current password</label>
        <input
          id="current-password"
          type="password"
          autoComplete="current-password"
          value={current}
          onChange={(e) => setCurrent(e.target.value)}
          required
        />
        <label htmlFor="new-password">New password</label>
        <input
          id="new-password"
          type="password"
          autoComplete="new-password"
          minLength={12}
          value={next}
          onChange={(e) => setNext(e.target.value)}
          required
        />
        <label htmlFor="repeat-password">Repeat new password</label>
        <input
          id="repeat-password"
          type="password"
          autoComplete="new-password"
          minLength={12}
          value={repeat}
          onChange={(e) => setRepeat(e.target.value)}
          required
        />
        {error && (
          <p role="alert" className="negative">
            {error}
          </p>
        )}
        <div className="product-actions">
          <button type="button" disabled={busy} onClick={onClose}>
            Cancel
          </button>
          <button className="primary" type="submit" disabled={busy}>
            {busy ? "Saving…" : "Change password"}
          </button>
        </div>
      </form>
    </div>
  );
}
