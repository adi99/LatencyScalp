import React, { useEffect, useState } from "react";
import { apiFetch } from "./session";

type Settings = {
  revision: string;
  applied_revision: string | null;
  values: Record<string, number | string | string[]>;
  environment_values: Record<string, number | string | string[]>;
  overrides: string[];
  invalid_overrides: string[];
  environment_errors: string[];
  fields: Record<
    string,
    { label: string; min: number; max: number; integer: boolean; percent?: boolean }
  >;
  choices: Record<string, { label: string; options: string[] }>;
  sports: string[];
  connections: Record<string, string[]>;
  credentials: Record<string, boolean>;
  engine_online: boolean;
  trading_mode: string;
  operating_mode: string;
  reasons: string[];
};
const title = (v: string) => v.replaceAll("_", " ");
async function api(path: string, method = "GET", body?: unknown) {
  const response = await apiFetch(path, {
    method,
    headers: { "Content-Type": "application/json" },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  if (!response.ok) {
    const message = await response.text();
    throw Error(
      response.status === 401
        ? "Session expired. Sign in again."
        : message || "Request failed",
    );
  }
  return response.json();
}

function Connection({
  name,
  fields,
  saved,
  revision,
  reload,
}: {
  name: string;
  fields: string[];
  saved: boolean;
  revision: string;
  reload: () => Promise<void>;
}) {
  const [values, setValues] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  const [savedHere, setSavedHere] = useState(false);
  const [message, setMessage] = useState("");
  const [keyMode, setKeyMode] = useState("upload");
  const [keyFile, setKeyFile] = useState<File | null>(null);
  const [keyPem, setKeyPem] = useState("");
  const [fileVersion, setFileVersion] = useState(0);
  const privateKeyField = fields.find((field) => field.endsWith("PRIVATE_KEY"));
  return (
    <form
      className="product-card"
      onSubmit={async (e) => {
        e.preventDefault();
        setBusy(true);
        setMessage("");
        try {
          const supplied = { ...values };
          let private_key_pem: string | undefined;
          if (privateKeyField && keyMode !== "path") {
            delete supplied[privateKeyField];
            if (keyMode === "upload") {
              if (!keyFile || keyFile.size > 16384)
                throw Error("Choose a PEM private-key file up to 16 KB.");
              private_key_pem = await keyFile.text();
            } else private_key_pem = keyPem;
            if (
              !private_key_pem.trim() ||
              new TextEncoder().encode(private_key_pem).length > 16384
            )
              throw Error("Enter a PEM private key up to 16 KB.");
          }
          const result = await api(`/api/connections/${name}`, "PUT", {
            values: supplied,
            revision,
            ...(private_key_pem === undefined ? {} : { private_key_pem }),
          });
          setSavedHere(true);
          await reload();
          setMessage(
            result.message || (private_key_pem === undefined
              ? "Saved securely. Applies after engine restart."
              : "Private key saved as a protected .pem file and linked automatically. Applies after engine restart."),
          );
        } catch (e) {
          setMessage((e as Error).message);
        } finally {
          setBusy(false);
        }
      }}
    >
      <div className="product-card-heading">
        <h2>{title(name)}</h2>
        <span className="badge">
          {saved || savedHere ? "Saved in OS store" : "No dashboard override"}
        </span>
      </div>
      {fields.map((field) =>
        field.endsWith("PRIVATE_KEY") ? (
          <div key={field}>
            <label>
              Private key input
              <select
                disabled={busy}
                value={keyMode}
                onChange={(e) => {
                  setKeyMode(e.target.value);
                  setKeyPem("");
                  setKeyFile(null);
                  setFileVersion((v) => v + 1);
                  setValues((v) => {
                    const next = { ...v };
                    delete next[field];
                    return next;
                  });
                }}
              >
                <option value="upload">Upload private-key file</option>
                <option value="paste">Paste private key</option>
                <option value="path">Use existing file path</option>
              </select>
            </label>
            {keyMode === "upload" ? (
              <label>
                RSA private-key file
                <input
                  key={fileVersion}
                  type="file"
                  accept=".pem,.key,.txt"
                  required
                  disabled={busy}
                  onChange={(e) => {
                    const file = e.target.files?.[0] || null;
                    setKeyFile(file);
                    setMessage(
                      file && file.size > 16384
                        ? "File exceeds the 16 KB limit."
                        : "",
                    );
                  }}
                />
              </label>
            ) : keyMode === "paste" ? (
              <label>
                RSA private key (PEM)
                <textarea
                  rows={7}
                  required
                  disabled={busy}
                  autoComplete="off"
                  spellCheck={false}
                  maxLength={16384}
                  value={keyPem}
                  placeholder="-----BEGIN PRIVATE KEY-----"
                  onChange={(e) => setKeyPem(e.target.value)}
                />
              </label>
            ) : (
              <label>
                RSA private-key file — absolute path on this computer
                <input
                  type="text"
                  autoComplete="off"
                  required
                  disabled={busy}
                  value={values[field] || ""}
                  onChange={(e) =>
                    setValues({ ...values, [field]: e.target.value })
                  }
                />
              </label>
            )}
            <p className="product-help">
              Use an unencrypted RSA key (2048 bits or larger). Uploaded or
              pasted keys are saved locally as protected .pem files and linked
              to this {name === "kalshi_production" ? "production" : "demo"}{" "}
              connection.{" "}
              {name === "kalshi_production"
                ? "By default the bot uses the primary account without an order group. To use a dedicated account, provide both its number and group ID in Settings."
                : "Demo always uses the primary account without an order group."}
            </p>
          </div>
        ) : (
          <label key={field}>
            {field.endsWith("PRIVATE_KEY")
              ? "RSA private-key file — absolute path on this computer"
              : field.endsWith("API_KEY_ID")
                ? "API key ID"
                : "API key"}
            <input
              type="password"
              autoComplete="new-password"
              required
              value={values[field] || ""}
              disabled={busy}
              placeholder={
                saved ? "Enter replacement value" : "Enter credential"
              }
              onChange={(e) =>
                setValues({ ...values, [field]: e.target.value })
              }
            />
          </label>
        ),
      )}
      <div className="product-actions">
        <button className="primary" disabled={busy}>
          Save connection
        </button>
        <button
          type="button"
          disabled={busy || !(saved || savedHere)}
          onClick={async () => {
            setBusy(true);
            setMessage("Testing saved credentials…");
            try {
              const result = await api(`/api/connections/${name}/test`, "POST");
              setMessage(result.message);
            } catch (e) {
              setMessage((e as Error).message);
            } finally {
              setBusy(false);
            }
          }}
        >
          Test saved connection
        </button>
        <button
          type="button"
          disabled={busy || !saved}
          onClick={async () => {
            if (
              !window.confirm(
                `Remove the saved ${title(name)} credential from the OS store? The engine keeps its current credentials until restart.`,
              )
            )
              return;
            setBusy(true);
            try {
              const result = await api(`/api/connections/${name}`, "DELETE", {
                revision,
              });
              setSavedHere(false);
              await reload();
              setMessage(result.message);
            } catch (e) {
              setMessage((e as Error).message);
            } finally {
              setBusy(false);
            }
          }}
        >
          Remove
        </button>
      </div>
      <p className="product-help">
        Testing uses the last saved credentials. Save any edits before testing.
        Entered values stay on this page until you leave or refresh it.
      </p>
      {message && <p role="status">{message}</p>}
    </form>
  );
}

export function Product({ page }: { page: string }) {
  const [settings, setSettings] = useState<Settings | null>(null);
  const [values, setValues] = useState<Settings["values"]>({});
  // Overrides to drop on save, so those settings follow .env again.
  const [reset, setReset] = useState<string[]>([]);
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(false);
  const [dirty, setDirty] = useState(false);
  const [controlMessage, setControlMessage] = useState("");
  async function load() {
    const result = await api("/api/settings");
    setSettings(result);
    setValues(result.values);
    setReset([]);
    setDirty(false);
  }
  useEffect(() => {
    load().catch((e) => setMessage(e.message));
  }, []);
  useEffect(() => {
    const interval = window.setInterval(() => {
      api("/api/settings")
        .then((result) =>
          setSettings((previous) =>
            previous
              ? {
                  ...previous,
                  engine_online: result.engine_online,
                  applied_revision: result.applied_revision,
                  trading_mode: result.trading_mode,
                  operating_mode: result.operating_mode,
                  reasons: result.reasons,
                }
              : result,
          ),
        )
        .catch(() =>
          setSettings((previous) =>
            previous ? { ...previous, engine_online: false } : previous,
          ),
        );
    }, 5000);
    return () => window.clearInterval(interval);
  }, []);
  useEffect(() => {
    const warn = (event: BeforeUnloadEvent) => {
      if (dirty) {
        event.preventDefault();
        event.returnValue = "";
      }
    };
    window.addEventListener("beforeunload", warn);
    return () => window.removeEventListener("beforeunload", warn);
  }, [dirty]);
  if (!settings)
    return (
      <div className="notice" role="status">
        {message || "Loading local configuration…"}
      </div>
    );
  const pending = settings.revision !== settings.applied_revision;
  const update = (key: string, value: number | string | string[]) => {
    setValues({ ...values, [key]: value });
    setReset(reset.filter((k) => k !== key));
    setDirty(true);
  };
  const resetButton = (key: string) => (
    <button
      type="button"
      className="link-button"
      onClick={() => {
        setValues({ ...values, [key]: settings.environment_values[key] });
        setReset([...reset, key]);
        setDirty(true);
      }}
    >
      Use .env value
    </button>
  );
  const source = (key: string) =>
    settings.invalid_overrides.includes(key) &&
    !reset.includes(key) &&
    JSON.stringify(values[key]) === JSON.stringify(settings.values[key]) ? (
      <span className="setting-source negative" role="alert">
        The saved value is no longer valid. Enter a new value, or{" "}
        {resetButton(key)}
      </span>
    ) : settings.overrides.includes(key) && !reset.includes(key) ? (
      <span className="setting-source">
        Saved in dashboard · {resetButton(key)}
      </span>
    ) : (
      <span className="setting-source">
        {reset.includes(key) ? "Will use .env value" : "From .env"}
      </span>
    );
  async function action(name: string) {
    setBusy(true);
    setControlMessage(
      name === "pause"
        ? "Pausing new entries…"
        : "Checking readiness and resuming…",
    );
    try {
      // Sent through the supervisor's command queue, like Operations.
      const result = await api(`/api/control/${name}`, "POST");
      const current = await api("/api/settings");
      setSettings((previous) =>
        previous
          ? {
              ...previous,
              trading_mode: current.trading_mode,
              engine_online: current.engine_online,
              applied_revision: current.applied_revision,
              operating_mode: current.operating_mode,
              reasons: current.reasons,
            }
          : current,
      );
      setControlMessage(
        result.state === "completed"
          ? `Engine confirmed: ${title(current.trading_mode)}.`
          : result.message,
      );
    } catch (e) {
      setControlMessage((e as Error).message);
    } finally {
      setBusy(false);
    }
  }
  return (
    <div className="product">
      <section className="product-card">
        <div className="product-card-heading">
          <h2>Engine controls</h2>
          <span className="badge">
            {settings.engine_online ? title(settings.trading_mode) : "Offline"}
          </span>
        </div>
        <p>
          Pause stops new entries and discards queued buys. Open positions
          continue to be managed; orders already accepted by the exchange can
          still fill.
        </p>
        <div className="product-actions">
          <button
            disabled={busy || !settings.engine_online}
            onClick={() => action("pause")}
          >
            Pause new entries
          </button>
          <button
            className="primary"
            disabled={busy || !settings.engine_online || pending}
            onClick={() => action("resume")}
          >
            Resume entries
          </button>
        </div>
        {controlMessage && (
          <div className="notice" role="status" aria-live="polite">
            {controlMessage}
          </div>
        )}
        {!settings.engine_online && (
          <p>
            Engine offline. Open Operations to start it, or run the local
            launcher. Pause and Resume require a running engine.
          </p>
        )}
        {pending && (
          <p>
            Saved changes need an engine restart before Resume is available.
          </p>
        )}
        {!!settings.reasons.length && (
          <p>Readiness: {settings.reasons.map(title).join(", ")}</p>
        )}
      </section>
      <div className="notice">
        {pending
          ? "Saved configuration is pending engine restart, or the engine is offline. Resume requires the saved revision to be loaded."
          : "The running engine has loaded the saved configuration."}
      </div>
      {message && (
        <div className="notice" role="status">
          {message}
        </div>
      )}
      {page !== "Connections" && !!settings.environment_errors.length && (
        <div className="notice warning" role="alert">
          These .env values are not valid, so their defaults are shown:{" "}
          {settings.environment_errors.join(", ")}. Fix them in .env; the
          engine refuses to start with invalid values.
        </div>
      )}
      {page === "Connections" ? (
        <>
          <p className="product-help">
            Credentials are stored in your operating system’s credential store.
            Existing environment/file credentials remain in use until replaced
            here. Kalshi accepts a file upload, pasted PEM key, or existing file
            path. Imported keys are saved locally and linked automatically.
            Finish existing exposure before restarting with a different account.
            Tests use provider requests and may consume API quota. Betfair
            testing checks key entitlement; feed health is checked by the
            engine.
          </p>
          <div className="product-grid">
            {Object.entries(settings.connections).map(([name, fields]) => (
              <Connection
                key={name}
                name={name}
                fields={fields}
                saved={settings.credentials[name]}
                revision={settings.revision}
                reload={load}
              />
            ))}
          </div>
        </>
      ) : (
        <form
          onSubmit={async (e) => {
            e.preventDefault();
            setBusy(true);
            setMessage("");
            try {
              // Send only edited values; untouched settings keep following .env.
              const changed = Object.fromEntries(
                Object.entries(values).filter(
                  ([key, value]) =>
                    !reset.includes(key) &&
                    JSON.stringify(value) !==
                      JSON.stringify(settings.values[key]),
                ),
              );
              await api("/api/settings", "PUT", {
                values: changed,
                reset,
                revision: settings.revision,
              });
              await load();
              setMessage(
                "Saved for the next engine restart. Current trading settings have not changed.",
              );
            } catch (e) {
              setMessage((e as Error).message);
            } finally {
              setBusy(false);
            }
          }}
        >
          <section className="product-card">
            <h2>Sports selection</h2>
            <p>
              Choose the sports to monitor after restart. Saving does not change
              management of existing positions.
            </p>
            <p>{source("SPORTS_TO_MONITOR")}</p>
            <div className="sport-options">
              {settings.sports.map((sport) => (
                <label key={sport}>
                  <input
                    type="checkbox"
                    checked={(
                      (values.SPORTS_TO_MONITOR as string[]) || []
                    ).includes(sport)}
                    onChange={(e) => {
                      const sports = values.SPORTS_TO_MONITOR as string[];
                      update(
                        "SPORTS_TO_MONITOR",
                        e.target.checked
                          ? [...sports, sport]
                          : sports.filter((s) => s !== sport),
                      );
                    }}
                  />
                  {title(sport)}
                </label>
              ))}
            </div>
          </section>
          <section className="product-card">
            <h2>Strategy settings</h2>
            <p>
              Changes apply together on engine restart, with new entries paused
              until you resume. Restarting with new exit settings can affect
              recovered positions; finish open exposure before changing these
              settings.
            </p>
            <div className="product-grid">
              {Object.entries(settings.fields).map(([key, field]) => (
                <label key={key}>
                  {field.label}
                  <input
                    type="number"
                    required
                    min={field.percent ? field.min * 100 : field.min}
                    max={field.percent ? field.max * 100 : field.max}
                    step={field.integer ? 1 : "any"}
                    value={
                      field.percent && values[key] !== ""
                        ? Number(((values[key] as number) * 100).toFixed(4))
                        : (values[key] as number)
                    }
                    onChange={(e) =>
                      // Percent fields are stored as fractions (5% -> 0.05).
                      update(
                        key,
                        e.target.value === ""
                          ? ("" as unknown as number)
                          : field.percent
                            ? Number(e.target.value) / 100
                            : Number(e.target.value),
                      )
                    }
                  />
                  {source(key)}
                </label>
              ))}
            </div>
          </section>
          <section className="product-card">
            <h2>Production account and verification</h2>
            <p>
              For production, save the Kalshi production connection, Pinnodds
              and SportsMeld credentials in Connections. Select keyring for
              UI-stored credentials (or file for mounted secrets). Provide both a
              subaccount number (1–63) and order group ID to use dedicated routing.
              If either is missing, the bot uses primary account 0 without an order group.
              Demo always uses the primary account without an order group. Primary-account reconciliation
              and emergency cancellation cover that account's positions and resting orders.
              Then start Production in Operations. Starts remain paused
              until Resume passes readiness checks.
            </p>
            <label>
              Kalshi order group ID
              <input
                value={String(values.KALSHI_ORDER_GROUP_ID || "")}
                maxLength={128}
                onChange={(e) =>
                  update("KALSHI_ORDER_GROUP_ID", e.target.value.trim())
                }
              />
              {source("KALSHI_ORDER_GROUP_ID")}
            </label>
            <p>
              Enforce requires Betfair confirmation for supported sports.
              Observe records checks without blocking; off disables them.
              Automatic REST follows the existing engine policy. Missing
              credentials can prevent startup.
            </p>
            <div className="product-grid">
              {Object.entries(settings.choices).map(([key, choice]) => (
                <label key={key}>
                  {choice.label}
                  <select
                    value={values[key] as string}
                    onChange={(e) => update(key, e.target.value)}
                  >
                    {choice.options.map((option) => (
                      <option key={option} value={option}>
                        {option === ""
                          ? "Automatic"
                          : option === "true"
                            ? "Enabled"
                            : option === "false"
                              ? "Disabled"
                              : title(option)}
                      </option>
                    ))}
                  </select>
                  {source(key)}
                </label>
              ))}
            </div>
          </section>
          <div className="product-actions">
            <button className="primary" disabled={busy || !dirty}>
              Save for next restart
            </button>
            <button
              type="button"
              disabled={busy}
              onClick={() => load().catch((e) => setMessage(e.message))}
            >
              Reload saved settings
            </button>
            <span>{dirty ? "Unsaved changes" : "No unsaved changes"}</span>
          </div>
        </form>
      )}
    </div>
  );
}
