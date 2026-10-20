import React, { useEffect, useState } from "react";
import { apiFetch } from "./session";
import { ProviderErrorCard } from "./ProviderErrors";
import type { ProviderError } from "./types";
import { SettingsReview, RestartChecklist, settingValue, type ConfigHistory, type RestartEvidence } from "./SettingsReview";

type Settings = {
  credential_backend?: "file" | "keyring";
  loaded_values?: Record<string, unknown>;
  restart?: RestartEvidence;
  history?: ConfigHistory[];
  revision: string;
  applied_revision: string | null;
  values: Record<string, number | string | string[]>;
  environment_values: Record<string, number | string | string[]>;
  overrides: string[];
  invalid_overrides: string[];
  environment_errors: string[];
  fields: Record<
    string,
    { label: string; min: number; max: number; integer: boolean; percent?: boolean; description?: string }
  >;
  choices: Record<string, { label: string; options: string[] }>;
  sports: string[];
  connections: Record<string, string[]>;
  // Groups of connections; any one connection in a group is enough.
  venue_connections: Record<string, string[][]>;
  credentials: Record<string, boolean>;
  // Extra fields a connection may carry, and fields saved as plain settings.
  optional_connection_fields: Record<string, string[]>;
  setting_connection_fields: string[];
  // SportsMeld plans and their API limits (Custom: entered by the operator).
  sportsmeld_plans: Record<string, PlanLimits | null>;
  running_venues?: string | null;
  engine_online: boolean;
  trading_mode: string;
  operating_mode: string;
  reasons: string[];
};
type PlanLimits = {
  name: string;
  requests_per_second: number;
  max_sources: number;
  max_events_per_source: number;
};
const SPORTSMELD_CUSTOM_FIELDS = [
  "SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND",
  "SPORTSMELD_CUSTOM_MAX_SOURCES",
  "SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE",
];
const PLAN_FIELDS = ["SPORTSMELD_PLAN", ...SPORTSMELD_CUSTOM_FIELDS];
const planLimits = (plan: PlanLimits) =>
  `${plan.requests_per_second} requests/second, ${plan.max_sources} sources and ` +
  `${plan.max_events_per_source} events per source per request`;
const title = (v: string) => v.replaceAll("_", " ");
const isPolymarket = (key: string) => key.startsWith("POLYMARKET_");
export const VENUES: Record<string, { name: string; text: string }> = {
  kalshi: {
    name: "Kalshi",
    text: "Trade Kalshi markets only. Paper trading and live modes.",
  },
  polymarket: {
    name: "Polymarket",
    text: "Trade Polymarket only. No Kalshi key is needed; SportsMeld matches the games. Paper trading and live modes.",
  },
  both: {
    name: "Kalshi + Polymarket",
    text: "Each outcome trades on the one venue with the higher estimated net value after fees, if it clears the minimum edge. Paper trading and live modes.",
  },
};
export const venueName = (value?: string | null) =>
  VENUES[value || ""]?.name || "Kalshi";
const CONNECTION_NAMES: Record<string, string> = {
  pinnodds: "Pinnodds",
  sportsmeld: "SportsMeld",
  betfair: "Betfair",
  kalshi_production: "Kalshi production",
  polymarket: "Polymarket private key",
  polymarket_session: "Polymarket session key",
};
const FIELD_LABELS: Record<string, string> = {
  POLYMARKET_PRIVATE_KEY: "Wallet private key (64 hex characters)",
  POLYMARKET_SESSION_KEY: "Session key (64 hex characters)",
  POLYMARKET_WALLET_ADDRESS: "Wallet address",
  POLYMARKET_API_KEY: "CLOB API key",
  POLYMARKET_API_SECRET: "CLOB API secret",
  POLYMARKET_API_PASSPHRASE: "CLOB API passphrase",
  POLYMARKET_RELAYER_API_KEY: "Relayer API key (for redemption)",
  SPORTSMELD_API_KEY: "API key",
  SPORTSMELD_PLAN: "Pricing plan",
  SPORTSMELD_CUSTOM_REQUESTS_PER_SECOND: "Requests per second",
  SPORTSMELD_CUSTOM_MAX_SOURCES: "Sources per request",
  SPORTSMELD_CUSTOM_MAX_EVENTS_PER_SOURCE: "Events per source",
  POLYMARKET_RELAYER_API_KEY_ADDRESS: "Relayer API key address",
};
const groupName = (group: string[]) =>
  group.length > 1 && group.every((c) => c.startsWith("polymarket"))
    ? "Polymarket key"
    : group.map((c) => CONNECTION_NAMES[c] || c).join(" or ");
// Connections a venue choice uses.
const neededFor = (settings: Settings, venue: string) =>
  (settings.venue_connections[venue] || []).flat();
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
  needed,
  optional = [],
  settingFields = [],
  settingValues = {},
  plans = {},
}: {
  name: string;
  fields: string[];
  saved: boolean;
  revision: string;
  reload: () => Promise<void>;
  needed: boolean;
  optional?: string[];
  settingFields?: string[];
  settingValues?: Record<string, string>;
  plans?: Record<string, PlanLimits | null>;
}) {
  // Plain settings (not secrets) start with their saved value.
  const [values, setValues] = useState<Record<string, string>>(() =>
    Object.fromEntries(
      [...fields, ...optional]
        .filter((field) => settingFields.includes(field))
        .map((field) => [field, settingValues[field] || ""]),
    ),
  );
  const [busy, setBusy] = useState(false);
  const [savedHere, setSavedHere] = useState(false);
  const [message, setMessage] = useState("");
  const [testError, setTestError] = useState<ProviderError | null>(null);
  const [keyMode, setKeyMode] = useState("upload");
  const [keyFile, setKeyFile] = useState<File | null>(null);
  const [keyPem, setKeyPem] = useState("");
  const [fileVersion, setFileVersion] = useState(0);
  // Kalshi keys are RSA key files; Polymarket's is a wallet key typed in.
  const privateKeyField = fields.find(
    (field) => field.startsWith("KALSHI_") && field.endsWith("PRIVATE_KEY"),
  );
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
        <h2>{CONNECTION_NAMES[name] || title(name)}</h2>
        <span className="venue-needs">
          <span className={`badge ${needed ? "green" : ""}`}>
            {needed ? "Used by your venue choice" : "Not used by your venue choice"}
          </span>
          <span className="badge">
            {saved || savedHere ? "Saved in OS store" : "No dashboard override"}
          </span>
        </span>
      </div>
      {[...fields, ...optional]
        .filter(
          (field) =>
            !SPORTSMELD_CUSTOM_FIELDS.includes(field) ||
            values.SPORTSMELD_PLAN === "custom",
        )
        .map((field) =>
        field === "SPORTSMELD_PLAN" ? (
          <div key={field}>
            <label>
              {FIELD_LABELS[field]}
              <select
                required
                disabled={busy}
                value={values[field] || "bettor"}
                onChange={(e) => setValues({ ...values, [field]: e.target.value })}
              >
                {Object.entries(plans).map(([key, plan]) => (
                  <option key={key} value={key}>
                    {plan ? `${plan.name} — ${plan.requests_per_second} req/s` : "Custom (limits set by SportsMeld)"}
                  </option>
                ))}
              </select>
            </label>
            <p className="product-help">
              {plans[values[field] || "bettor"]
                ? `The bot uses only this plan's limits: ${planLimits(plans[values[field] || "bettor"] as PlanLimits)}.`
                : "Enter the limits SportsMeld assigned to your token; the bot uses only these."}
            </p>
          </div>
        ) : SPORTSMELD_CUSTOM_FIELDS.includes(field) ? (
          <label key={field}>
            {FIELD_LABELS[field]}
            <input
              type="number"
              required
              disabled={busy}
              min={field.endsWith("REQUESTS_PER_SECOND") ? 0.1 : field.endsWith("SOURCES") ? 2 : 1}
              step={field.endsWith("REQUESTS_PER_SECOND") ? "any" : 1}
              value={values[field] || ""}
              onChange={(e) => setValues({ ...values, [field]: e.target.value })}
            />
          </label>
        ) : field === privateKeyField ? (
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
                Private-key file (RSA or Ed25519)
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
                Private key (PEM, RSA or Ed25519)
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
                Private-key file (RSA or Ed25519) — absolute path on this computer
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
              Use an unencrypted RSA (2048 bits or larger) or Ed25519 key. Uploaded or
              pasted keys are saved locally as protected .pem files and linked
              to this connection. By default the bot uses the primary account
              without an order group. To use a dedicated account, provide both
              its number and group ID in Settings.
            </p>
          </div>
        ) : (
          <label key={field}>
            {FIELD_LABELS[field] ||
              (field.endsWith("API_KEY_ID") ? "API key ID" : "API key")}
            {optional.includes(field) && " (optional)"}
            <input
              type={settingFields.includes(field) ? "text" : "password"}
              autoComplete={settingFields.includes(field) ? "off" : "new-password"}
              spellCheck={false}
              required={!optional.includes(field)}
              value={values[field] || ""}
              disabled={busy}
              maxLength={settingFields.includes(field) ? 42 : undefined}
              placeholder={
                settingFields.includes(field)
                  ? "0x…"
                  : field.startsWith("POLYMARKET_RELAYER_")
                    ? "Empty: redeem on polymarket.com"
                    : optional.includes(field)
                      ? "Empty: derived from the key"
                    : saved
                      ? "Enter replacement value"
                      : "Enter credential"
              }
              onChange={(e) =>
                setValues({ ...values, [field]: e.target.value })
              }
            />
          </label>
        ),
      )}
      {name === "polymarket" && (
        <p className="product-help">
          Your wallet's own key. Either this or a session key is enough to
          trade Polymarket; with both saved, the session key signs. Leave the
          wallet address empty to trade your Deposit Wallet (accounts created
          on or after May 4, 2026); for an older Proxy or Safe wallet, enter
          its address, shown in your Polymarket profile. The CLOB
          API key, secret and passphrase are optional: enter all three to use
          existing credentials, or leave them empty and the bot derives them
          from the key. With a relayer API key and its address (from your
          Polymarket settings), the bot redeems winning shares of markets it
          held to resolution; without one, redeem them on polymarket.com.
          Saving replaces every value of this connection. Use a
          dedicated wallet that holds only the funds you intend to trade.
          Testing checks region access, authenticates the wallet and reads its
          pUSD balance; it never places an order.
        </p>
      )}
      {name === "polymarket_session" && (
        <p className="product-help">
          A key your wallet authorized to trade for it: it can place and cancel
          orders but can never withdraw funds, and expires after 180 days.
          Create one with <code>python scripts/polymarket_session_key.py create</code>,
          which saves it here for you. Enter the address of the Deposit Wallet
          the key was authorized for; the session key trades for that wallet.
        </p>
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
            setTestError(null);
            try {
              const result = await api(`/api/connections/${name}/test`, "POST");
              setMessage(result.message);
              setTestError(result.error || null);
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
      {testError && <ProviderErrorCard error={testError} />}
    </form>
  );
}

export function Product({ page, onDirtyChange }: { page: string; onDirtyChange?: (dirty: boolean) => void }) {
  const [settings, setSettings] = useState<Settings | null>(null);
  const [values, setValues] = useState<Settings["values"]>({});
  // Overrides to drop on save, so those settings follow .env again.
  const [reset, setReset] = useState<string[]>([]);
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(false);
  const [dirty, setDirty] = useState(false);
  useEffect(() => {
    onDirtyChange?.(dirty);
    return () => onDirtyChange?.(false);
  }, [dirty, onDirtyChange]);
  const [controlMessage, setControlMessage] = useState("");
  // A failed request may still have been recorded: a retry reuses its ID.
  const [retry, setRetry] = useState<{ name: string; id: string } | null>(null);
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
                  loaded_values: result.loaded_values,
                  restart: result.restart,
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
  const overrideSource = (key: string) =>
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
  const source = (key: string) => <>
    <span className="setting-source">{settings.fields[key]?.description}</span>
    <span className="setting-source">Saved: {settingValue(key, settings.values[key], settings.fields)} · Loaded: {settings.engine_online ? settingValue(key, settings.loaded_values?.[key], settings.fields) : 'Unavailable (engine offline)'}</span>
    {overrideSource(key)}
  </>;
  async function action(name: string, id: string = crypto.randomUUID()) {
    setBusy(true);
    setRetry({ name, id });
    setControlMessage(
      name === "pause"
        ? "Pausing new entries…"
        : "Checking readiness and resuming…",
    );
    try {
      // Sent through the supervisor's command queue, like Operations.
      const result = await api(`/api/control/${name}`, "POST", { id });
      setRetry(null);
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
      setControlMessage(
        (e as Error).message +
          " Retry uses the same command ID; check Operations before another action.",
      );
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
            disabled={busy || !!retry || !settings.engine_online}
            onClick={() => action("pause")}
          >
            Pause new entries
          </button>
          <button
            className="primary"
            disabled={busy || !!retry || !settings.engine_online || pending}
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
        {retry && !busy && (
          <div className="product-actions">
            <button onClick={() => action(retry.name, retry.id)}>
              Retry {retry.name} ({retry.id.slice(0, 8)})
            </button>
            <button onClick={() => setRetry(null)}>Dismiss</button>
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
            {settings.credential_backend === "file"
              ? "Credentials are stored in protected files on this server. "
              : "Credentials are stored in your operating system’s credential store. "}
            Existing environment/file credentials remain in use until replaced
            here. Kalshi accepts a file upload, pasted PEM key, or existing file
            path. Imported keys are saved locally and linked automatically.
            Finish existing exposure before restarting with a different account.
            Tests use provider requests and may consume API quota. Betfair
            testing checks key entitlement; feed health is checked by the
            engine. Polymarket uses a wallet private key.
          </p>
          <div className="notice">
            <span>
              Trading venues:{" "}
              <strong>{venueName(String(settings.values.TRADING_VENUES))}</strong>.
              Needed for live trading:{" "}
              {(settings.venue_connections[String(settings.values.TRADING_VENUES)] || [])
                .map(groupName)
                .join(", ")}
              . Change the venue choice in Settings.
            </span>
          </div>
          <div className="product-grid">
            {Object.entries(settings.connections)
              .map(([name, fields]) => ({
                name,
                fields,
                needed: neededFor(settings, String(settings.values.TRADING_VENUES)).includes(name),
              }))
              .sort((a, b) => Number(b.needed) - Number(a.needed))
              .map(({ name, fields, needed }) => (
                <Connection
                  key={name}
                  name={name}
                  fields={fields}
                  saved={settings.credentials[name]}
                  revision={settings.revision}
                  reload={load}
                  needed={needed}
                  optional={settings.optional_connection_fields[name] || []}
                  settingFields={settings.setting_connection_fields}
                  settingValues={{
                    POLYMARKET_WALLET_ADDRESS: String(settings.values.POLYMARKET_WALLET_ADDRESS || ""),
                    ...Object.fromEntries(
                      PLAN_FIELDS.map((field) => [field, String(settings.values[field] || "")]),
                    ),
                  }}
                  plans={settings.sportsmeld_plans}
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
            <div className="product-card-heading">
              <h2>Trading venues</h2>
              {settings.engine_online && settings.running_venues && (
                <span className="badge green">
                  Running: {venueName(settings.running_venues)}
                </span>
              )}
            </div>
            <p>
              Choose where the bot trades. The choice applies on the next engine
              start; open positions on any venue keep being managed until they
              close.
            </p>
            <div className="venue-options" role="radiogroup" aria-label="Trading venues">
              {Object.entries(VENUES).map(([key, venue]) => (
                <label className="venue-option" key={key}>
                  <input
                    type="radio"
                    name="trading-venues"
                    value={key}
                    checked={values.TRADING_VENUES === key}
                    onChange={() => update("TRADING_VENUES", key)}
                  />
                  <strong>{venue.name}</strong>
                  <small>{venue.text}</small>
                  <span className="venue-needs">
                    {(settings.venue_connections[key] || []).map((group) => {
                      const saved = group.some((c) => settings.credentials[c]);
                      return (
                        <span
                          key={group.join("|")}
                          className={`badge ${saved ? "green" : "amber"}`}
                          title={
                            (group.length > 1
                              ? `Any one of: ${group.map((c) => CONNECTION_NAMES[c] || c).join(", ")}. `
                              : "") +
                            (saved
                              ? "Saved in the dashboard"
                              : "Not saved in the dashboard; .env or file credentials may still apply")
                          }
                        >
                          {groupName(group)}
                          {saved ? " \u2713" : ""}
                        </span>
                      );
                    })}
                  </span>
                </label>
              ))}
            </div>
            <p>{source("TRADING_VENUES")}</p>
          </section>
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
              {Object.entries(settings.fields).filter(([key]) => !isPolymarket(key)).map(([key, field]) => (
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
              and SportsMeld credentials in Connections. Select file on a VPS,
              or keyring for the desktop credential store. Provide both a
              subaccount number (1–63) and order group ID to use dedicated routing.
              If either is missing, the bot uses primary account 0 without an order group.
              Primary-account reconciliation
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
              {Object.entries(settings.choices).filter(([key]) => !isPolymarket(key) && key !== "TRADING_VENUES").map(([key, choice]) => (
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
          <section className="product-card">
            <h2>Polymarket</h2>
            <p>
              {values.TRADING_VENUES === "kalshi"
                ? "Polymarket is not selected as a trading venue. These settings apply once you choose Polymarket or Kalshi + Polymarket above; the lag observer can still run on its own."
                : "Paper trading needs no Polymarket key: it simulates fills on live books. Live mode needs the Polymarket connection."}{" "}
              The lag observer only measures and never trades.
            </p>
            <div className="product-grid">
              {Object.entries(settings.choices).filter(([key]) => isPolymarket(key)).map(([key, choice]) => (
                <label key={key}>
                  {choice.label}
                  <select
                    value={values[key] as string}
                    onChange={(e) => update(key, e.target.value)}
                  >
                    {choice.options.map((option) => (
                      <option key={option} value={option}>
                        {option === "true"
                          ? "Enabled"
                          : option === "false"
                            ? "Disabled"
                            : option === "CONFIRMED"
                              ? "Confirmed on-chain (final)"
                              : option === "MINED"
                                ? "Mined (faster)"
                                : title(option)}
                      </option>
                    ))}
                  </select>
                  {source(key)}
                </label>
              ))}
              {Object.entries(settings.fields).filter(([key]) => isPolymarket(key)).map(([key, field]) => (
                <label key={key}>
                  {field.label}
                  <input
                    type="number"
                    required
                    min={field.min}
                    max={field.max}
                    step={field.integer ? 1 : "any"}
                    value={values[key] as number}
                    onChange={(e) =>
                      update(
                        key,
                        e.target.value === ""
                          ? ("" as unknown as number)
                          : Number(e.target.value),
                      )
                    }
                  />
                  {source(key)}
                </label>
              ))}
            </div>
            <p className="product-help">
              The signing key, Deposit Wallet address and CLOB API credentials
              are set in Connections.
            </p>
          </section>
          <p>Saved revision: {settings.revision || 'Initial environment'} · Loaded revision: {settings.engine_online ? settings.applied_revision || 'Unavailable' : 'Engine offline'}</p>
          <RestartChecklist evidence={settings.engine_online ? settings.restart : undefined} />
          <SettingsReview saved={settings.values} draft={values} reset={reset} fields={settings.fields} choices={settings.choices} history={settings.history} />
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
