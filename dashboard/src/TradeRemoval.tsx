import { useEffect, useRef, useState } from "react";

export function TradeRemoval({ count, close, remove }: {
  count: number | null;
  close: () => void;
  remove: (download: boolean) => Promise<void>;
}) {
  const cancel = useRef<HTMLButtonElement>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  useEffect(() => { cancel.current?.focus(); }, []);

  async function submit(download: boolean) {
    setBusy(true);
    setError("");
    try {
      await remove(download);
    } catch (exc) {
      setError((exc as Error).message);
    } finally {
      setBusy(false);
    }
  }

  return <div className="modal-backdrop centered">
    <div className="confirm-modal" role="dialog" aria-modal="true"
          aria-labelledby="remove-trades-title" aria-describedby="remove-trades-description"
          onKeyDown={event => { if (event.key === "Escape" && !busy) close(); }}>
      <h2 id="remove-trades-title">Permanently remove trades?</h2>
      <p id="remove-trades-description">
        {count === null ? "Delete all exit fills matching the current filters." :
          `Delete ${count.toLocaleString()} exit ${count === 1 ? "fill" : "fills"} from Trade History.`}{" "}
        You can download a PDF copy of the selected trades.
      </p>
      {error && <p className="negative" role="alert">{error}</p>}
      {busy && <p role="status">Removing trades…</p>}
      <div className="product-actions">
        <button ref={cancel} type="button" onClick={close} disabled={busy}>Cancel</button>
        <button type="button" onClick={() => void submit(false)} disabled={busy}>Delete without PDF</button>
        <button type="button" className="danger-button" onClick={() => void submit(true)} disabled={busy}>Download PDF and delete</button>
      </div>
    </div>
  </div>;
}
